use super::{
    corrupt, impact, read_impact, read_range, score, u16_at, u32_at, wand, weight, BinaryHeap,
    Block, Bytes, Hit, Result, Reverse, Term, LARGE_BLOCK_DOCS,
};
use crate::bm25_sidecar::{
    fwd_key, read_rows, read_varint, InlineTf, DENSE_CHUNK, TIER_EXT_LEVELS,
};
use crate::{ArchiveError, ArchiveStore};
use futures::{stream, StreamExt, TryStreamExt};
use std::collections::HashSet;
use std::ops::Range;
use std::sync::Arc;

pub(super) mod bmw;
mod forward;
pub(super) use forward::{search_forward, Full};

const MAX_GETS: usize = 64;
const INLINE_BYTES: u64 = 2 * 1024 * 1024;
// One more request costs about as much as this many bytes. Adjacent blocks are
// joined when the gap is cheaper than a request, and a term is read in full
// only when that is cheaper than the scattered blocks that are really needed.
const GET_COST_BYTES: usize = 64 * 1024;
const COALESCE_GAP: usize = GET_COST_BYTES / 2;
const MAX_RANGE_BYTES: usize = 4 * 1024 * 1024;
// A request budget must never turn distant logical reads into megabytes of
// dead data. Also cap the combined span: repeated small gaps cannot evade it.
const PHYSICAL_GAP_BYTES: u64 = 128 * 1024;
const PHYSICAL_SPAN_BYTES: u64 = 1024 * 1024;
const CHUNK_BYTES: usize = 4 * 1024 * 1024;
// Largest number of forward-table ranges one verification wave may spend
// before it reads the posting blocks of the dense terms instead.
const FORWARD_RANGES: usize = 24;
// The last verification has nothing to wait for. Many tiny ranges still cost
// far less than the long posting lists of the dense terms.
const FORWARD_LAST_RANGES: usize = 384;
// Rows of the forward table are 32 bytes at most, so a range joins rows that
// are close together and never grows past this size.
const FORWARD_GAP_BYTES: usize = 16 * 1024;
const FORWARD_SPAN_BYTES: usize = 128 * 1024;

type Posting = (u32, u32, u16);

/// Ordinals the inline rows may use: the dense terms of the field, or any
/// when the query has no forward table and only skips them.
fn width_limit(width: usize) -> usize {
    if width == 0 {
        32
    } else {
        width
    }
}

/// Hand the inline dense frequencies that the terms decoded to the dense
/// terms of the query, and mark their documents as resolved: no forward-table
/// row is needed for them.
fn absorb(terms: &mut [IndexedTerm], resolved: &mut HashSet<u32>) {
    let pool: Vec<InlineTf> = terms
        .iter_mut()
        .flat_map(|term| std::mem::take(&mut term.inline))
        .collect();
    if pool.is_empty() {
        return;
    }
    let mut touched = vec![false; terms.len()];
    for (doc, len, ordinal, tf) in pool {
        if ordinal == u8::MAX {
            resolved.insert(doc);
            continue;
        }
        for (order, term) in terms.iter_mut().enumerate() {
            if term.dense == Some(usize::from(ordinal)) {
                term.postings.push((doc, tf, len));
                touched[order] = true;
            }
        }
    }
    for (term, touched) in terms.iter_mut().zip(touched) {
        if touched {
            term.postings.sort_unstable_by_key(|posting| posting.0);
            term.postings.dedup_by_key(|posting| posting.0);
        }
    }
}

struct IndexedBlock {
    first: u32,
    last: u32,
    max_tf: u32,
    min_len: u16,
    count: u16,
    payload: Range<usize>,
    bound: f64,
}

impl IndexedBlock {
    fn decode(&self, bytes: &[u8], out: &mut Vec<Posting>) -> Result<()> {
        Block {
            first: self.first,
            last: self.last,
            max_tf: self.max_tf,
            min_len: self.min_len,
            count: self.count,
            bytes,
        }
        .decode(out)
    }
}

struct IndexedTerm {
    key: String,
    meta: Term,
    idf: f64,
    max_score: f64,
    /// Tier levels loaded, and the best impact of every posting after them.
    level: usize,
    tail: Option<f64>,
    /// `max_score` before the tier tightened it; the block bounds are
    /// validated against this.
    index_max: f64,
    avg: f64,
    postings: Vec<Posting>,
    blocks: Vec<IndexedBlock>,
    /// Blocks whose postings are decoded into `postings`.
    loaded: Vec<bool>,
    /// Position in the forward table, for a remote term that has one.
    dense: Option<usize>,
    /// The skip index of a term with a forward table is read only when a
    /// query needs the blocks of the term: its tier and the table are cheaper.
    lazy: bool,
    /// Inline dense frequencies decoded with the postings and not yet
    /// handed to the dense terms of the query.
    inline: Vec<InlineTf>,
}

/// What a first-wave range holds, and how to read it.
#[derive(Clone, Copy)]
struct Reading {
    /// The whole term, not only its head.
    full: bool,
    /// Only the tier: the skip index comes later, if at all.
    lazy: bool,
    /// Dense terms of the field, which bounds the inline rows.
    width: usize,
}

impl IndexedTerm {
    /// A term whose postings have not been read: nothing is known about the
    /// documents that hold it beyond the bounds of the dictionary.
    fn unread(key: String, meta: Term, rows: u32, avg: f64) -> Self {
        let idf = weight(rows, meta.df);
        let max_score = term_max_score(&meta, avg, idf);
        Self {
            key,
            meta,
            idf,
            max_score,
            index_max: max_score,
            level: 0,
            tail: None,
            avg,
            postings: Vec::new(),
            blocks: Vec::new(),
            loaded: Vec::new(),
            dense: None,
            lazy: true,
            inline: Vec::new(),
        }
    }

    fn parse(
        key: String,
        meta: Term,
        bytes: Bytes,
        rows: u32,
        avg: f64,
        read: Reading,
    ) -> Result<Self> {
        let Reading { full, lazy, width } = read;
        let idf = weight(rows, meta.df);
        let max_score = term_max_score(&meta, avg, idf);
        let mut term = Self {
            key,
            meta,
            idf,
            max_score,
            index_max: max_score,
            level: 0,
            tail: None,
            avg,
            postings: Vec::new(),
            blocks: Vec::new(),
            loaded: Vec::new(),
            dense: None,
            lazy: false,
            inline: Vec::new(),
        };
        let mut decoded = Vec::new();
        if term.meta.skip_bytes == 0 {
            let (blocks, ext) = bytes
                .split_at_checked(term.meta.block_bytes() as usize)
                .ok_or_else(corrupt)?;
            let mut input = blocks;
            while let Some(block) = Block::next(&mut input, rows)? {
                if term.postings.last().is_some_and(|p| p.0 >= block.first) {
                    return Err(corrupt());
                }
                block.decode(&mut decoded)?;
                term.postings.extend_from_slice(&decoded);
            }
            if term.meta.ext != 0 {
                term.read_ext(ext, width)?;
            }
        } else if lazy {
            // Only the tier was requested: the index comes later, if at all.
            term.lazy = true;
            term.load_levels(&bytes, 1, rows, width)?;
        } else {
            let (index, rest) = bytes
                .split_at_checked(term.meta.skip_bytes as usize)
                .ok_or_else(corrupt)?;
            term.parse_index(index, rows, avg)?;
            if full {
                let (_, data) = rest
                    .split_at_checked(term.meta.tier_bytes() as usize)
                    .ok_or_else(corrupt)?;
                term.loaded.clear();
                for block in term.blocks.drain(..) {
                    block.decode(
                        data.get(block.payload.clone()).ok_or_else(corrupt)?,
                        &mut decoded,
                    )?;
                    term.postings.extend_from_slice(&decoded);
                }
                if term.meta.ext != 0 && term.meta.tier.is_empty() {
                    let ext = data
                        .get(term.meta.block_bytes() as usize..)
                        .ok_or_else(corrupt)?;
                    term.read_ext(ext, width)?;
                }
            } else if !term.meta.tier.is_empty() {
                // The request ended after the first level of the tier.
                term.load_levels(rest, 1, rows, width)?;
            }
        }
        if full && term.postings.len() != term.meta.df as usize {
            return Err(corrupt());
        }
        Ok(term)
    }

    /// Decode the inline dense rows that end a term without a tier. The
    /// term's postings are all decoded: the rows name documents in them.
    fn read_ext(&mut self, mut ext: &[u8], width: usize) -> Result<()> {
        let count = read_varint(&mut ext)? as usize;
        if count > self.postings.len() {
            return Err(corrupt());
        }
        let mut docs = Vec::with_capacity(count);
        let mut doc = 0u32;
        for at in 0..count {
            let delta = read_varint(&mut ext)?;
            doc = doc.checked_add(delta).ok_or_else(corrupt)?;
            if at > 0 && delta == 0 {
                return Err(corrupt());
            }
            let found = self
                .postings
                .binary_search_by_key(&doc, |posting| posting.0)
                .map_err(|_| corrupt())?;
            docs.push((doc, self.postings[found].2));
        }
        let mut rows = Vec::new();
        read_rows(&mut ext, &docs, width_limit(width), &mut rows)?;
        if !ext.is_empty() {
            return Err(corrupt());
        }
        if width > 0 {
            self.inline = rows;
        }
        Ok(())
    }

    /// Decode the tier levels `self.level..to`. Every posting outside the
    /// levels read has an impact no larger than the tail of the last one,
    /// which tightens each bound on a posting not yet read.
    fn load_levels(&mut self, mut input: &[u8], to: usize, rows: u32, width: usize) -> Result<()> {
        let levels = &self.meta.tier;
        let (Some(last), true) = (
            to.checked_sub(1).and_then(|at| levels.get(at)),
            to > self.level,
        ) else {
            return Err(corrupt());
        };
        let before = self.level.checked_sub(1).map(|at| levels[at]);
        let (tail, count) = (
            last.tail,
            (last.count - before.map_or(0, |l| l.count)) as usize,
        );
        let ceiling = before.map_or(f64::INFINITY, |level| level.tail);
        let mut fresh: Vec<Posting> = Vec::with_capacity(count);
        let mut decoded = Vec::new();
        let mut inline = Vec::new();
        for slot in self.level..to {
            let previous = slot.checked_sub(1).map_or(0, |at| levels[at].count);
            let wanted = (levels[slot].count - previous) as usize;
            let from = fresh.len();
            while fresh.len() - from < wanted {
                let block = Block::next(&mut input, rows)?.ok_or_else(corrupt)?;
                block.decode(&mut decoded)?;
                for &(_, tf, len) in &decoded {
                    let value = impact(tf, len, self.avg);
                    if value < tail || value > ceiling {
                        return Err(corrupt());
                    }
                }
                fresh.extend_from_slice(&decoded);
            }
            if fresh.len() - from != wanted {
                return Err(corrupt());
            }
            // The rows of the levels that carry them follow their blocks.
            if self.meta.ext != 0 && slot < TIER_EXT_LEVELS {
                let docs: Vec<_> = fresh[from..].iter().map(|p| (p.0, p.2)).collect();
                read_rows(&mut input, &docs, width_limit(width), &mut inline)?;
            }
        }
        if !input.is_empty() {
            return Err(corrupt());
        }
        if width > 0 {
            self.inline.extend(inline);
        }
        // Other postings may be known already, from verified candidates.
        fresh.sort_unstable_by_key(|posting| posting.0);
        if fresh.len() != count || fresh.windows(2).any(|pair| pair[0].0 == pair[1].0) {
            return Err(corrupt());
        }
        self.postings.extend_from_slice(&fresh);
        self.postings.sort_unstable_by_key(|posting| posting.0);
        self.postings.dedup_by_key(|posting| posting.0);
        self.level = to;
        self.tail = Some(tail);
        self.max_score = self.max_score.min(tail * self.idf);
        self.clamp_blocks();
        Ok(())
    }

    /// No posting outside the tier levels read is better than their tail.
    fn clamp_blocks(&mut self) {
        if let Some(tail) = self.tail {
            let tail_bound = tail * self.idf;
            for block in &mut self.blocks {
                block.bound = block.bound.min(tail_bound);
            }
        }
    }

    /// Byte range of the tier levels `self.level..to`, within the object.
    fn level_span(&self, to: usize) -> Range<u64> {
        let tier = self.meta.start - u64::from(self.meta.tier_bytes());
        let from = self
            .level
            .checked_sub(1)
            .map_or(0, |at| u64::from(self.meta.tier[at].end));
        tier + from..tier + u64::from(self.meta.tier[to - 1].end)
    }

    /// Postings of this term can still be missing: it has blocks to read, or
    /// its index has not been read yet.
    fn remote(&self) -> bool {
        self.lazy || !self.blocks.is_empty()
    }

    /// The unloaded block that holds `doc`, or `usize::MAX` for a term whose
    /// blocks are not indexed yet.
    fn locate(&self, doc: u32) -> Option<usize> {
        if self.lazy {
            return Some(usize::MAX);
        }
        self.at(doc).filter(|&index| !self.loaded[index])
    }

    /// Decode every block of the term from its data region.
    fn load_data(&mut self, data: &[u8], width: usize) -> Result<()> {
        let mut decoded = Vec::new();
        for block in self.blocks.drain(..) {
            block.decode(
                data.get(block.payload.clone()).ok_or_else(corrupt)?,
                &mut decoded,
            )?;
            self.postings.extend_from_slice(&decoded);
        }
        self.loaded.clear();
        self.postings.sort_unstable_by_key(|posting| posting.0);
        self.postings.dedup_by_key(|posting| posting.0);
        if self.postings.len() != self.meta.df as usize {
            return Err(corrupt());
        }
        if self.meta.ext != 0 && self.meta.tier.is_empty() {
            let ext = data
                .get(self.meta.block_bytes() as usize..)
                .ok_or_else(corrupt)?;
            self.read_ext(ext, width)?;
        }
        Ok(())
    }

    /// Whether the exact frequency of this term in `doc` is already known.
    fn knows(&self, doc: u32) -> bool {
        self.postings
            .binary_search_by_key(&doc, |posting| posting.0)
            .is_ok()
    }

    fn parse_index(&mut self, mut input: &[u8], rows: u32, avg: f64) -> Result<()> {
        let mut seen = 0u32;
        let mut data_offset = 0usize;
        while !input.is_empty() {
            let first = u32_at(&mut input)?;
            let last = u32_at(&mut input)?;
            let max_tf = u32_at(&mut input)?;
            let len = u32_at(&mut input)? as usize;
            let min_len = u16_at(&mut input)?;
            let count = u16_at(&mut input)?;
            let loose_bound = score(max_tf, min_len, avg, self.idf);
            let bound = if self.meta.max_impact.is_some() {
                read_impact(&mut input)? * self.idf
            } else {
                loose_bound
            };
            let end = data_offset.checked_add(len).ok_or_else(corrupt)?;
            seen = seen.checked_add(u32::from(count)).ok_or_else(corrupt)?;
            if first > last
                || last >= rows
                || max_tf == 0
                || max_tf > self.meta.max_tf
                || min_len == 0
                || min_len < self.meta.min_len
                || bound > loose_bound
                || bound > self.index_max
                || !(1..=LARGE_BLOCK_DOCS).contains(&usize::from(count))
                || u32::from(count) > last - first + 1
                || self.blocks.last().is_some_and(|block| block.last >= first)
                || len == 0
                || end as u64 > self.meta.block_bytes()
                || seen > self.meta.df
                || (seen < self.meta.df && usize::from(count) != LARGE_BLOCK_DOCS)
            {
                return Err(corrupt());
            }
            self.blocks.push(IndexedBlock {
                first,
                last,
                max_tf,
                min_len,
                count,
                payload: data_offset..end,
                bound,
            });
            data_offset = end;
        }
        if seen != self.meta.df || data_offset as u64 != self.meta.block_bytes() {
            return Err(corrupt());
        }
        self.loaded = vec![false; self.blocks.len()];
        Ok(())
    }

    /// Upper bound of this term's score for a document of known length in the
    /// given block. A frequency cannot exceed the length, and the impact grows
    /// with the frequency, so long documents get a much tighter bound than the
    /// block's best impact.
    fn bound_at(&self, index: usize, len: u16) -> f64 {
        if index == usize::MAX {
            return self.length_bound(len);
        }
        self.blocks[index].bound.min(self.length_bound(len))
    }

    fn length_bound(&self, len: u16) -> f64 {
        score(
            self.meta.max_tf.min(u32::from(len)),
            len,
            self.avg,
            self.idf,
        )
        .min(self.max_score)
    }

    fn at(&self, doc: u32) -> Option<usize> {
        let index = self.blocks.partition_point(|block| block.last < doc);
        self.blocks
            .get(index)
            .filter(|block| block.first <= doc)
            .map(|_| index)
    }
}

fn term_max_score(term: &Term, avg: f64, idf: f64) -> f64 {
    term.max_impact.map_or_else(
        || score(term.max_tf, term.min_len, avg, idf),
        |impact| impact * idf,
    )
}

// The heap walks only decoded postings, ordered by document and then by
// dictionary position so floating-point additions match the full-list scorer.
fn document_scores(terms: &[IndexedTerm], avg: f64) -> impl Iterator<Item = (u32, f64, u16)> + '_ {
    let mut cursors: BinaryHeap<_> = terms
        .iter()
        .enumerate()
        .filter_map(|(order, term)| term.postings.first().map(|p| Reverse((p.0, order, 0))))
        .collect();
    std::iter::from_fn(move || {
        let Reverse((doc, _, _)) = *cursors.peek()?;
        let mut total = 0.0;
        let mut length = 0;
        while let Some(Reverse((_, order, index))) = cursors
            .peek()
            .copied()
            .filter(|Reverse((next, _, _))| *next == doc)
        {
            let term = &terms[order];
            let (_, tf, len) = term.postings[index];
            total += score(tf, len, avg, term.idf);
            length = len;
            if let Some(next) = term.postings.get(index + 1) {
                *cursors.peek_mut().expect("active posting cursor") =
                    Reverse((next.0, order, index + 1));
            } else {
                cursors.pop();
            }
        }
        Some((doc, total, length))
    })
}

fn top_k(scores: impl IntoIterator<Item = (u32, f64)>, k: usize) -> (Vec<Hit>, usize) {
    let mut heap = BinaryHeap::new();
    let mut count = 0;
    for (doc, score) in scores.into_iter().filter(|(_, score)| *score > 0.0) {
        count += 1;
        let hit = Reverse(Hit { doc, score });
        if heap.len() < k {
            heap.push(hit);
        } else if let Some(mut worst) = heap.peek_mut().filter(|worst| hit.0 > worst.0) {
            *worst = hit;
        }
    }
    (
        heap.into_sorted_vec()
            .into_iter()
            .map(|hit| hit.0)
            .collect(),
        count,
    )
}

// Addition of nonnegative impacts in a different order can round differently.
// Round each addition outward for sums in score order.
fn upper_sum(values: impl IntoIterator<Item = f64>) -> f64 {
    values
        .into_iter()
        .fold(0.0, |sum, value| (sum + value).next_up())
}

// Bound the rounding error both in the already accumulated partial score and
// in the final, differently ordered sum. All summands are nonnegative normal
// doubles and the number of terms is bounded by the supported document input.
fn reordered_bound(sum: f64, terms: usize) -> f64 {
    (sum * (1.0 + 4.0 * terms as f64 * f64::EPSILON)).next_up()
}

fn essential_terms(terms: &[IndexedTerm], threshold: f64) -> Vec<bool> {
    // A document outside the seed must match at least one essential term.
    // Build the largest non-essential prefix in ascending term-max order.
    let mut priority: Vec<_> = terms
        .iter()
        .enumerate()
        .filter(|(_, term)| term.remote())
        .collect();
    priority.sort_unstable_by(|(_, a), (_, b)| a.max_score.total_cmp(&b.max_score));
    let mut essential = vec![false; terms.len()];
    let mut remote_bound: f64 = 0.0;
    for (order, term) in priority {
        remote_bound = (remote_bound + term.max_score).next_up();
        essential[order] = reordered_bound(remote_bound, terms.len()) >= threshold;
    }
    essential
}

/// A term without a block index can hold a document that the threshold needs.
fn index_needed(terms: &[IndexedTerm], threshold: f64) -> bool {
    let essential = essential_terms(terms, threshold);
    terms
        .iter()
        .zip(essential)
        .any(|(term, essential)| term.lazy && essential)
}

/// Blocks of essential terms that can hold a document competitive with the
/// threshold. Every other term of such a document is verified afterwards,
/// once the candidates and a tighter threshold are known.
fn select_essential(terms: &[IndexedTerm], threshold: f64) -> Vec<Vec<bool>> {
    let mut needed: Vec<_> = terms
        .iter()
        .map(|term| vec![false; term.blocks.len()])
        .collect();
    let remote: Vec<_> = terms
        .iter()
        .enumerate()
        .filter(|(_, term)| term.remote())
        .collect();
    let essential = essential_terms(terms, threshold);
    if !essential.iter().any(|&term| term) {
        return needed;
    }
    // Terms whose blocks are not indexed contribute their best remaining
    // score to every interval.
    let unindexed: Vec<f64> = terms
        .iter()
        .filter(|term| term.lazy)
        .map(|term| term.max_score)
        .collect();
    let mut active = Vec::with_capacity(remote.len());
    let mut cursors = vec![0; remote.len()];
    let mut doc = 0;
    loop {
        let mut next = u32::MAX;
        active.clear();
        for ((order, term), index) in remote.iter().zip(&mut cursors) {
            if term
                .blocks
                .get(*index)
                .is_some_and(|block| block.last < doc)
            {
                *index += 1;
            }
            if let Some(block) = term.blocks.get(*index) {
                if block.first <= doc {
                    next = next.min(block.last + 1);
                    active.push((*order, *index, block.bound));
                } else {
                    next = next.min(block.first);
                }
            }
        }
        if active.iter().any(|&(order, _, _)| essential[order])
            && upper_sum(
                active
                    .iter()
                    .map(|(_, _, bound)| *bound)
                    .chain(unindexed.iter().copied()),
            ) >= threshold
        {
            for &(order, index, _) in &active {
                if essential[order] && !terms[order].loaded[index] {
                    needed[order][index] = true;
                }
            }
        }
        if next == u32::MAX {
            break;
        }
        debug_assert!(next > doc, "block cursor must advance");
        doc = next;
    }
    needed
}

/// A document that has been seen and can still reach the threshold, with
/// the unloaded blocks that complete its exact score. Terms with a forward
/// table entry are completed with one small range instead.
struct Candidate {
    bound: f64,
    doc: u32,
    len: u16,
    blocks: Vec<(usize, usize)>,
    dense_blocks: Vec<(usize, usize)>,
}

/// Every document already seen whose best possible total, with the missing
/// terms bounded by its own length, still reaches the threshold. The most
/// promising come first.
fn candidates(
    terms: &[IndexedTerm],
    partial: &[(u32, f64, u16)],
    threshold: f64,
    resolved: &HashSet<u32>,
) -> Vec<Candidate> {
    let remote: Vec<_> = terms
        .iter()
        .enumerate()
        .filter(|(_, term)| term.remote())
        .collect();
    let mut found = Vec::new();
    let mut active = Vec::with_capacity(remote.len());
    for &(doc, score, len) in partial {
        if remote.is_empty() {
            break;
        }
        let done = resolved.contains(&doc);
        let quick = upper_sum(
            std::iter::once(score).chain(
                remote
                    .iter()
                    .filter(|(_, term)| !(done && term.dense.is_some()) && !term.knows(doc))
                    .map(|(_, term)| term.length_bound(len)),
            ),
        );
        if reordered_bound(quick, terms.len()) < threshold {
            continue;
        }
        active.clear();
        for (order, term) in &remote {
            if (done && term.dense.is_some()) || term.knows(doc) {
                continue;
            }
            if let Some(index) = term.locate(doc) {
                active.push((*order, index, term.bound_at(index, len)));
            }
        }
        let bound =
            upper_sum(std::iter::once(score).chain(active.iter().map(|(_, _, bound)| *bound)));
        if !active.is_empty() && reordered_bound(bound, terms.len()) >= threshold {
            let (dense_blocks, blocks) = active
                .iter()
                .map(|&(order, index, _)| (order, index))
                .partition(|&(order, _)| terms[order].dense.is_some());
            found.push(Candidate {
                bound,
                doc,
                len,
                blocks,
                dense_blocks,
            });
        }
    }
    found.sort_unstable_by(|a, b| b.bound.total_cmp(&a.bound));
    found
}

/// Whether the forward-table rows that complete the candidates need more
/// than `ranges` ranges.
fn scattered(found: &[Candidate], width: usize, ranges: usize) -> bool {
    let mut rows: Vec<_> = found
        .iter()
        .filter(|candidate| !candidate.dense_blocks.is_empty())
        .map(|candidate| (candidate.doc, candidate.len))
        .collect();
    rows.sort_unstable();
    row_groups(&rows, width).len() > ranges
}

/// Forward-table rows, sorted by document, joined into ranges.
fn row_groups(rows: &[(u32, u16)], width: usize) -> Vec<(usize, usize)> {
    let gap = (FORWARD_GAP_BYTES / width.max(1)) as u32;
    let span = (FORWARD_SPAN_BYTES / width.max(1)) as u32;
    let mut groups: Vec<(usize, usize)> = Vec::new();
    for (index, &(doc, _)) in rows.iter().enumerate() {
        let join = groups.last().is_some_and(|&(first, last)| {
            let (first, previous) = (rows[first].0, rows[last].0);
            doc - previous <= gap
                && doc - first < span
                && doc / DENSE_CHUNK as u32 == first / DENSE_CHUNK as u32
        });
        if join {
            groups.last_mut().expect("open group").1 = index;
        } else {
            groups.push((index, index));
        }
    }
    groups
}

/// How many forward-table ranges one verification may spend.
#[derive(Clone, Copy)]
enum Limit {
    /// An early round: this many ranges, then the rest wait for the next.
    Round(usize),
    /// The last round takes every candidate within what is left of the budget;
    /// the flag says whether the posting blocks of the dense terms, which
    /// first need their skip indexes, still fit in it. When they do not, the
    /// forward-table rows are read with byte-capped merging, even if this
    /// requires more requests than the remaining target.
    Last(usize, bool),
}

/// Select what the best `want` candidates need. The forward-table rows of
/// the dense terms are returned, as many as fit in a few ranges; the others
/// wait for a later round with a higher threshold. The last round takes
/// every candidate, and completes the dense terms from their posting blocks
/// only when even that would scatter over too many ranges.
fn mark(
    terms: &[IndexedTerm],
    needed: &mut Vec<Vec<bool>>,
    found: &[Candidate],
    want: usize,
    width: usize,
    limit: Limit,
    unindexed: &mut bool,
) -> Vec<(u32, u16)> {
    if needed.is_empty() {
        *needed = terms
            .iter()
            .map(|term| vec![false; term.blocks.len()])
            .collect();
    }
    let rows_for = |count: usize| {
        let mut rows: Vec<_> = found[..count]
            .iter()
            .filter(|candidate| !candidate.dense_blocks.is_empty())
            .map(|candidate| (candidate.doc, candidate.len))
            .collect();
        rows.sort_unstable();
        rows
    };
    let (limit, last, blocks_fit) = match limit {
        Limit::Round(ranges) => (ranges, false, true),
        Limit::Last(left, fit) => (left.min(FORWARD_LAST_RANGES), true, fit),
    };
    let fits = |count: usize| row_groups(&rows_for(count), width).len() <= limit;
    let mut count = want.min(found.len());
    let mut blocks = width == 0;
    if !blocks && !fits(count) {
        if last {
            blocks = blocks_fit;
        } else {
            // Largest prefix of the ranked candidates that stays in range.
            let (mut low, mut high) = (0, count);
            while low < high {
                let middle = (low + high).div_ceil(2);
                if fits(middle) {
                    low = middle;
                } else {
                    high = middle - 1;
                }
            }
            count = low.max(1);
        }
    }
    for candidate in &found[..count] {
        for &(order, index) in &candidate.blocks {
            needed[order][index] = true;
        }
        if blocks {
            for &(order, index) in &candidate.dense_blocks {
                if index == usize::MAX {
                    *unindexed = true;
                } else {
                    needed[order][index] = true;
                }
            }
        }
    }
    if blocks {
        Vec::new()
    } else {
        rows_for(count)
    }
}

#[derive(Clone)]
struct Request {
    key: String,
    span: Range<u64>,
}

struct Fetch {
    order: usize,
    span: Range<usize>,
    blocks: Vec<usize>,
}

fn coalesce(
    term: &IndexedTerm,
    order: usize,
    selected: impl Iterator<Item = usize>,
    gap: usize,
    limit: usize,
) -> Vec<Fetch> {
    let mut fetches: Vec<Fetch> = Vec::new();
    for index in selected {
        let span = &term.blocks[index].payload;
        if let Some(last) = fetches
            .last_mut()
            .filter(|last| span.start - last.span.end <= gap && span.end - last.span.start <= limit)
        {
            last.span.end = span.end;
            last.blocks.push(index);
        } else {
            fetches.push(Fetch {
                order,
                span: span.clone(),
                blocks: vec![index],
            });
        }
    }
    fetches
}

fn plan(terms: &[IndexedTerm], needed: Vec<Vec<bool>>) -> Vec<Fetch> {
    let mut result = Vec::new();
    for (order, (term, selected)) in terms.iter().zip(needed).enumerate() {
        let scattered = coalesce(
            term,
            order,
            selected
                .iter()
                .enumerate()
                .filter_map(|(i, &keep)| keep.then_some(i)),
            COALESCE_GAP,
            MAX_RANGE_BYTES,
        );
        if scattered.is_empty() {
            continue;
        }
        let bytes: usize = scattered.iter().map(|fetch| fetch.span.len()).sum();
        let total = term.meta.block_bytes() as usize;
        let scattered_cost = bytes + scattered.len() * GET_COST_BYTES;
        let full_cost = total + total.div_ceil(CHUNK_BYTES) * GET_COST_BYTES;
        if scattered_cost <= full_cost {
            result.extend(scattered);
        } else {
            let mut chunks = coalesce(term, order, 0..term.blocks.len(), 0, CHUNK_BYTES);
            for chunk in &mut chunks {
                // Only competitive blocks need to be decoded. The bytes that
                // cover gaps are cheaper to read in a single parallel wave.
                chunk.blocks.retain(|&index| selected[index]);
            }
            chunks.retain(|chunk| !chunk.blocks.is_empty());
            result.extend(chunks);
        }
    }
    result
}

// `budget` is a coalescing target, not permission to bridge arbitrary gaps.
// Return extra physical requests when the byte caps make the target impossible.
fn physical_ranges(requests: &[Request], budget: usize) -> Result<(Vec<Request>, Vec<usize>)> {
    if requests.len() <= budget {
        return Ok((requests.to_vec(), (0..requests.len()).collect()));
    }
    Ok(join_ranges(requests, PHYSICAL_GAP_BYTES))
}

// V7 sets the gap to zero. Every byte in the resulting physical ranges
// must be in a requested header or a competitive forward block.
fn join_ranges(requests: &[Request], gap: u64) -> (Vec<Request>, Vec<usize>) {
    let mut sorted: Vec<_> = (0..requests.len()).collect();
    sorted.sort_unstable_by_key(|&i| (&requests[i].key, requests[i].span.start));
    let mut physical: Vec<Request> = Vec::with_capacity(requests.len());
    let mut mapping = vec![0; requests.len()];
    for i in sorted {
        let request = &requests[i];
        let join = physical.last().is_some_and(|last| {
            last.key == request.key
                && request.span.start.saturating_sub(last.span.end) <= gap
                && request.span.end.max(last.span.end) - last.span.start <= PHYSICAL_SPAN_BYTES
        });
        if join {
            let last = physical.last_mut().expect("preceding range in this pack");
            last.span.end = last.span.end.max(request.span.end);
        } else {
            physical.push(request.clone());
        }
        mapping[i] = physical.len() - 1;
    }
    (physical, mapping)
}

async fn fetch(
    store: &ArchiveStore,
    requests: Vec<Request>,
    budget: usize,
    cache: bool,
) -> Result<(Vec<Bytes>, usize, u64)> {
    let plan = physical_ranges(&requests, budget)?;
    fetch_ranges(store, requests, plan, cache).await
}

async fn fetch_ranges(
    store: &ArchiveStore,
    requests: Vec<Request>,
    (physical, mapping): (Vec<Request>, Vec<usize>),
    cache: bool,
) -> Result<(Vec<Bytes>, usize, u64)> {
    let starts: Vec<_> = physical.iter().map(|request| request.span.start).collect();
    let responses: Vec<_> = stream::iter(physical)
        .map(|request| async move {
            read_range(
                store,
                &request.key,
                request.span.start,
                request.span.end,
                cache,
            )
            .await
        })
        .buffered(MAX_GETS)
        .try_collect()
        .await?;
    let count = responses.iter().filter(|(_, fetched)| *fetched).count();
    let bytes = responses
        .iter()
        .filter(|(_, fetched)| *fetched)
        .map(|(body, _)| body.len() as u64)
        .sum();
    let logical = requests
        .iter()
        .zip(mapping)
        .map(|(request, index)| {
            let base = starts[index];
            responses[index]
                .0
                .slice((request.span.start - base) as usize..(request.span.end - base) as usize)
        })
        .collect();
    Ok((logical, count, bytes))
}

async fn blocking<T: Send + 'static>(
    work: impl FnOnce() -> Result<T> + Send + 'static,
) -> Result<T> {
    tokio::task::spawn_blocking(work)
        .await
        .map_err(|error| ArchiveError::Store(error.to_string()))?
}

#[cfg(test)]
pub(super) async fn search(
    store: &ArchiveStore,
    lookups: Vec<(String, Term)>,
    rows: u32,
    avg: f64,
    k: usize,
    cache: bool,
) -> Result<(Vec<Hit>, usize, usize)> {
    let (hits, scored, ranges, _) = search_waves(store, lookups, rows, avg, k, cache, None).await?;
    Ok((hits, scored, ranges))
}

/// Like `search`, and also reports the number of sequential request waves.
#[cfg(test)]
pub(super) async fn search_waves(
    store: &ArchiveStore,
    lookups: Vec<(String, Term)>,
    rows: u32,
    avg: f64,
    k: usize,
    cache: bool,
    forward: Option<&Forward<'_>>,
) -> Result<(Vec<Hit>, usize, usize, usize)> {
    let found = search_reads(store, lookups, rows, avg, k, cache, forward).await?;
    Ok((found.hits, found.scored, found.ranges, found.waves))
}

/// Result of one query and what it cost in object-store reads.
pub(super) struct Searched {
    pub hits: Vec<Hit>,
    pub scored: usize,
    /// Range requests that reached object storage.
    pub ranges: usize,
    /// Bytes those requests returned.
    pub bytes: u64,
    /// Sequential request waves.
    pub waves: usize,
}

/// Rounds in which essential terms read deeper levels of their impact tier.
const MAX_DEEPEN: usize = 1;
/// Queries with more terms than this keep their request budget for the
/// posting blocks: no deferred skip indexes and no deeper tier levels.
const MAX_TIER_TERMS: usize = 8;

/// What one round of planning decided.
struct Step {
    terms: Vec<IndexedTerm>,
    fetches: Vec<Fetch>,
    rows_wanted: Vec<(u32, u16)>,
    hits: Vec<Hit>,
    count: usize,
    stage: usize,
    resolved: HashSet<u32>,
    /// The skip index of a deferred term must be read first.
    unindexed: bool,
    /// Terms and the number of tier levels to have loaded afterwards.
    deepen: Vec<(usize, usize)>,
    /// Terms to read in full, because too many documents are candidates.
    fulls: Vec<usize>,
    /// Many documents are candidates: the deferred skip indexes ride in the
    /// next request wave, and the round after it is the last.
    heavy: bool,
}

/// With more candidates than this, the blocks that would complete them are
/// scattered over the terms, and the terms that fit are read in full instead.
const MAX_TIER_CANDIDATES: usize = 600;

/// Remote terms that a query reads in full when its candidates are too many:
/// the ones a first wave would have read whole, best scoring first. A term
/// of the forward table completes its candidates by itself.
fn plan_fulls(terms: &[IndexedTerm], room: usize) -> Vec<usize> {
    let mut order: Vec<_> = (0..terms.len())
        .filter(|&i| {
            let term = &terms[i];
            !term.blocks.is_empty()
                && !term.lazy
                && term.dense.is_none()
                && term.meta.end - term.meta.start <= INLINE_BYTES
        })
        .collect();
    order.sort_unstable_by(|&a, &b| terms[b].max_score.total_cmp(&terms[a].max_score));
    let mut remaining = 8 * INLINE_BYTES;
    let mut chosen = Vec::new();
    for i in order {
        let bytes = terms[i].meta.end - terms[i].meta.start;
        if chosen.len() < room && bytes <= remaining {
            remaining -= bytes;
            chosen.push(i);
        }
    }
    chosen
}

/// A document no loaded posting mentions can reach the threshold only through
/// the unread postings of the essential terms. Read deeper into the tier of
/// those terms, far enough that their share of the excess goes away.
fn plan_deepen(terms: &[IndexedTerm], threshold: f64) -> Vec<(usize, usize)> {
    if threshold <= 0.0 {
        return Vec::new();
    }
    let total = upper_sum(
        terms
            .iter()
            .filter(|term| term.remote())
            .map(|term| term.max_score),
    );
    if reordered_bound(total, terms.len()) < threshold {
        return Vec::new();
    }
    let essential = essential_terms(terms, threshold);
    let chosen: Vec<_> = terms
        .iter()
        .enumerate()
        .filter(|&(order, term)| essential[order] && term.level < term.meta.tier.len())
        .collect();
    let share = (total - threshold).max(0.0) / chosen.len().max(1) as f64;
    chosen
        .into_iter()
        .map(|(order, term)| {
            let wanted = (term.max_score - share) / term.idf;
            let levels = &term.meta.tier;
            let to = (term.level..levels.len())
                .find(|&at| levels[at].tail <= wanted)
                .map_or(levels.len(), |at| at + 1);
            (order, to)
        })
        .collect()
}

/// The requests for the skip index of every term that was deferred, and the
/// terms they belong to.
fn index_requests(terms: &[IndexedTerm]) -> (Vec<usize>, Vec<Request>) {
    let pending: Vec<_> = (0..terms.len()).filter(|&i| terms[i].lazy).collect();
    let requests = pending
        .iter()
        .map(|&i| {
            let term = &terms[i].meta;
            Request {
                key: terms[i].key.clone(),
                span: term.start - term.head_bytes()..term.start - u64::from(term.tier_bytes()),
            }
        })
        .collect();
    (pending, requests)
}

/// Parse the skip indexes that `index_requests` asked for.
fn apply_indexes(
    terms: &mut [IndexedTerm],
    pending: &[usize],
    bodies: &[Bytes],
    rows: u32,
) -> Result<()> {
    for (&i, body) in pending.iter().zip(bodies) {
        let term = &mut terms[i];
        term.parse_index(body, rows, term.avg)?;
        term.clamp_blocks();
        term.lazy = false;
    }
    Ok(())
}

/// Read the skip index of every term that was deferred, in one wave.
async fn load_indexes(
    store: &ArchiveStore,
    mut terms: Vec<IndexedTerm>,
    rows: u32,
    used: usize,
    cache: bool,
) -> Result<(Vec<IndexedTerm>, usize, u64)> {
    let (pending, requests) = index_requests(&terms);
    let budget = MAX_GETS.saturating_sub(used).max(requests.len());
    let (bodies, fetched, bytes) = fetch(store, requests, budget, cache).await?;
    let terms = blocking(move || {
        apply_indexes(&mut terms, &pending, &bodies, rows)?;
        Ok(terms)
    })
    .await?;
    Ok((terms, fetched, bytes))
}

/// The forward table of the dense terms of one field.
pub(super) struct Forward<'a> {
    pub root: &'a str,
    pub field: usize,
    pub words: &'a [String],
    pub big: &'a [(u32, u8, u32)],
}

pub(super) async fn search_reads(
    store: &ArchiveStore,
    lookups: Vec<(String, Term)>,
    rows: u32,
    avg: f64,
    k: usize,
    cache: bool,
    forward: Option<&Forward<'_>>,
) -> Result<Searched> {
    if lookups.is_empty() || k == 0 {
        return Ok(Searched {
            hits: Vec::new(),
            scored: 0,
            ranges: 0,
            bytes: 0,
            waves: 0,
        });
    }
    let mut priority: Vec<_> = lookups
        .iter()
        .enumerate()
        .map(|(order, (_, term))| (order, term_max_score(term, avg, weight(rows, term.df))))
        .collect();
    priority.sort_unstable_by(|a, b| b.1.total_cmp(&a.1).then_with(|| a.0.cmp(&b.0)));

    let mut full = vec![false; lookups.len()];
    let mut remaining = 8 * INLINE_BYTES;
    for (order, _) in priority {
        let term = &lookups[order].1;
        let bytes = term.end - term.start + u64::from(term.skip_bytes);
        full[order] = term.skip_bytes == 0
            || (term.tier.is_empty() && bytes <= INLINE_BYTES && bytes <= remaining);
        if full[order] {
            remaining = remaining.saturating_sub(bytes);
        }
    }
    // Preserve a second-wave slot for each possible remote pack when the first
    // wave itself has high fan-out. For very broad queries read each pack once.
    let first_budget = if lookups.len() > MAX_GETS / 2 {
        full.fill(true);
        MAX_GETS
    } else {
        MAX_GETS / 2
    };
    // A dense term with a tier is completed from the forward table. Skip its
    // index, which for the longest lists is hundreds of KiB, until a query
    // needs its blocks.
    let tiered = lookups.len() <= MAX_TIER_TERMS;
    let lazy: Vec<bool> = lookups
        .iter()
        .zip(&full)
        .map(|((_, term), &full)| {
            tiered
                && !full
                && !term.tier.is_empty()
                && forward.is_some_and(|forward| forward.words.contains(&term.word))
        })
        .collect();
    let requests = lookups
        .iter()
        .zip(full.iter().zip(&lazy))
        .map(|((key, term), (&full, &lazy))| {
            // The skip index, unless it is deferred, and the first tier level.
            let first = term.start
                - if lazy {
                    u64::from(term.tier_bytes())
                } else {
                    term.head_bytes()
                };
            let level = term.tier.first().map_or(0, |level| u64::from(level.end));
            let end = if full {
                term.end
            } else {
                term.start - u64::from(term.tier_bytes()) + level
            };
            Request {
                key: key.clone(),
                span: first..end,
            }
        })
        .collect();
    let (first, ranges, first_bytes) = fetch(store, requests, first_budget, cache).await?;
    let width = forward.map_or(0, |forward| forward.words.len());
    if lookups.iter().all(|(_, term)| term.skip_bytes == 0) {
        let (hits, scored) = blocking(move || {
            let input: Vec<_> = lookups
                .into_iter()
                .zip(first)
                .map(|((_, term), bytes)| {
                    // The inline dense rows that end a small term are not blocks.
                    let blocks = bytes.slice(..term.block_bytes() as usize);
                    (term, blocks)
                })
                .collect();
            wand(&input, rows, avg, k)
        })
        .await?;
        return Ok(Searched {
            hits,
            scored,
            ranges,
            bytes: first_bytes,
            waves: 1,
        });
    }

    let mut terms = blocking(move || {
        lookups
            .into_iter()
            .zip(first)
            .zip(full.into_iter().zip(lazy))
            .map(|(((key, term), bytes), (full, lazy))| {
                IndexedTerm::parse(key, term, bytes, rows, avg, Reading { full, lazy, width })
            })
            .collect::<Result<Vec<_>>>()
    })
    .await?;
    let mut resolved: HashSet<u32> = HashSet::new();
    if let Some(forward) = forward {
        for term in terms.iter_mut().filter(|term| term.remote()) {
            term.dense = forward
                .words
                .iter()
                .position(|word| *word == term.meta.word);
        }
        absorb(&mut terms, &mut resolved);
    }
    let big: Arc<Vec<(u32, u8, u32)>> = Arc::new(forward.map_or_else(Vec::new, |f| f.big.to_vec()));
    // Distinct packs still to read: terms that share a pack share its requests.
    let remote_keys = terms
        .iter()
        .filter(|term| term.remote())
        .map(|term| &term.key)
        .collect::<HashSet<_>>()
        .len();
    let mut used = ranges;
    let mut read_bytes = first_bytes;
    let mut waves = 1;
    // Wave 2 reads the blocks of essential terms and completes the most
    // promising documents. Every document that can reach the top-k then has a
    // posting in a loaded block, so wave 3 only completes the exact scores of
    // the remaining candidates, against a threshold that now includes the
    // essential terms and the exact scores of the best. Without remote
    // essential blocks the candidates are already known in wave 2.
    let mut stage = 0;
    let mut deepened = 0;
    let mut mids_read = false;
    // Requests the last stage may still need: one per remote pack and one per
    // chunk of the forward table. Earlier stages reserve this much of the target.
    let forward_keys = if width > 0 {
        (rows as usize).div_ceil(DENSE_CHUNK)
    } else {
        0
    };
    let lazy_terms = terms.iter().filter(|term| term.lazy).count();
    let mut reserve = remote_keys + forward_keys + lazy_terms;
    loop {
        if (1..=2).contains(&stage) && MAX_GETS.saturating_sub(used) < reserve + 8 {
            stage = 3;
        }
        // Rounds before the last keep room for it.
        let early = stage < 3;
        let Step {
            terms: back,
            fetches,
            rows_wanted,
            hits,
            count,
            stage: next_stage,
            resolved: resolved_back,
            unindexed,
            deepen,
            fulls,
            heavy,
        } = blocking(move || {
            let scores: Vec<_> = document_scores(&terms, avg).collect();
            let (hits, count) = top_k(scores.iter().map(|&(doc, score, _)| (doc, score)), k);
            let threshold = if hits.len() == k {
                hits[k - 1].score
            } else {
                0.0
            };
            // The first verification covers the most promising documents,
            // so that their exact scores raise the threshold for the rest.
            let mut rows_wanted = Vec::new();
            let mut unindexed = false;
            let mut heavy_out = false;
            let (needed, next_stage) = match stage {
                0 => {
                    let found = candidates(&terms, &scores, threshold, &resolved);
                    // With many candidates the blocks that would complete them
                    // are scattered: the skip indexes of the dense terms are
                    // read in the next wave, with whatever that wave reads, and
                    // the round after it completes every candidate.
                    let heavy = found.len() > MAX_TIER_CANDIDATES
                        || scattered(&found, width, FORWARD_RANGES);
                    let indexes = heavy && terms.iter().any(|term| term.lazy);
                    if !mids_read && heavy {
                        let room = MAX_GETS.saturating_sub(used + reserve);
                        let fulls = plan_fulls(&terms, room);
                        if !fulls.is_empty() {
                            return Ok(Step {
                                terms,
                                fetches: Vec::new(),
                                rows_wanted,
                                hits,
                                count,
                                stage,
                                resolved,
                                unindexed: false,
                                deepen: Vec::new(),
                                fulls,
                                heavy: indexes,
                            });
                        }
                    }
                    if deepened < MAX_DEEPEN && tiered {
                        let mut deepen = plan_deepen(&terms, threshold);
                        // Deeper levels share the request target with the
                        // completion that must still follow.
                        deepen.truncate(MAX_GETS.saturating_sub(used + reserve));
                        if !deepen.is_empty() {
                            return Ok(Step {
                                terms,
                                fetches: Vec::new(),
                                rows_wanted,
                                hits,
                                count,
                                stage,
                                resolved,
                                unindexed: false,
                                deepen,
                                fulls: Vec::new(),
                                heavy: indexes,
                            });
                        }
                    }
                    if !heavy && index_needed(&terms, threshold) {
                        return Ok(Step {
                            terms,
                            fetches: Vec::new(),
                            rows_wanted,
                            hits,
                            count,
                            stage,
                            resolved,
                            unindexed: true,
                            deepen: Vec::new(),
                            fulls: Vec::new(),
                            heavy: false,
                        });
                    }
                    let mut needed = select_essential(&terms, threshold);
                    rows_wanted = mark(
                        &terms,
                        &mut needed,
                        &found,
                        usize::MAX,
                        width,
                        Limit::Round(FORWARD_RANGES),
                        &mut unindexed,
                    );
                    heavy_out = indexes;
                    (needed, if heavy { 3 } else { 1 })
                }
                1 => {
                    // Verify the most promising candidates again, against the
                    // threshold their exact scores have raised, before the
                    // last stage takes whatever remains.
                    let found = candidates(&terms, &scores, threshold, &resolved);
                    if !mids_read && found.len() > MAX_TIER_CANDIDATES {
                        let room = MAX_GETS.saturating_sub(used + reserve);
                        let fulls = plan_fulls(&terms, room);
                        if !fulls.is_empty() {
                            return Ok(Step {
                                terms,
                                fetches: Vec::new(),
                                rows_wanted,
                                hits,
                                count,
                                stage,
                                resolved,
                                unindexed: false,
                                deepen: Vec::new(),
                                fulls,
                                heavy: false,
                            });
                        }
                    }
                    let left = MAX_GETS.saturating_sub(used);
                    let mut needed = Vec::new();
                    rows_wanted = mark(
                        &terms,
                        &mut needed,
                        &found,
                        usize::MAX,
                        width,
                        Limit::Round(FORWARD_RANGES.min(left / 3).max(4)),
                        &mut unindexed,
                    );
                    heavy_out = terms.iter().any(|term| term.lazy);
                    (needed, 3)
                }
                3 => {
                    let found = candidates(&terms, &scores, threshold, &resolved);
                    // The forward ranges and posting ranges share the remaining
                    // request target. Byte caps take priority when it cannot be met.
                    // Scattered rows that would need merging across tens
                    // of MiB of the table give way to the posting blocks
                    // of the dense terms, which are far fewer bytes.
                    let left = MAX_GETS.saturating_sub(used);
                    // Dense blocks need their indexes first, then one request
                    // per pack: only when both still fit in what is left.
                    let blocks_fit =
                        left > terms.iter().filter(|term| term.lazy).count() + remote_keys;
                    let mut needed = Vec::new();
                    rows_wanted = mark(
                        &terms,
                        &mut needed,
                        &found,
                        usize::MAX,
                        width,
                        Limit::Last(left, blocks_fit),
                        &mut unindexed,
                    );
                    let others = plan(&terms, needed.clone()).len();
                    if others + row_groups(&rows_wanted, width).len() > left {
                        needed = Vec::new();
                        let room = left.saturating_sub(others);
                        rows_wanted = mark(
                            &terms,
                            &mut needed,
                            &found,
                            usize::MAX,
                            width,
                            Limit::Last(room, blocks_fit),
                            &mut unindexed,
                        );
                    }
                    (needed, 4)
                }
                _ => (Vec::new(), 4),
            };
            if unindexed {
                // Reading the dense terms' blocks needs their index first.
                return Ok(Step {
                    terms,
                    fetches: Vec::new(),
                    rows_wanted: Vec::new(),
                    hits,
                    count,
                    stage,
                    resolved,
                    unindexed: true,
                    deepen: Vec::new(),
                    fulls: Vec::new(),
                    heavy: false,
                });
            }
            let fetches = plan(&terms, needed);
            Ok(Step {
                terms,
                fetches,
                rows_wanted,
                hits,
                count,
                stage: next_stage,
                resolved,
                unindexed: false,
                deepen: Vec::new(),
                fulls: Vec::new(),
                heavy: heavy_out,
            })
        })
        .await?;
        stage = next_stage;
        terms = back;
        resolved = resolved_back;
        if !fulls.is_empty() {
            let mut requests: Vec<_> = fulls
                .iter()
                .map(|&order| Request {
                    key: terms[order].key.clone(),
                    span: terms[order].meta.start..terms[order].meta.end,
                })
                .collect();
            let (pending, more) = if heavy {
                index_requests(&terms)
            } else {
                (Vec::new(), Vec::new())
            };
            requests.extend(more);
            let budget = MAX_GETS.saturating_sub(used).max(requests.len());
            let (mut bodies, fetched, fetched_bytes) =
                fetch(store, requests, budget, cache).await?;
            let index_bodies = bodies.split_off(fulls.len());
            (terms, resolved) = blocking(move || {
                for (&order, body) in fulls.iter().zip(bodies) {
                    terms[order].load_data(&body, width)?;
                }
                apply_indexes(&mut terms, &pending, &index_bodies, rows)?;
                absorb(&mut terms, &mut resolved);
                Ok((terms, resolved))
            })
            .await?;
            used += fetched;
            read_bytes += fetched_bytes;
            waves += 1;
            mids_read = true;
            if heavy {
                reserve = remote_keys + forward_keys;
                stage = 3;
            }
            continue;
        }
        if !deepen.is_empty() {
            let mut requests: Vec<_> = deepen
                .iter()
                .map(|&(order, to)| Request {
                    key: terms[order].key.clone(),
                    span: terms[order].level_span(to),
                })
                .collect();
            let (pending, more) = if heavy {
                index_requests(&terms)
            } else {
                (Vec::new(), Vec::new())
            };
            requests.extend(more);
            let budget = MAX_GETS.saturating_sub(used).max(requests.len());
            let (mut bodies, fetched, fetched_bytes) =
                fetch(store, requests, budget, cache).await?;
            let index_bodies = bodies.split_off(deepen.len());
            if heavy {
                reserve = remote_keys + forward_keys;
            }
            (terms, resolved) = blocking(move || {
                for (&(order, to), body) in deepen.iter().zip(bodies) {
                    terms[order].load_levels(&body, to, rows, width)?;
                }
                apply_indexes(&mut terms, &pending, &index_bodies, rows)?;
                absorb(&mut terms, &mut resolved);
                Ok((terms, resolved))
            })
            .await?;
            used += fetched;
            read_bytes += fetched_bytes;
            waves += 1;
            deepened += 1;
            continue;
        }
        if unindexed {
            let (loaded, fetched, fetched_bytes) =
                load_indexes(store, terms, rows, used, cache).await?;
            terms = loaded;
            used += fetched;
            read_bytes += fetched_bytes;
            waves += 1;
            continue;
        }
        if fetches.is_empty() && rows_wanted.is_empty() {
            return Ok(Searched {
                hits,
                scored: count,
                ranges: used,
                bytes: read_bytes,
                waves,
            });
        }
        let mut requests: Vec<Request> = fetches
            .iter()
            .map(|fetch| {
                let term = &terms[fetch.order];
                Request {
                    key: term.key.clone(),
                    span: term.meta.start + fetch.span.start as u64
                        ..term.meta.start + fetch.span.end as u64,
                }
            })
            .collect();
        // Rows of the forward table that are close together share a range.
        let groups = row_groups(&rows_wanted, width);
        if let Some(forward) = forward {
            for &(first_row, last_row) in &groups {
                let (first_doc, last_doc) = (
                    rows_wanted[first_row].0 as usize,
                    rows_wanted[last_row].0 as usize,
                );
                requests.push(Request {
                    key: fwd_key(forward.root, forward.field, first_doc / DENSE_CHUNK),
                    span: ((first_doc % DENSE_CHUNK) * width) as u64
                        ..((last_doc % DENSE_CHUNK + 1) * width) as u64,
                });
            }
        }
        let forward_count = requests.len() - fetches.len();
        let (pending, more) = if heavy {
            index_requests(&terms)
        } else {
            (Vec::new(), Vec::new())
        };
        requests.extend(more);
        // Keep one request per remote pack available for a later wave.
        let distinct = requests
            .iter()
            .map(|request| &request.key)
            .collect::<HashSet<_>>()
            .len();
        let budget = MAX_GETS
            .saturating_sub(used)
            .saturating_sub(if early { reserve } else { 0 })
            .max(distinct);
        let (mut bodies, fetched, fetched_bytes) = fetch(store, requests, budget, cache).await?;
        used += fetched;
        read_bytes += fetched_bytes;
        waves += 1;
        let mut forward_bodies = bodies.split_off(fetches.len());
        let index_bodies = forward_bodies.split_off(forward_count);
        if heavy {
            reserve = remote_keys + forward_keys;
        }
        let big = big.clone();
        (terms, resolved) = blocking(move || {
            let mut decoded = Vec::new();
            for (fetch, bytes) in fetches.into_iter().zip(bodies) {
                let term = &mut terms[fetch.order];
                for index in fetch.blocks {
                    let block = &term.blocks[index];
                    let span = block.payload.start - fetch.span.start
                        ..block.payload.end - fetch.span.start;
                    block.decode(&bytes[span], &mut decoded)?;
                    term.loaded[index] = true;
                    term.postings.extend_from_slice(&decoded);
                }
            }
            for ((first_row, last_row), bytes) in groups.into_iter().zip(forward_bodies) {
                let first_doc = rows_wanted[first_row].0 as usize;
                for &(doc, len) in &rows_wanted[first_row..=last_row] {
                    let base = (doc as usize - first_doc) * width;
                    let row = bytes.get(base..base + width).ok_or_else(corrupt)?;
                    for term in terms.iter_mut() {
                        let Some(ordinal) = term.dense else { continue };
                        let mut tf = u32::from(row[ordinal]);
                        if tf == 255 {
                            let at = big
                                .partition_point(|&(d, o, _)| (d, usize::from(o)) < (doc, ordinal));
                            tf = big
                                .get(at)
                                .filter(|&&(d, o, _)| (d, usize::from(o)) == (doc, ordinal))
                                .map(|&(_, _, tf)| tf)
                                .ok_or_else(corrupt)?;
                        }
                        if tf > 0 {
                            term.postings.push((doc, tf, len));
                        }
                    }
                    resolved.insert(doc);
                }
            }
            apply_indexes(&mut terms, &pending, &index_bodies, rows)?;
            for term in &mut terms {
                term.postings.sort_unstable_by_key(|posting| posting.0);
                term.postings.dedup_by_key(|posting| posting.0);
            }
            Ok((terms, resolved))
        })
        .await?;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bounded_fetch_keeps_distant_terms_separate() {
        let requests = [100..110, 120..130, 100_000_000..100_000_010].map(|span| Request {
            key: "shared-pack".into(),
            span,
        });
        let (physical, mapping) = physical_ranges(&requests, 2).unwrap();
        let spans: Vec<_> = physical.into_iter().map(|request| request.span).collect();
        assert_eq!(spans, [100..130, 100_000_000..100_000_010]);
        assert_eq!(mapping, [0, 0, 1]);
    }

    fn requests(key: &str, spans: &[Range<u64>]) -> Vec<Request> {
        spans
            .iter()
            .map(|span| Request {
                key: key.into(),
                span: span.clone(),
            })
            .collect()
    }

    #[test]
    fn block_max_ranges_merge_neighbors_but_never_cross_a_gap() {
        let input = requests("fwd", &[20..30, 0..10, 31..42, 10..20]);
        let (physical, mapping) = join_ranges(&input, 0);
        let spans: Vec<_> = physical.into_iter().map(|request| request.span).collect();
        assert_eq!(spans, [0..30, 31..42]);
        assert_eq!(mapping, [0, 0, 1, 0]);
    }

    #[test]
    fn physical_ranges_preserve_wide_gaps_even_when_budget_cannot_be_met() {
        const MIB: u64 = 1 << 20;
        // Every gap is far wider than 512 KiB; gaps are 2, 3, 5, 9 and 17 MiB.
        let spans = [
            0..10,
            2 * MIB..2 * MIB + 10,
            5 * MIB..5 * MIB + 10,
            10 * MIB..10 * MIB + 10,
            19 * MIB..19 * MIB + 10,
            36 * MIB..36 * MIB + 10,
        ];
        let input = requests("fwd", &spans);
        for budget in 1..=spans.len() {
            let (physical, mapping) = physical_ranges(&input, budget).unwrap();
            assert_eq!(physical.len(), spans.len(), "budget {budget}");
            for (request, &index) in input.iter().zip(&mapping) {
                let covering = &physical[index].span;
                assert!(covering.start <= request.span.start && request.span.end <= covering.end);
            }
        }
        let (physical, mapping) = physical_ranges(&input, 4).unwrap();
        assert_eq!(physical[0].span, 0..10);
        assert_eq!(mapping, [0, 1, 2, 3, 4, 5]);
    }

    #[test]
    fn physical_ranges_keep_wide_gaps_apart_within_budget() {
        let input = requests(
            "fwd",
            &[0..10, 50_000_000..50_000_010, 90_000_000..90_000_010],
        );
        let (physical, mapping) = physical_ranges(&input, 3).unwrap();
        assert_eq!(physical.len(), 3);
        assert_eq!(mapping, [0, 1, 2]);
    }

    #[test]
    fn physical_ranges_enforce_the_gap_boundary_and_map_nested_reads() {
        let cap = PHYSICAL_GAP_BYTES;
        let input = requests(
            "pack",
            &[0..10, 2..8, cap + 10..cap + 20, 2 * cap + 21..2 * cap + 31],
        );
        let (physical, mapping) = physical_ranges(&input, 1).unwrap();
        assert_eq!(physical.len(), 2);
        assert_eq!(physical[0].span, 0..cap + 20);
        assert_eq!(physical[1].span, 2 * cap + 21..2 * cap + 31);
        assert_eq!(mapping, [0, 0, 0, 1]);
    }

    #[test]
    fn physical_ranges_cap_accumulated_small_gaps() {
        let spans: Vec<_> = (0..40).map(|i| i * 100_000..i * 100_000 + 10).collect();
        let input = requests("fwd", &spans);
        let (physical, mapping) = physical_ranges(&input, 1).unwrap();
        assert!(physical.len() > 1);
        assert!(physical
            .iter()
            .all(|r| r.span.end - r.span.start <= PHYSICAL_SPAN_BYTES));
        for (logical, index) in input.iter().zip(mapping) {
            let covering = &physical[index].span;
            assert!(covering.start <= logical.span.start && logical.span.end <= covering.end);
        }
    }

    #[test]
    fn physical_ranges_never_join_different_objects() {
        let mut input = requests("fwd/0", &[0..10, 40_000_000..40_000_010]);
        input.extend(requests("fwd/1", &[0..10, 40_000_000..40_000_010]));
        let (physical, mapping) = physical_ranges(&input, 2).unwrap();
        assert_eq!(physical.len(), 4);
        assert!(physical.iter().all(|r| r.span.end - r.span.start == 10));
        assert_eq!(physical[mapping[0]].key, "fwd/0");
        assert_eq!(physical[mapping[2]].key, "fwd/1");
        // Neither a key boundary nor a wide gap may be crossed for a budget.
        let (physical, _) = physical_ranges(&input, 1).unwrap();
        assert_eq!(physical.len(), 4);
    }
}
