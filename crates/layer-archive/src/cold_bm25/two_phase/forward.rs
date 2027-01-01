//! Cold BM25 over a v6 sidecar: essential terms propose, the forward index
//! disposes.
//!
//! A query reads only as much of its terms as it needs to *name* every
//! document that can reach the top-k, and then resolves those documents
//! exactly with the per-document forward index. It does not scan the postings
//! of a term to learn the frequency of that term in a few documents: a list is
//! read whole only when one request settles more candidates than verifying
//! them would take (see below), and never for the densest terms.
//!
//! State: for every term, the best postings by impact read so far (a prefix of
//! its impact tier, or the whole list). A document that no loaded posting
//! mentions can score at most the sum, over the terms, of the best impact that
//! may still be unread (`unseen`). A document that is mentioned has a known
//! lower bound (the terms it is seen in) and an upper bound (the other terms,
//! each at its bound for a document of that length). Rounds repeat until
//!
//! 1. `unseen` is below the threshold, the k-th best lower bound, so that no
//!    unnamed document can enter the top-k, and
//! 2. every named document whose upper bound reaches the threshold has an
//!    exact score: its terms are all read or the forward index was consulted.
//!
//! A round either reads more of a term (its next impact level, or its whole
//! list) or verifies the most promising candidates, best upper bound first, so
//! that their exact scores raise the threshold for the rest. The choice is a
//! matter of cost: a request is worth about `GET_KB` of transfer, a verified
//! document costs one request, and a read that settles several candidates at
//! once (every candidate that lacks the term loses the slack the term held for
//! it) beats verifying them one by one. Terms are read in order of the bound
//! they remove per unit of cost, so rare terms come first and the lists of the
//! commonest terms are never read when anything else will do.
//!
//! The densest terms of a field, when the sidecar has the resident table of
//! common terms, are known exactly in every document: they add no slack to a
//! candidate, never need a read, and never need a forward block.
//!
//! Exact scores add the terms in dictionary order, the order of the
//! full-postings oracle.
//!
//! Memory of one query: the bodies of the requests of the wave being decoded
//! (the bytes the wave reads, released as soon as it is decoded), 12 bytes for
//! each posting of the lists read (a long list is read whole only when one
//! request settles more candidates than verifying them would), and per
//! evaluation at most `MAX_CANDIDATES` candidates and `SAMPLE_CANDIDATES`
//! sampled ones, plus a buffer of documents in reach of the threshold that is
//! pruned as the threshold rises and capped at `KEEP_LIMIT`. An evaluation of
//! many postings splits the document space over up to `MAX_SCAN_THREADS`
//! threads; the answer does not depend on how.
use super::*;
use crate::forward::{decode_block, object_key, CommonTable, ForwardIndex};
use std::collections::HashMap;

/// Where the forward index of the queried field lives.
pub(in crate::cold_bm25) struct Full<'a> {
    pub root: &'a str,
    pub field: usize,
    pub index: &'a ForwardIndex,
    /// The resident frequencies of the densest terms, when the field has them.
    pub common: Option<Arc<CommonTable>>,
}

/// The terms of a query that the table of common terms knows, in every
/// document, exactly.
struct Commons {
    table: Option<Arc<CommonTable>>,
    /// Position in the table of each query term.
    ordinal: Vec<Option<usize>>,
}

impl Commons {
    fn new(table: Option<Arc<CommonTable>>, terms: &[IndexedTerm]) -> Self {
        let ordinal = terms
            .iter()
            .map(|term| {
                table
                    .as_ref()
                    .and_then(|table| table.ordinal_of(term.meta.fwd))
            })
            .collect();
        Self { table, ordinal }
    }

    /// The frequency of a term in a document, when the table knows it.
    fn tf(&self, order: usize, doc: u32) -> Option<u32> {
        let (table, ordinal) = (self.table.as_ref()?, self.ordinal[order]?);
        Some(table.tf(doc, ordinal))
    }

    /// Terms of the table, as a mask over the first 128 terms.
    fn mask(&self) -> u128 {
        self.ordinal
            .iter()
            .enumerate()
            .filter(|&(order, ordinal)| order < 128 && ordinal.is_some())
            .fold(0u128, |mask, (order, _)| mask | 1 << order)
    }
}

/// A tuning constant. Replay benchmarks override it with `LAYER_FWD_<NAME>`.
fn knob(name: &str, default: usize) -> usize {
    if cfg!(test) {
        std::env::var(format!("LAYER_FWD_{name}"))
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(default)
    } else {
        default
    }
}

/// A query of at most this many terms whose lists are small in total is read
/// whole in one wave: the exact scores follow with no forward lookups.
const WHOLE_QUERY_TERMS: usize = 12;
/// Unit tests use a smaller limit, so that small fixtures have a second wave.
const WHOLE_QUERY_BYTES: u64 = if cfg!(test) { 32 * 1024 } else { 768 * 1024 };
/// Most terms the first wave of any other query reads.
const FIRST_WAVE_TERMS: usize = 4;
/// Most terms one round reads deeper.
const ADVANCE_TERMS: usize = 4;
/// With no more candidates than this, they are simply verified: a read that
/// would settle some of them costs about as much as verifying them.
const VERIFY_FREE: usize = 4;
/// Most documents one verification wave reads, however large the top-k.
const MAX_VERIFY_BATCH: usize = 128;
/// Candidates kept in memory per round, best upper bound first.
const MAX_CANDIDATES: usize = 2048;
/// Documents kept in reach of the threshold before the buffer is pruned, and
/// the most it may hold after pruning before the evaluation looks again.
const KEEP_FLOOR: usize = 1 << 16;
const KEEP_LIMIT: usize = 1 << 20;
/// Sampled candidates kept, and the share of documents sampled.
const SAMPLE_CANDIDATES: usize = 4096;
const SAMPLE_EVERY: u64 = 16;

/// Whether a document is in the sample of candidates: a fixed hash, so that
/// the same documents are sampled in every round.
fn sampled(doc: u32) -> bool {
    let mut x = u64::from(doc).wrapping_mul(0x9E37_79B9_7F4A_7C15);
    x ^= x >> 29;
    x = x.wrapping_mul(0xBF58_476D_1CE4_E5B9);
    (x ^ (x >> 32)) % SAMPLE_EVERY == 0
}
/// A whole-list read is split into requests of this size.
const WHOLE_CHUNK: u64 = 4 * 1024 * 1024;

#[derive(Clone, Copy, Debug)]
enum Move {
    /// Read the tier levels up to this many.
    Level(usize),
    /// Read every posting.
    Whole,
}

/// Bytes of the whole list of a term, with its skip index.
fn whole_bytes(term: &IndexedTerm) -> u64 {
    term.meta.block_bytes() + u64::from(term.meta.skip_bytes)
}

/// Range of the pack that holds the whole list: the skip index, the tier that
/// follows it, and the blocks.
fn whole_span(term: &IndexedTerm) -> Range<u64> {
    let meta = &term.meta;
    if meta.skip_bytes == 0 {
        meta.start..meta.start + meta.block_bytes()
    } else {
        meta.start - meta.head_bytes()..meta.end
    }
}

/// The best impact bound of an unread posting once `mv` has been applied.
fn bound_after(term: &IndexedTerm, mv: Move) -> f64 {
    match mv {
        Move::Whole => 0.0,
        Move::Level(to) => (term.meta.tier[to - 1].tail * term.idf).min(term.max_score),
    }
}

fn spans(term: &IndexedTerm, mv: Move) -> Vec<Range<u64>> {
    match mv {
        Move::Level(to) => vec![term.level_span(to)],
        Move::Whole => {
            let span = whole_span(term);
            let mut out = Vec::new();
            let mut at = span.start;
            while at < span.end {
                let end = (at + WHOLE_CHUNK).min(span.end);
                out.push(at..end);
                at = end;
            }
            out
        }
    }
}

/// Decode a whole list into a term whose postings were unread or partly read.
fn load_whole(term: &mut IndexedTerm, bytes: &[u8], rows: u32) -> Result<()> {
    if term.meta.skip_bytes == 0 {
        let mut input = bytes
            .get(..term.meta.block_bytes() as usize)
            .ok_or_else(corrupt)?;
        let mut postings: Vec<Posting> = Vec::new();
        let mut decoded = Vec::new();
        while let Some(block) = Block::next(&mut input, rows)? {
            if postings.last().is_some_and(|p| p.0 >= block.first) {
                return Err(corrupt());
            }
            block.decode(&mut decoded)?;
            postings.extend_from_slice(&decoded);
        }
        if postings.len() != term.meta.df as usize {
            return Err(corrupt());
        }
        term.postings = postings;
    } else {
        let (index, rest) = bytes
            .split_at_checked(term.meta.skip_bytes as usize)
            .ok_or_else(corrupt)?;
        term.blocks.clear();
        term.parse_index(index, rows, term.avg)?;
        let (_, data) = rest
            .split_at_checked(term.meta.tier_bytes() as usize)
            .ok_or_else(corrupt)?;
        if term.postings.is_empty() {
            // Nothing read yet: the blocks are in document order, and need
            // neither a merge nor a sort.
            let mut postings: Vec<Posting> = Vec::with_capacity(term.meta.df as usize);
            let mut decoded = Vec::new();
            for block in std::mem::take(&mut term.blocks) {
                block.decode(
                    data.get(block.payload.clone()).ok_or_else(corrupt)?,
                    &mut decoded,
                )?;
                postings.extend_from_slice(&decoded);
            }
            if postings.len() != term.meta.df as usize {
                return Err(corrupt());
            }
            term.loaded.clear();
            term.postings = postings;
        } else {
            term.load_data(data, 0)?;
        }
    }
    term.lazy = false;
    Ok(())
}

/// Bound of a query term on any document that no loaded posting mentions.
fn unseen_bound(terms: &[IndexedTerm]) -> f64 {
    if terms.iter().all(|term| !term.remote()) {
        return 0.0;
    }
    let sum = upper_sum(
        terms
            .iter()
            .filter(|term| term.remote())
            .map(|term| term.max_score),
    );
    reordered_bound(sum, terms.len())
}

#[derive(Clone)]
struct Cand {
    ub: f64,
    /// Sum of the terms known for the document.
    lb: f64,
    doc: u32,
    len: u16,
    /// Terms (by position, below 128) whose frequency in the document is known.
    known: u128,
}

struct Eval {
    hits: Vec<Hit>,
    seen: usize,
    theta: f64,
    unseen: f64,
    /// Best upper bound first; at most `MAX_CANDIDATES`.
    cands: Vec<Cand>,
    /// Documents that need an exact score before the answer is final.
    pending: usize,
    /// A uniform sample of those documents, in document order, from which the
    /// effect of a read on all of them is estimated.
    sample: Vec<Cand>,
}

#[derive(Clone, Copy, PartialEq)]
struct Lower(f64);

impl Eq for Lower {}
impl Ord for Lower {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.0.total_cmp(&other.0)
    }
}
impl PartialOrd for Lower {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

/// The `k` best lower bounds seen so far.
struct Lowest {
    heap: BinaryHeap<Reverse<Lower>>,
    k: usize,
}

impl Lowest {
    fn new(k: usize) -> Self {
        Self {
            heap: BinaryHeap::new(),
            k,
        }
    }

    /// The k-th best so far, or zero while there are fewer than k.
    fn current(&self) -> f64 {
        if self.heap.len() == self.k {
            self.heap.peek().map_or(0.0, |worst| worst.0 .0)
        } else {
            0.0
        }
    }

    /// Offer a bound; returns the k-th best afterwards.
    fn offer(&mut self, value: f64) -> f64 {
        if self.heap.len() < self.k {
            self.heap.push(Reverse(Lower(value)));
        } else if let Some(mut worst) = self.heap.peek_mut().filter(|worst| Lower(value) > worst.0)
        {
            *worst = Reverse(Lower(value));
        }
        self.current()
    }
}

/// Walk every document in `range` that a loaded posting mentions, in
/// document order, with the terms that mention it. `known` holds
/// `(term, tf)` in term order.
fn walk(
    terms: &[IndexedTerm],
    range: Range<u32>,
    mut visit: impl FnMut(u32, u16, &[(usize, u32)]),
) {
    let mut cursors: BinaryHeap<_> = terms
        .iter()
        .enumerate()
        .filter_map(|(order, term)| {
            let first = term.postings.partition_point(|p| p.0 < range.start);
            term.postings
                .get(first)
                .filter(|p| p.0 < range.end)
                .map(|p| Reverse((p.0, order, first)))
        })
        .collect();
    let mut known: Vec<(usize, u32)> = Vec::new();
    while let Some(&Reverse((doc, _, _))) = cursors.peek() {
        known.clear();
        let mut len = 0;
        while let Some(&Reverse((next, order, index))) = cursors.peek() {
            if next != doc {
                break;
            }
            let (_, tf, l) = terms[order].postings[index];
            known.push((order, tf));
            len = l;
            if let Some(following) = terms[order]
                .postings
                .get(index + 1)
                .filter(|p| p.0 < range.end)
            {
                *cursors.peek_mut().expect("active posting cursor") =
                    Reverse((following.0, order, index + 1));
            } else {
                cursors.pop();
            }
        }
        visit(doc, len, &known);
    }
}

/// The most that the open terms can add to any document: the sum of their
/// bounds, rounded up.
fn unseen_bound_of_open(probe: &Probe<'_>) -> f64 {
    upper_sum(probe.open.iter().map(|&order| probe.terms[order].max_score))
}

/// What a document looks like to the planner: the sum of the terms it is
/// known to hold, in term order, whether some term is still unknown for it,
/// and an upper bound on its score.
struct Assessment {
    partial: f64,
    open: bool,
    upper: f64,
}

/// Longest document length with a precomputed bound for every open term.
const BOUND_TABLE: usize = 2048;

/// The facts about a query that every document is assessed against.
struct Probe<'a> {
    terms: &'a [IndexedTerm],
    commons: &'a Commons,
    avg: f64,
    /// Terms the table of common terms knows, as `(term, ordinal)`.
    common: Vec<(usize, usize)>,
    /// Terms that can still hold a document unseen by the loaded postings: not
    /// fully read, and not in the table.
    open: Vec<usize>,
    is_open: Vec<bool>,
    /// The bound of every open term for each document length below the table.
    bounds: Vec<Vec<f64>>,
}

impl<'a> Probe<'a> {
    fn new(terms: &'a [IndexedTerm], commons: &'a Commons) -> Self {
        let common: Vec<(usize, usize)> = commons
            .ordinal
            .iter()
            .enumerate()
            .filter_map(|(order, ordinal)| ordinal.map(|ordinal| (order, ordinal)))
            .collect();
        let is_open: Vec<bool> = terms
            .iter()
            .enumerate()
            .map(|(order, term)| term.remote() && commons.ordinal[order].is_none())
            .collect();
        let open: Vec<usize> = (0..terms.len()).filter(|&order| is_open[order]).collect();
        let bounds = open
            .iter()
            .map(|&order| {
                (0..BOUND_TABLE)
                    .map(|len| terms[order].length_bound(len as u16))
                    .collect()
            })
            .collect();
        Self {
            terms,
            commons,
            avg: terms.first().map_or(0.0, |term| term.avg),
            common,
            open,
            is_open,
            bounds,
        }
    }

    /// A term is known for a document when a loaded posting holds it, when
    /// the table of common terms does, or when its whole list was read.
    /// `known` holds the loaded postings that mention the document, in term
    /// order.
    fn assess(&self, doc: u32, len: u16, known: &[(usize, u32)], bounds: bool) -> Assessment {
        let mut partial = 0.0;
        let (mut at, mut next) = (0, 0);
        let mut known_open = 0;
        while at < known.len() || next < self.common.len() {
            let posting = known.get(at).map_or(usize::MAX, |entry| entry.0);
            let table = self.common.get(next).map_or(usize::MAX, |entry| entry.0);
            if table <= posting {
                // The table is exact for its terms, whatever a posting says.
                let (order, ordinal) = self.common[next];
                next += 1;
                at += usize::from(table == posting);
                let tf = self
                    .commons
                    .table
                    .as_ref()
                    .map_or(0, |table| table.tf(doc, ordinal));
                if tf > 0 {
                    partial += score(tf, len, self.avg, self.terms[order].idf);
                }
            } else {
                let (order, tf) = known[at];
                at += 1;
                known_open += usize::from(self.is_open[order]);
                partial += score(tf, len, self.avg, self.terms[order].idf);
            }
        }
        let open = known_open < self.open.len();
        let mut upper = 0.0;
        if bounds {
            upper = (upper + partial).next_up();
            if open {
                let mut at = 0;
                for (slot, &order) in self.open.iter().enumerate() {
                    while at < known.len() && known[at].0 < order {
                        at += 1;
                    }
                    if known.get(at).is_some_and(|entry| entry.0 == order) {
                        continue;
                    }
                    let bound = self.bounds[slot]
                        .get(usize::from(len))
                        .copied()
                        .unwrap_or_else(|| self.terms[order].length_bound(len));
                    upper = (upper + bound).next_up();
                }
            }
        }
        Assessment {
            partial,
            open,
            upper,
        }
    }
}

/// What one slice of the document space contributes to an evaluation.
struct Slice {
    seen: usize,
    lower: Lowest,
    best: BinaryHeap<Reverse<Hit>>,
    kept: Vec<Cand>,
    overflow: bool,
}

pub(super) fn offer_hit(best: &mut BinaryHeap<Reverse<Hit>>, k: usize, doc: u32, score: f64) {
    let hit = Reverse(Hit { doc, score });
    if best.len() < k {
        best.push(hit);
    } else if let Some(mut worst) = best.peek_mut().filter(|worst| hit.0 > worst.0) {
        *worst = hit;
    }
}

/// Scan the documents of `range`: their lower bounds, the exact ones, and the
/// documents that can still reach the threshold, as far as it is known. The
/// threshold only rises while the postings stream by, so a document under it
/// now stays under it. The buffer is pruned now and then, so that it holds
/// roughly the candidates, not every document seen.
fn scan(probe: &Probe<'_>, verified: &HashMap<u32, f64>, k: usize, range: Range<u32>) -> Slice {
    let n = probe.terms.len();
    let common_mask = probe.commons.mask();
    let has_verified = !verified.is_empty();
    let slack = unseen_bound_of_open(probe);
    // The bounds of this slice alone are what goes back to the caller. The
    // threshold that prunes here also counts the verified documents, which
    // every slice knows, so they are never counted twice in the end.
    let mut own = Lowest::new(k);
    let mut lower = Lowest::new(k);
    for &value in verified.values().filter(|&&value| value > 0.0) {
        lower.offer(value);
    }
    let mut best = BinaryHeap::new();
    let mut seen = 0;
    let mut kept: Vec<Cand> = Vec::new();
    let mut prune_at = KEEP_FLOOR;
    let mut overflow = false;
    walk(probe.terms, range, |doc, len, known| {
        if has_verified && verified.contains_key(&doc) {
            return;
        }
        seen += 1;
        let state = probe.assess(doc, len, known, false);
        own.offer(state.partial);
        let running = lower.offer(state.partial);
        if !state.open && state.partial > 0.0 {
            offer_hit(&mut best, k, doc, state.partial);
        }
        if !state.open || overflow {
            return;
        }
        // The most the open terms could add comes first, and is cheap.
        if reordered_bound((state.partial + slack).next_up(), n) < running {
            return;
        }
        let state = probe.assess(doc, len, known, true);
        if reordered_bound(state.upper, n) >= running {
            kept.push(Cand {
                ub: state.upper,
                lb: state.partial,
                doc,
                len,
                known: common_mask
                    | known
                        .iter()
                        .filter(|&&(o, _)| o < 128)
                        .fold(0u128, |mask, &(o, _)| mask | 1 << o),
            });
            if kept.len() >= prune_at {
                kept.retain(|cand| reordered_bound(cand.ub, n) >= running);
                prune_at = (2 * kept.len()).max(KEEP_FLOOR);
                if kept.len() > KEEP_LIMIT {
                    overflow = true;
                    kept = Vec::new();
                }
            }
        }
    });
    Slice {
        seen,
        lower: own,
        best,
        kept,
        overflow,
    }
}

/// Postings below this many are scanned on one thread.
const PARALLEL_POSTINGS: usize = if cfg!(test) { 2_000 } else { 400_000 };
const MAX_SCAN_THREADS: usize = 8;

/// Boundaries that cut the document space into slices of about as many
/// postings, taken from the longest loaded list.
fn slices(terms: &[IndexedTerm]) -> Vec<Range<u32>> {
    let total: usize = terms.iter().map(|term| term.postings.len()).sum();
    let threads = std::thread::available_parallelism().map_or(1, usize::from);
    let parts = if total < PARALLEL_POSTINGS {
        1
    } else {
        threads.min(MAX_SCAN_THREADS)
    };
    let longest = terms
        .iter()
        .map(|term| &term.postings)
        .max_by_key(|list| list.len());
    let mut cuts = vec![0u32];
    if let Some(list) = longest.filter(|_| parts > 1) {
        for part in 1..parts {
            let doc = list[part * list.len() / parts].0;
            if cuts.last().is_some_and(|&last| doc > last) {
                cuts.push(doc);
            }
        }
    }
    cuts.push(u32::MAX);
    cuts.windows(2).map(|pair| pair[0]..pair[1]).collect()
}

fn evaluate(
    terms: &[IndexedTerm],
    commons: &Commons,
    verified: &HashMap<u32, f64>,
    k: usize,
) -> Eval {
    let n = terms.len();
    let probe = Probe::new(terms, commons);
    let ranges = slices(terms);
    let mut parts: Vec<Slice> = if ranges.len() == 1 {
        vec![scan(&probe, verified, k, 0..u32::MAX)]
    } else {
        std::thread::scope(|scope| {
            let handles: Vec<_> = ranges
                .iter()
                .map(|range| {
                    let (probe, range) = (&probe, range.clone());
                    scope.spawn(move || scan(probe, verified, k, range))
                })
                .collect();
            handles
                .into_iter()
                .map(|handle| handle.join().expect("scan thread"))
                .collect()
        })
    };
    // The k best lower bounds, and the best exact scores, over all slices and
    // over the documents that were verified.
    let mut lower = Lowest::new(k);
    let mut best: BinaryHeap<Reverse<Hit>> = BinaryHeap::new();
    for (&doc, &value) in verified {
        if value > 0.0 {
            lower.offer(value);
            offer_hit(&mut best, k, doc, value);
        }
    }
    let mut seen = verified.len();
    for part in &mut parts {
        seen += part.seen;
        for Reverse(Lower(value)) in part.lower.heap.drain() {
            lower.offer(value);
        }
        for Reverse(hit) in part.best.drain() {
            offer_hit(&mut best, k, hit.doc, hit.score);
        }
    }
    let theta = lower.current();
    let mut cands: Vec<Cand> = Vec::new();
    let mut sample: Vec<Cand> = Vec::new();
    let mut pending = 0;
    let mut offer = |cand: Cand| {
        pending += 1;
        if sample.len() < SAMPLE_CANDIDATES && sampled(cand.doc) {
            sample.push(cand.clone());
        }
        cands.push(cand);
        if cands.len() >= 4 * MAX_CANDIDATES {
            cands.sort_unstable_by(|a, b| b.ub.total_cmp(&a.ub).then(a.doc.cmp(&b.doc)));
            cands.truncate(MAX_CANDIDATES);
        }
    };
    if parts.iter().any(|part| part.overflow) {
        // Too many documents stayed in reach while the threshold rose: look
        // again with the final threshold.
        let has_verified = !verified.is_empty();
        let common_mask = commons.mask();
        walk(terms, 0..u32::MAX, |doc, len, known| {
            if has_verified && verified.contains_key(&doc) {
                return;
            }
            let state = probe.assess(doc, len, known, true);
            if state.open && reordered_bound(state.upper, n) >= theta {
                offer(Cand {
                    ub: state.upper,
                    lb: state.partial,
                    doc,
                    len,
                    known: common_mask
                        | known
                            .iter()
                            .filter(|&&(o, _)| o < 128)
                            .fold(0u128, |mask, &(o, _)| mask | 1 << o),
                });
            }
        });
    } else {
        // Slices are in document order, so the sample is the same whatever
        // the number of threads.
        for part in parts {
            for cand in part.kept {
                if reordered_bound(cand.ub, n) >= theta {
                    offer(cand);
                }
            }
        }
    }
    cands.sort_unstable_by(|a, b| b.ub.total_cmp(&a.ub).then(a.doc.cmp(&b.doc)));
    cands.truncate(MAX_CANDIDATES);
    // With few candidates the sample is all of them.
    if pending <= MAX_CANDIDATES {
        sample = cands.clone();
    }
    Eval {
        hits: best
            .into_sorted_vec()
            .into_iter()
            .map(|hit| hit.0)
            .collect(),
        seen,
        theta,
        unseen: unseen_bound(terms),
        cands,
        pending,
        sample,
    }
}

enum Next {
    Done,
    Read(Vec<(usize, Move)>),
    Verify(Vec<(u32, u16)>),
}

/// Cost of a read in units of one request: its transfer, at the rate a
/// request is worth.
fn read_cost(term: &IndexedTerm, mv: Move) -> f64 {
    1.0 + move_bytes(term, mv) as f64 / (knob("GET_KB", 1024) * 1024) as f64
}

/// The read of a term that takes the most off its bound for its cost.
fn best_move(term: &IndexedTerm) -> Option<(Move, f64)> {
    options(term)
        .into_iter()
        .map(|mv| {
            let gain = (term.max_score - bound_after(term, mv)).max(0.0);
            (mv, gain / read_cost(term, mv))
        })
        .max_by(|a, b| a.1.total_cmp(&b.1))
}

/// Terms to read deeper, the most bound per cost first, until the unnamed
/// documents are predicted to fall under the threshold.
fn advance(terms: &[IndexedTerm], unseen: f64, theta: f64, limit: usize) -> Vec<(usize, Move)> {
    let mut order: Vec<(usize, Move, f64)> = (0..terms.len())
        .filter_map(|i| best_move(&terms[i]).map(|(mv, ratio)| (i, mv, ratio)))
        .collect();
    order.sort_unstable_by(|a, b| b.2.total_cmp(&a.2).then(a.0.cmp(&b.0)));
    let mut moves = Vec::new();
    let mut predicted = unseen;
    for (i, mv, _) in order {
        predicted = (predicted - terms[i].max_score + bound_after(&terms[i], mv)).max(0.0);
        moves.push((i, mv));
        if moves.len() >= limit || (theta > 0.0 && predicted * (1.0 + 1e-9) < theta) {
            break;
        }
    }
    moves
}

/// Lists longer than this are deepened one tier level at a time; a shorter one
/// is read in one more request, because a level that does not settle a query
/// costs a wave of its own, and each wave evaluates every posting read again.
const LEVEL_STEPS_ABOVE: u64 = 8 * 1024 * 1024;

/// Every read that is open to a term: its next tier level, or the whole list.
fn options(term: &IndexedTerm) -> Vec<Move> {
    if !term.remote() {
        return Vec::new();
    }
    let levels = &term.meta.tier;
    let mut out = Vec::new();
    let span = whole_span(term);
    if term.meta.skip_bytes != 0
        && term.level < levels.len()
        && (term.level == 0 || span.end - span.start > LEVEL_STEPS_ABOVE)
    {
        out.push(Move::Level(term.level + 1));
    }
    out.push(Move::Whole);
    out
}

/// Bytes a read transfers.
fn move_bytes(term: &IndexedTerm, mv: Move) -> u64 {
    match mv {
        Move::Whole => {
            let span = whole_span(term);
            span.end - span.start
        }
        Move::Level(to) => {
            let span = term.level_span(to);
            span.end - span.start
        }
    }
}

/// Reads that settle the pending candidates more cheaply than verifying them.
///
/// Every candidate has a margin, the amount by which its upper bound exceeds
/// the threshold. A read of a term the candidate does not contain removes the
/// slack that the term's bound holds for it. Greedily take the read that
/// settles the most of the sampled candidates per request, counting a
/// candidate that is only part of the way as that part, until few remain.
/// The reads are returned when they cost less than the verifications they
/// replace.
fn plan_reads(terms: &[IndexedTerm], eval: &Eval) -> Vec<(usize, Move)> {
    if terms.len() > 128 || eval.sample.is_empty() {
        return Vec::new();
    }
    let scale = eval.pending as f64 / eval.sample.len() as f64;
    let mut margin: Vec<f64> = eval.sample.iter().map(|c| c.ub - eval.theta).collect();
    let mut alive: Vec<bool> = vec![true; margin.len()];
    let mut chosen: Vec<(usize, Move)> = Vec::new();
    let mut spent = 0.0;
    let budget = eval.pending as f64 * knob("READ_SHARE", 100) as f64 / 100.0;
    while chosen.len() < ADVANCE_TERMS {
        let left = alive.iter().filter(|&&a| a).count() as f64 * scale;
        if left <= knob("VERIFY_FREE", VERIFY_FREE) as f64 {
            break;
        }
        let mut best: Option<(f64, usize, Move, f64)> = None;
        for (i, term) in terms.iter().enumerate() {
            if chosen.iter().any(|&(t, _)| t == i) {
                continue;
            }
            for mv in options(term) {
                let after = bound_after(term, mv);
                let cost = read_cost(term, mv);
                let mut progress = 0.0;
                for (at, cand) in eval.sample.iter().enumerate() {
                    if !alive[at] || cand.known >> i & 1 == 1 {
                        continue;
                    }
                    let before = term.length_bound(cand.len);
                    let removal = (before - before.min(after)).max(0.0);
                    progress += if margin[at] <= 0.0 {
                        1.0
                    } else {
                        (removal / margin[at]).min(1.0)
                    };
                }
                let ratio = progress * scale / cost;
                if progress > 0.0 && best.is_none_or(|(r, ..)| ratio > r) {
                    best = Some((ratio, i, mv, cost));
                }
            }
        }
        let Some((_, i, mv, cost)) = best else { break };
        spent += cost;
        let term = &terms[i];
        let after = bound_after(term, mv);
        for (at, cand) in eval.sample.iter().enumerate() {
            if alive[at] && cand.known >> i & 1 == 0 {
                let before = term.length_bound(cand.len);
                margin[at] -= (before - before.min(after)).max(0.0);
                if margin[at] < 0.0 {
                    alive[at] = false;
                }
            }
        }
        chosen.push((i, mv));
    }
    let left = alive.iter().filter(|&&a| a).count() as f64 * scale;
    if cfg!(test) && std::env::var_os("LAYER_TRACE_FORWARD").is_some() {
        eprintln!(
            "plan_reads: chosen {chosen:?} spent {spent:.2} left {left:.1} budget {budget:.1} pending {} sample {}",
            eval.pending,
            eval.sample.len()
        );
    }
    if !chosen.is_empty() && spent + left * 0.5 < budget {
        chosen
    } else {
        Vec::new()
    }
}

fn decide(terms: &[IndexedTerm], eval: &Eval, k: usize, verified: usize) -> Next {
    let complete = eval.unseen == 0.0 || eval.unseen < eval.theta;
    // The threshold of the first words is low: the documents with the most
    // terms in the lists read so far are not yet known to have them all. The
    // exact scores of the best few raise it, which often makes it enough to
    // name every document that can compete without reading more.
    if !complete && verified == 0 && knob("BOOT", 0) == 1 && !eval.cands.is_empty() {
        // The documents with the most evidence so far, not the most slack.
        let mut best: Vec<&Cand> = eval.cands.iter().collect();
        best.sort_unstable_by(|a, b| b.lb.total_cmp(&a.lb).then(a.doc.cmp(&b.doc)));
        let batch = knob("BOOT_DOCS", k.max(8)).min(best.len());
        return Next::Verify(best[..batch].iter().map(|c| (c.doc, c.len)).collect());
    }
    if !complete {
        let moves = advance(terms, eval.unseen, eval.theta, ADVANCE_TERMS);
        if !moves.is_empty() {
            return Next::Read(moves);
        }
    }
    if eval.cands.is_empty() {
        return Next::Done;
    }
    if eval.pending > knob("VERIFY_FREE", VERIFY_FREE) {
        let moves = plan_reads(terms, eval);
        if !moves.is_empty() {
            return Next::Read(moves);
        }
    }
    // The best candidates first: their exact scores raise the threshold, and
    // often leave few of the rest within its reach.
    let batch = eval
        .cands
        .len()
        .min(knob("VERIFY_BATCH", k.clamp(8, MAX_VERIFY_BATCH)));
    Next::Verify(eval.cands[..batch].iter().map(|c| (c.doc, c.len)).collect())
}

/// The first read of a term: the whole list when it is small, else the best
/// level of its tier.
fn first_move(term: &IndexedTerm) -> Move {
    let levels = &term.meta.tier;
    if term.meta.skip_bytes == 0 || levels.is_empty() {
        return Move::Whole;
    }
    let level = term.level_span(1);
    if whole_span(term).end - whole_span(term).start <= 2 * (level.end - level.start) {
        Move::Whole
    } else {
        Move::Level(1)
    }
}

fn first_moves(terms: &[IndexedTerm]) -> Vec<(usize, Move)> {
    let whole: u64 = terms.iter().map(whole_bytes).sum();
    if terms.len() <= WHOLE_QUERY_TERMS && whole <= WHOLE_QUERY_BYTES {
        return (0..terms.len()).map(|i| (i, Move::Whole)).collect();
    }
    // The terms with the most score to name per request.
    let mut order: Vec<(usize, Move, f64)> = (0..terms.len())
        .map(|i| {
            let mv = first_move(&terms[i]);
            (i, mv, terms[i].max_score / read_cost(&terms[i], mv))
        })
        .collect();
    order.sort_unstable_by(|a, b| b.2.total_cmp(&a.2).then(a.0.cmp(&b.0)));
    let total: f64 = order.iter().map(|&(i, _, _)| terms[i].max_score).sum();
    let ratio = knob("FIRST_RATIO", 50) as f64 / 100.0;
    let least = knob("FIRST_MIN", 2);
    let mut taken = 0.0;
    let mut count = 0;
    for &(i, _, _) in &order {
        taken += terms[i].max_score;
        count += 1;
        if count >= least && total - taken < ratio * taken {
            break;
        }
    }
    order
        .into_iter()
        .take(count.min(knob("FIRST_MAX", FIRST_WAVE_TERMS)).max(1))
        .map(|(i, mv, _)| (i, mv))
        .collect()
}

pub(in crate::cold_bm25) async fn search_forward(
    store: &ArchiveStore,
    lookups: Vec<(String, Term)>,
    rows: u32,
    avg: f64,
    k: usize,
    cache: bool,
    forward: &Full<'_>,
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
    let index = forward.index;
    let mut ids: Vec<u32> = lookups.iter().map(|(_, term)| term.fwd).collect();
    ids.sort_unstable();
    // Terms must have distinct ids, inside the index: else a record cannot
    // tell them apart.
    if ids.last().is_some_and(|&id| id >= index.terms()) || ids.windows(2).any(|p| p[0] == p[1]) {
        return Err(corrupt());
    }
    let mut terms: Vec<IndexedTerm> = lookups
        .into_iter()
        .map(|(key, meta)| IndexedTerm::unread(key, meta, rows, avg))
        .collect();
    let mut verified: HashMap<u32, f64> = HashMap::new();
    let commons = Arc::new(Commons::new(forward.common.clone(), &terms));
    let (mut ranges, mut bytes, mut waves) = (0usize, 0u64, 0usize);
    let mut next = Next::Read(first_moves(&terms));
    loop {
        match next {
            Next::Done => unreachable!("handled below"),
            Next::Read(moves) => {
                let mut requests = Vec::new();
                let mut layout = Vec::new();
                for &(order, mv) in &moves {
                    let pieces = spans(&terms[order], mv);
                    layout.push(pieces.len());
                    for span in pieces {
                        requests.push(Request {
                            key: terms[order].key.clone(),
                            span,
                        });
                    }
                }
                // Terms are read as separate requests: they are far apart, and
                // joining the near ones would only spend bytes on gaps.
                let (bodies, fetched, fetched_bytes) =
                    fetch(store, requests, MAX_GETS / 2, cache).await?;
                ranges += fetched;
                bytes += fetched_bytes;
                waves += 1;
                terms = blocking(move || {
                    let mut bodies = bodies.into_iter();
                    for (&(order, mv), &count) in moves.iter().zip(&layout) {
                        let pieces: Vec<Bytes> = bodies.by_ref().take(count).collect();
                        let body: Bytes = if pieces.len() == 1 {
                            pieces[0].clone()
                        } else {
                            let mut joined = Vec::new();
                            for piece in &pieces {
                                joined.extend_from_slice(piece);
                            }
                            Bytes::from(joined)
                        };
                        match mv {
                            Move::Level(to) => terms[order].load_levels(&body, to, rows, 0)?,
                            Move::Whole => load_whole(&mut terms[order], &body, rows)?,
                        }
                    }
                    Ok(terms)
                })
                .await?;
            }
            Next::Verify(docs) => {
                let mut blocks: Vec<u32> =
                    docs.iter().map(|&(doc, _)| index.block_of(doc)).collect();
                blocks.sort_unstable();
                blocks.dedup();
                let mut requests = Vec::with_capacity(blocks.len());
                for &block in &blocks {
                    let (object, span) = index.locate(block)?;
                    requests.push(Request {
                        key: object_key(forward.root, forward.field, object),
                        span,
                    });
                }
                // Blocks of the forward index that are close together share a
                // request, within the caps on gap and span of any request.
                let (bodies, fetched, fetched_bytes) = fetch(store, requests, 0, cache).await?;
                ranges += fetched;
                bytes += fetched_bytes;
                waves += 1;
                let terms_total = index.terms();
                let wanted: Vec<(u32, u16)> = {
                    let mut sorted = docs;
                    sorted.sort_unstable();
                    sorted
                };
                let blocks_of: Vec<(u32, usize)> =
                    blocks.iter().map(|&block| index.docs_of(block)).collect();
                let shared = commons.clone();
                let (back, fresh) = blocking(move || {
                    let fresh =
                        verify_blocks(&terms, &shared, &bodies, &blocks_of, &wanted, terms_total)?;
                    Ok((terms, fresh))
                })
                .await?;
                terms = back;
                verified.extend(fresh);
            }
        }
        let shared = commons.clone();
        let evaluating = std::time::Instant::now();
        let (back, taken, eval, decision) = blocking(move || {
            let eval = evaluate(&terms, &shared, &verified, k);
            let decision = decide(&terms, &eval, k, verified.len());
            Ok((terms, verified, eval, decision))
        })
        .await?;
        let evaluated = evaluating.elapsed();
        terms = back;
        verified = taken;
        if cfg!(test) && std::env::var_os("LAYER_TRACE_FORWARD").is_some() {
            eprintln!(
                "wave {waves}: eval {evaluated:?} ranges {ranges} bytes {bytes} seen {} theta {:.4} unseen {:.4} pending {} cands {} verified {} decision {}",
                eval.seen,
                eval.theta,
                eval.unseen,
                eval.pending,
                eval.cands.len(),
                verified.len(),
                match &decision {
                    Next::Done => "done".to_string(),
                    Next::Read(m) => format!("read {m:?}"),
                    Next::Verify(d) => format!("verify {}", d.len()),
                }
            );
        }
        match decision {
            Next::Done => {
                return Ok(Searched {
                    hits: eval.hits,
                    scored: eval.seen,
                    ranges,
                    bytes,
                    waves,
                });
            }
            other => next = other,
        }
    }
}

/// Exact scores of `wanted` documents, from the forward blocks that hold them.
fn verify_blocks(
    terms: &[IndexedTerm],
    commons: &Commons,
    bodies: &[Bytes],
    blocks: &[(u32, usize)],
    wanted: &[(u32, u16)],
    term_ids: u32,
) -> Result<Vec<(u32, f64)>> {
    let mut by_id: Vec<(u32, usize)> = terms
        .iter()
        .enumerate()
        .map(|(order, term)| (term.meta.fwd, order))
        .collect();
    by_id.sort_unstable();
    if by_id.windows(2).any(|pair| pair[0].0 == pair[1].0) {
        return Err(corrupt());
    }
    let avg = terms.first().map_or(0.0, |term| term.avg);
    let mut out = Vec::with_capacity(wanted.len());
    let mut at = 0;
    for (body, &(first, count)) in bodies.iter().zip(blocks) {
        let mut tfs = vec![0u32; terms.len()];
        decode_block(body, first, count, term_ids, |doc, len, entries| {
            if wanted.get(at).is_some_and(|&(d, _)| d < doc) {
                return Err(corrupt());
            }
            let Some(&(want, known_len)) = wanted.get(at).filter(|&&(d, _)| d == doc) else {
                return Ok(());
            };
            at += 1;
            if len != known_len {
                return Err(corrupt());
            }
            tfs.fill(0);
            for &(id, tf) in entries {
                if let Ok(slot) = by_id.binary_search_by_key(&id, |entry| entry.0) {
                    tfs[by_id[slot].1] = tf;
                }
            }
            let mut total = 0.0;
            for (order, term) in terms.iter().enumerate() {
                let tf = tfs[order];
                // What a read posting says about this document must agree.
                let known = term
                    .postings
                    .binary_search_by_key(&want, |posting| posting.0)
                    .ok()
                    .map(|found| term.postings[found].1);
                match known {
                    Some(seen) if seen != tf => return Err(corrupt()),
                    None if !term.remote() && tf != 0 => return Err(corrupt()),
                    _ => {}
                }
                // The table of common terms and the forward index must agree.
                if commons.tf(order, want).is_some_and(|common| common != tf) {
                    return Err(corrupt());
                }
                if tf > 0 {
                    total += score(tf, len, avg, term.idf);
                }
            }
            out.push((want, total));
            Ok(())
        })?;
    }
    if at != wanted.len() {
        return Err(corrupt());
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::forward::encode_record;

    fn term(word: &str, fwd: u32, postings: &[Posting]) -> IndexedTerm {
        let avg = 30.0;
        let (_, mut meta) =
            crate::bm25_sidecar::test_term_object(word, postings.iter().copied(), avg);
        meta.fwd = fwd;
        let mut term = IndexedTerm::unread(format!("k/{word}"), meta, 1_000, avg);
        // Postings stand for what was read.
        term.postings = postings.to_vec();
        term
    }

    /// One block with three documents: 4, 5 and 6.
    fn block(records: &[(u16, &[(u32, u32)])]) -> Bytes {
        let mut bytes = Vec::new();
        for (len, entries) in records {
            encode_record(*len, entries, &mut bytes);
        }
        Bytes::from(bytes)
    }

    fn verify(
        terms: &[IndexedTerm],
        bodies: &[Bytes],
        wanted: &[(u32, u16)],
    ) -> Result<Vec<(u32, f64)>> {
        let commons = Commons::new(None, terms);
        verify_blocks(terms, &commons, bodies, &[(4, 3)], wanted, 10)
    }

    #[test]
    fn verification_computes_the_exact_score_in_term_order() {
        let terms = [
            term("a", 2, &[(5, 3, 40)]),
            term("b", 7, &[(4, 1, 20), (5, 2, 40)]),
        ];
        let body = block(&[(20, &[(7, 1)]), (40, &[(2, 3), (7, 2)]), (25, &[(2, 1)])]);
        let got = verify(&terms, std::slice::from_ref(&body), &[(5, 40)]).unwrap();
        let want = score(3, 40, 30.0, terms[0].idf) + score(2, 40, 30.0, terms[1].idf);
        assert_eq!(got, [(5, want)]);
        // Several documents of a block, and a term absent from one of them.
        let two = verify(&terms, &[body], &[(4, 20), (6, 25)]).unwrap();
        assert_eq!(two[0], (4, score(1, 20, 30.0, terms[1].idf)));
        assert_eq!(two[1].0, 6);
    }

    #[test]
    fn verification_rejects_records_that_disagree_with_what_was_read() {
        let terms = [term("a", 2, &[(5, 3, 40)])];
        let good = block(&[(20, &[]), (40, &[(2, 3)]), (25, &[])]);
        assert!(verify(&terms, std::slice::from_ref(&good), &[(5, 40)]).is_ok());
        // A different length than the posting gave.
        assert!(verify(&terms, std::slice::from_ref(&good), &[(5, 41)]).is_err());
        // A different frequency than the posting gave.
        let other = block(&[(20, &[]), (40, &[(2, 4)]), (25, &[])]);
        assert!(verify(&terms, &[other], &[(5, 40)]).is_err());
        // A term whose whole list was read, with a frequency it does not have.
        let extra = block(&[(20, &[]), (40, &[(2, 3)]), (25, &[(2, 1)])]);
        let whole = [{
            let mut t = term("a", 2, &[(5, 3, 40)]);
            t.lazy = false;
            t
        }];
        assert!(verify(&whole, &[extra], &[(6, 25)]).is_err());
        // Zeros, a truncated block, a block with more records than documents.
        assert!(verify(&terms, &[Bytes::from(vec![0u8; 12])], &[(5, 40)]).is_err());
        assert!(verify(&terms, &[good.slice(..good.len() - 1)], &[(5, 40)]).is_err());
        let long = block(&[(20, &[]), (40, &[(2, 3)]), (25, &[]), (9, &[])]);
        assert!(verify(&terms, &[long], &[(5, 40)]).is_err());
        // A term id the index does not have, and two terms with one id.
        let outside = block(&[(20, &[]), (40, &[(2, 3), (10, 1)]), (25, &[])]);
        assert!(verify(&terms, &[outside], &[(5, 40)]).is_err());
        let twins = [term("a", 2, &[(5, 3, 40)]), term("b", 2, &[(5, 1, 40)])];
        assert!(verify(&twins, &[good], &[(5, 40)]).is_err());
    }
}
