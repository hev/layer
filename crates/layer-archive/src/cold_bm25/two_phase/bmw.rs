//! Block-Max MaxScore over V7 skip headers, followed by exact verification.
//! Iterate aligned groups in document order. The kth lower bound can only
//! increase. A group's summed maxima can reject all 128 documents at once.
//! Only refine competitive groups, retaining one upper bound per forward
//! block. Visit those blocks best-first and stop when even the best unseen
//! document cannot displace the kth exact hit.
//!
//! Bounds and final scores add in the very same lexical term order. Positive
//! f64 multiplication and addition are monotone in that order. Reordering
//! the sums would make a one-ulp difference unsafe at the cutoff.

use super::forward::offer_hit;
use super::{blocking, corrupt, fetch_ranges, join_ranges, score, weight, Hit, Request, Searched};
use crate::bm25_sidecar::{blocks, pack_key, Directory, Field, Term};
use crate::cold_bm25::{read, Sidecar};
use crate::forward::{decode_block, object_key, BLOCK_DOCS};
use crate::{store::Result, ArchiveStore};
use bytes::Bytes;
use futures::{stream, StreamExt, TryStreamExt};
use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashMap, HashSet};
use std::sync::Arc;

// Snapshot-wide, shared by all fields and queries. Give priority to
// lengths (two bytes per document benefit *every* term in a field), then
// to the biggest headers. Small terms take a single cold range each.
pub(in crate::cold_bm25) const RESIDENT_MIN: u64 = 512 * 1024;
const RESIDENT_BUDGET: u64 = 640 << 20;
// A high-frequency term can leave many nearly tied blocks. Refresh the
// exact cutoff after a small batch before sending more speculative reads.
const VERIFY_BATCH: usize = 16;

/// A field can be empty even in a nonempty snapshot, for example after
/// adding an optional full-text attribute. It then has no header packs.
pub(in crate::cold_bm25) fn valid_layout(field: &Field) -> bool {
    let (Some(forward), Some(dict)) = (&field.forward, &field.dict) else {
        return false;
    };
    field.common.is_none()
        && forward.block_docs as usize == BLOCK_DOCS
        && forward.terms == dict.count
        && dict.tier_count == 0
        && (field.average == 0.0) == (dict.count == 0)
        && field.packs.is_empty() == (dict.count == 0)
        && field.packs.iter().all(|pack| pack.index == pack.bytes)
}

#[derive(Default)]
pub(in crate::cold_bm25) struct Resident {
    lengths: Vec<Arc<blocks::Lengths>>,
    headers: HashMap<(usize, u32), Bytes>,
}

pub(in crate::cold_bm25) async fn preload(
    store: &ArchiveStore,
    key: &str,
    directory: &Directory,
    mut candidates: Vec<(usize, usize, Term)>,
) -> Result<Resident> {
    let mut remaining = RESIDENT_BUDGET;
    let rows = directory.rows;
    let mut lengths = Vec::new();
    let size = blocks::Lengths::size(rows);
    for (field, meta) in directory.fields.iter().enumerate() {
        if size > remaining {
            break;
        }
        let average = meta.average;
        let bytes = read(store, &blocks::lengths_key(key, field), 0, size, false).await?;
        let table = blocking(move || blocks::Lengths::parse(bytes, rows, average)).await?;
        lengths.push(Arc::new(table));
        remaining -= size;
    }
    candidates.sort_unstable_by_key(|(field, _, t)| (Reverse(t.end - t.start), *field, t.fwd));
    candidates.retain(|(_, _, t)| {
        let size = t.end - t.start;
        if size > remaining {
            return false;
        }
        remaining -= size;
        true
    });
    let headers = stream::iter(candidates)
        .map(|(field, pack, term)| async move {
            let path = pack_key(key, field, pack);
            let bytes = read(store, &path, term.start, term.end, false).await?;
            let id = (field, term.fwd);
            let bytes = blocking(move || blocks::checked(bytes, rows, &term)).await?;
            Ok::<_, crate::ArchiveError>((id, bytes))
        })
        .buffer_unordered(8)
        .try_collect::<HashMap<_, _>>()
        .await?;
    Ok(Resident { lengths, headers })
}

#[derive(Clone, Copy, Default)]
struct Bounds {
    lo: f64,
    hi: f64,
}

struct TermCursor<'a> {
    cursor: blocks::Cursor<'a>,
    group: Option<blocks::Header<'a>>,
    scores: Box<[Bounds; 256]>,
    idf: f64,
}

impl<'a> TermCursor<'a> {
    fn open(bytes: &'a [u8], idf: f64, max: f64) -> Result<Self> {
        let mut cursor = blocks::Cursor::new(bytes);
        let group = cursor.advance()?;
        let mut scores = Box::new([Bounds::default(); 256]);
        for code in 1..=u8::MAX {
            scores[usize::from(code)] = Bounds {
                lo: idf * blocks::ceiling(code - 1),
                hi: idf * blocks::ceiling(code).min(max),
            };
        }
        Ok(Self {
            cursor,
            group,
            scores,
            idf,
        })
    }
}

fn threshold(best: &BinaryHeap<Reverse<Hit>>, k: usize) -> Hit {
    if best.len() == k {
        best.peek().expect("positive k").0
    } else {
        Hit {
            doc: u32::MAX,
            score: 0.0,
        }
    }
}

#[derive(Default)]
struct Plan {
    best: BinaryHeap<Reverse<Hit>>,
    blocks: Vec<Hit>,
    scored: usize,
}

impl Plan {
    /// Settle a block locally only if every potentially winning position
    /// has an unambiguous integer TF for every term. Commit the answers
    /// together or leave the whole block for verification, never both.
    fn settle(
        &mut self,
        terms: &[TermCursor<'_>],
        lengths: &blocks::Lengths,
        base: u32,
        slots: &[Bounds; BLOCK_DOCS],
        cutoff: Hit,
        k: usize,
    ) -> bool {
        let mut hits = [cutoff; BLOCK_DOCS];
        let mut count = 0;
        for (j, b) in slots.iter().enumerate() {
            let doc = base + j as u32;
            if b.hi == 0.0 || (Hit { doc, score: b.hi }) < cutoff {
                continue;
            }
            let mut exact = 0.0;
            for term in terms {
                if let Some(code) = term.group.as_ref().and_then(|g| g.at(doc)) {
                    let Some(impact) = lengths.resolve(doc, code) else {
                        return false;
                    };
                    exact += term.idf * impact;
                }
            }
            debug_assert!(b.lo <= exact && exact <= b.hi);
            hits[count] = Hit { doc, score: exact };
            count += 1;
        }
        self.scored += count;
        for hit in &hits[..count] {
            offer_hit(&mut self.best, k, hit.doc, hit.score);
        }
        true
    }
}

/// One upper bound per unresolved forward block, at its best possible
/// position. Neither a rounded bound nor a partial score enters `best`.
fn competitive(
    mut terms: Vec<TermCursor<'_>>,
    k: usize,
    lengths: Option<&blocks::Lengths>,
) -> Result<Plan> {
    let mut lower = BinaryHeap::new();
    let mut plan = Plan::default();
    while let Some(first) = terms
        .iter()
        .filter_map(|t| t.group.as_ref().map(|g| g.first))
        .min()
    {
        let mut upper = Hit {
            doc: first,
            score: 0.0,
        };
        for t in &terms {
            if let Some(g) = t.group.as_ref().filter(|g| g.first == first) {
                upper.score += t.scores[usize::from(g.max)].hi;
            }
        }
        if upper >= threshold(&lower, k).max(threshold(&plan.best, k)) {
            let mut slots = [Bounds::default(); blocks::DOCS];
            for t in &terms {
                if let Some(g) = t.group.as_ref().filter(|g| g.first == first) {
                    g.visit(|i, code| {
                        let b = t.scores[usize::from(code)];
                        slots[i].lo += b.lo;
                        slots[i].hi += b.hi;
                    })?;
                }
            }
            for (i, chunk) in slots.as_chunks::<BLOCK_DOCS>().0.iter().enumerate() {
                let base = first + (i * BLOCK_DOCS) as u32;
                let mut peak = Hit {
                    doc: base,
                    score: 0.0,
                };
                for (j, b) in chunk.iter().enumerate() {
                    if b.hi > 0.0 {
                        let doc = base + j as u32;
                        offer_hit(&mut lower, k, doc, b.lo);
                        peak = peak.max(Hit { doc, score: b.hi });
                    }
                }
                let cutoff = threshold(&lower, k).max(threshold(&plan.best, k));
                if peak.score > 0.0
                    && peak >= cutoff
                    && !lengths.is_some_and(|l| plan.settle(&terms, l, base, chunk, cutoff, k))
                {
                    plan.blocks.push(peak);
                }
            }
        }
        for t in &mut terms {
            if t.group.as_ref().is_some_and(|g| g.first == first) {
                t.group = t.cursor.advance()?;
            }
        }
    }
    let cutoff = threshold(&lower, k).max(threshold(&plan.best, k));
    plan.blocks.retain(|peak| *peak >= cutoff);
    plan.blocks.sort_unstable_by(|a, b| b.cmp(a));
    Ok(plan)
}

pub(in crate::cold_bm25) async fn search(
    store: &ArchiveStore,
    sidecar: &Sidecar,
    field: usize,
    lookups: Vec<(String, Term)>,
    k: usize,
    cache: bool,
) -> Result<Searched> {
    let mut result = Searched {
        hits: Vec::new(),
        scored: 0,
        ranges: 0,
        bytes: 0,
        waves: 0,
    };
    if lookups.is_empty() || k == 0 {
        return Ok(result);
    }
    let index = sidecar.forward[field].as_ref().ok_or_else(corrupt)?;
    let rows = sidecar.directory.rows;
    let avg = sidecar.directory.fields[field].average;
    let mut seen = HashSet::new();
    let mut requests = Vec::new();
    let mut inputs = Vec::new();
    let mut weights = Vec::new();
    for (key, term) in lookups {
        if !seen.insert(term.fwd) {
            return Err(corrupt());
        }
        let cached = sidecar.resident.headers.get(&(field, term.fwd)).cloned();
        if cached.is_none() {
            requests.push(Request {
                key,
                span: term.start..term.end,
            });
        }
        weights.push((term.fwd, weight(rows, term.df)));
        inputs.push((term, cached));
    }

    // Wave one. All reads are confined to the requested headers.
    result.waves = usize::from(!requests.is_empty());
    let reads = join_ranges(&requests, 0);
    let (bodies, ranges, bytes) = fetch_ranges(store, requests, reads, cache).await?;
    result.ranges += ranges;
    result.bytes += bytes;
    let lengths = sidecar.resident.lengths.get(field).cloned();
    let (plan, weights) = blocking(move || {
        let mut bodies = bodies.into_iter();
        let mut data = Vec::with_capacity(inputs.len());
        for (term, cached) in inputs {
            let bytes = match cached {
                Some(bytes) => bytes,
                None => blocks::checked(bodies.next().ok_or_else(corrupt)?, rows, &term)?,
            };
            data.push((bytes, term.max_impact.ok_or_else(corrupt)?));
        }
        let cursors = data
            .iter()
            .zip(&weights)
            .map(|((bytes, max), &(_, idf))| TermCursor::open(bytes, idf, *max))
            .collect::<Result<_>>()?;
        Ok((competitive(cursors, k, lengths.as_deref())?, weights))
    })
    .await?;

    // Wave two. First establish an exact threshold, then schedule any
    // remaining work in bounded windows. Do not bridge gaps: each physical
    // read must be a competitive forward block. Never cap the result set
    // just because many near-ties need more verification.
    result.scored = plan.scored;
    let mut best = plan.best;
    let mut pending = plan.blocks.as_slice();
    while !pending.is_empty() {
        let cutoff = threshold(&best, k);
        let width = if best.len() < k {
            k.min(VERIFY_BATCH)
        } else {
            VERIFY_BATCH
        };
        let batch = &pending[..pending.len().min(width)];
        let count = batch.partition_point(|peak| *peak > cutoff);
        if count == 0 {
            break;
        }
        let (batch, rest) = pending.split_at(count);
        pending = rest;
        let mut requests = Vec::with_capacity(count);
        for peak in batch {
            let (object, span) = index.locate(index.block_of(peak.doc))?;
            requests.push(Request {
                key: object_key(&sidecar.key, field, object),
                span,
            });
        }
        let reads = join_ranges(&requests, 0);
        let (bodies, ranges, bytes) = fetch_ranges(store, requests, reads, cache).await?;
        result.ranges += ranges;
        result.bytes += bytes;
        result.waves += 1;
        for (peak, body) in batch.iter().zip(bodies) {
            let (first, count) = index.docs_of(index.block_of(peak.doc));
            result.scored += count;
            decode_block(&body, first, count, index.terms(), |doc, len, record| {
                let mut exact = 0.0;
                for &(id, idf) in &weights {
                    if let Ok(i) = record.binary_search_by_key(&id, |&(term, _)| term) {
                        exact += score(record[i].1, len, avg, idf);
                    }
                }
                if (Hit { doc, score: exact }) > *peak {
                    return Err(corrupt());
                }
                if exact > 0.0 {
                    offer_hit(&mut best, k, doc, exact);
                }
                Ok(())
            })?;
        }
    }
    result.hits = best.into_sorted_vec().into_iter().map(|h| h.0).collect();
    Ok(result)
}
