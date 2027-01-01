//! Read a compacted full-text index and apply the bounded WAL tail.
//!
//! With `LAYER_ARCHIVE_COLD_BM25` enabled (the default), a compacted
//! full-text field can answer a single BM25 rank with ID-only projection.
//! With `LAYER_ARCHIVE_COLD_HYDRATE=false`, eligible queries leave Luxir
//! empty and unsupported BM25 requests on a cold namespace return an error.
//! WAL changes use the compacted snapshot's BM25 corpus statistics.
use std::cmp::{Ordering, Reverse};
use std::collections::{BTreeMap, BinaryHeap, HashMap};
use std::sync::Arc;

mod two_phase;

use bytes::Bytes;
use futures::{stream, StreamExt, TryStreamExt};
use serde_json::{json, Value};

use crate::bm25_sidecar::{
    corrupt, dict_key, frequencies, fts, id_key, impact, numeric_key, pack_key, read_impact,
    read_varint, take, u16_at, u32_at, u64_at, Dict, Directory, Term, TierLevel, BLOCK_DOCS,
    DENSE_TERMS, ENTRY, ENTRY_V3, ENTRY_V4, ENTRY_V5, ENTRY_V6, ID_BLOCK, LARGE_BLOCK_DOCS,
    MAX_TERM_BYTES, TIER_LEVELS, TIER_RECORD,
};
use crate::cold_query::build_overlay;
use crate::forward::{common_key, index_key, CommonTable, ForwardIndex};
use crate::manifest::Manifest;
use crate::range_cache::RangeCache;
use crate::schema::IdType;
use crate::{store::Result, ArchiveStore};

const CONCURRENCY: usize = 16;
const MAX_TOP_K: usize = 10_000;
const MAX_DICT_BYTES: u64 = 1 << 30;
const MAX_COMMON_BYTES: u64 = 4 << 30;

pub struct Query<'a> {
    field: &'a str,
    text: &'a str,
    top_k: usize,
    cache: bool,
}

impl<'a> Query<'a> {
    pub fn parse(body: &'a Value) -> Option<Self> {
        let object = body.as_object()?;
        if object.keys().any(|key| {
            !matches!(
                key.as_str(),
                "rank_by"
                    | "top_k"
                    | "limit"
                    | "include_attributes"
                    | "consistency"
                    | "disable_cache"
            )
        }) {
            return None;
        }
        match object.get("include_attributes") {
            None | Some(Value::Null | Value::Bool(false)) => {}
            Some(Value::Array(attrs)) if attrs.iter().all(|v| v.as_str() == Some("id")) => {}
            _ => return None,
        }
        let [field, op, query] = object.get("rank_by")?.as_array()?.as_slice() else {
            return None;
        };
        if op.as_str()? != "BM25" {
            return None;
        }
        let top_k = match (object.get("top_k"), object.get("limit")) {
            (Some(k), None) | (None, Some(k)) => usize::try_from(k.as_u64()?).ok()?,
            (None, None) => 10,
            _ => return None,
        };
        (1..=MAX_TOP_K).contains(&top_k).then_some(Self {
            field: field.as_str()?,
            text: query.as_str()?,
            top_k,
            cache: !matches!(object.get("disable_cache"), Some(Value::Bool(true))),
        })
    }
}

pub struct Sidecar {
    key: String,
    directory: Directory,
    /// v6: the resident block offsets of each field's forward index.
    forward: Vec<Option<ForwardIndex>>,
    /// v6: the resident frequencies of the densest terms of each field.
    common: Vec<Option<Arc<CommonTable>>>,
    /// V7: shared, optional document lengths and the largest term headers.
    resident: two_phase::bmw::Resident,
    /// v2 and later: the immutable term dictionary, resident for the snapshot.
    dict: Option<Bytes>,
    /// v2 and later: numeric IDs are 8 little-endian bytes per document.
    numbers: Option<Bytes>,
}

/// Binary-searchable view of one field's flat dictionary section.
struct DictView<'a> {
    width: usize,
    entries: &'a [u8],
    words: &'a [u8],
    /// V5 side table of impact tiers, sorted by entry index.
    tiers: &'a [u8],
}

impl<'a> DictView<'a> {
    fn new(blob: &'a [u8], dict: &Dict, version: u32) -> Result<Self> {
        let width = match version {
            6 | 7 => ENTRY_V6,
            5 => ENTRY_V5,
            4 => ENTRY_V4,
            3 => ENTRY_V3,
            _ => ENTRY,
        };
        let count = usize::try_from(dict.count).map_err(|_| corrupt())?;
        let entries_start = usize::try_from(dict.entries).map_err(|_| corrupt())?;
        let words_start = usize::try_from(dict.words).map_err(|_| corrupt())?;
        let words_len = usize::try_from(dict.words_len).map_err(|_| corrupt())?;
        let entries_end = count
            .checked_mul(width)
            .and_then(|len| len.checked_add(entries_start))
            .ok_or_else(corrupt)?;
        let words_end = words_start.checked_add(words_len).ok_or_else(corrupt)?;
        if entries_end != words_start {
            return Err(corrupt());
        }
        let tiers = if version >= 5 {
            let start = usize::try_from(dict.tiers).map_err(|_| corrupt())?;
            let len = usize::try_from(dict.tier_count)
                .ok()
                .and_then(|count| count.checked_mul(TIER_RECORD))
                .ok_or_else(corrupt)?;
            if start != words_end {
                return Err(corrupt());
            }
            blob.get(start..start.checked_add(len).ok_or_else(corrupt)?)
                .ok_or_else(corrupt)?
        } else if dict.tier_count == 0 {
            &[][..]
        } else {
            return Err(corrupt());
        };
        let mut previous: Option<u32> = None;
        for record in tiers.as_chunks::<TIER_RECORD>().0 {
            let index = u32::from_le_bytes([record[0], record[1], record[2], record[3]]);
            if index >= dict.count || previous.is_some_and(|previous| previous >= index) {
                return Err(corrupt());
            }
            previous = Some(index);
        }
        if tiers.len() % TIER_RECORD != 0 {
            return Err(corrupt());
        }
        Ok(Self {
            width,
            entries: blob.get(entries_start..entries_end).ok_or_else(corrupt)?,
            words: blob.get(words_start..words_end).ok_or_else(corrupt)?,
            tiers,
        })
    }

    fn len(&self) -> usize {
        self.entries.len() / self.width
    }

    /// Decode entry `index`; bounds-checked, never panics.
    fn get(&self, index: usize) -> Result<(&'a str, usize, Term)> {
        let mut input = self
            .entries
            .get(index * self.width..(index + 1) * self.width)
            .ok_or_else(corrupt)?;
        let offset = u32_at(&mut input)? as usize;
        let len = u32_at(&mut input)? as usize;
        let pack = u32_at(&mut input)? as usize;
        let start = u64_at(&mut input)?;
        let end = u64_at(&mut input)?;
        let df = u32_at(&mut input)?;
        let max_tf = u32_at(&mut input)?;
        let min_len = u16_at(&mut input)?;
        let word = self
            .words
            .get(offset..offset.checked_add(len).ok_or_else(corrupt)?)
            .and_then(|bytes| std::str::from_utf8(bytes).ok())
            .ok_or_else(corrupt)?;
        let skip_bytes = if self.width >= ENTRY_V3 {
            u32_at(&mut input)?
        } else {
            0
        };
        let max_impact = (self.width >= ENTRY_V4)
            .then(|| read_impact(&mut input))
            .transpose()?;
        let mut ext = 0;
        let mut fwd = 0;
        let mut tier = Vec::new();
        if self.width >= ENTRY_V5 {
            ext = u32_at(&mut input)?;
            tier = self.tier_of(index)?;
        }
        if self.width == ENTRY_V6 {
            fwd = u32_at(&mut input)?;
        }
        Ok((
            word,
            pack,
            Term {
                word: word.to_owned(),
                skip_bytes,
                start,
                end,
                df,
                max_tf,
                min_len,
                max_impact,
                tier,
                ext,
                fwd,
            },
        ))
    }

    /// The tier levels of entry `index`, from the side table: empty for a
    /// term without a tier.
    fn tier_of(&self, index: usize) -> Result<Vec<TierLevel>> {
        let records = self.tiers.as_chunks::<TIER_RECORD>().0;
        let at = records.partition_point(|record| {
            u32::from_le_bytes([record[0], record[1], record[2], record[3]]) as usize <= index
        });
        let Some(record) = at.checked_sub(1).map(|at| &records[at]) else {
            return Ok(Vec::new());
        };
        let mut input = &record[..];
        if u32_at(&mut input)? as usize != index {
            return Ok(Vec::new());
        }
        let mut levels = Vec::new();
        for count in TIER_LEVELS {
            let end = u32_at(&mut input)?;
            let tail = f64::from_bits(u64_at(&mut input)?);
            if end == 0 {
                continue;
            }
            if levels.len()
                != TIER_LEVELS
                    .iter()
                    .position(|&n| n == count)
                    .unwrap_or(usize::MAX)
            {
                return Err(corrupt());
            }
            levels.push(TierLevel {
                count: count as u32,
                end,
                tail,
            });
        }
        Ok(levels)
    }

    fn find(&self, word: &str) -> Result<Option<(usize, Term)>> {
        let (mut low, mut high) = (0, self.len());
        while low < high {
            let mid = low + (high - low) / 2;
            let (candidate, pack, term) = self.get(mid)?;
            match candidate.cmp(word) {
                Ordering::Equal => return Ok(Some((pack, term))),
                Ordering::Less => low = mid + 1,
                Ordering::Greater => high = mid,
            }
        }
        Ok(None)
    }
}

fn check_term(term: &Term, rows: u32, limit: u64) -> Result<()> {
    if term.df == 0
        || term.df > rows
        || term.end > limit
        || term.start >= term.end
        || term.end - term.start > 129 * 1024 * 1024
        || (term.skip_bytes == 0 && !term.tier.is_empty())
        || (term.ext != 0
            && if term.tier.is_empty() {
                u64::from(term.ext) >= term.end - term.start
            } else {
                term.ext >= term.tier_bytes()
            })
        || term.tier.len() > TIER_LEVELS.len()
        || term.tier.iter().enumerate().any(|(slot, level)| {
            let previous = slot.checked_sub(1).map(|slot| term.tier[slot]);
            level.count as usize != TIER_LEVELS[slot]
                || level.count >= term.df
                || level.end as usize
                    > level.count as usize * (16 + 4 + 5 * DENSE_TERMS) + 64 * (slot + 1)
                || previous.is_some_and(|previous| previous.end >= level.end)
                || !(level.tail > 0.0 && level.tail <= term.max_impact.unwrap_or(0.0))
                || previous.is_some_and(|previous| level.tail > previous.tail)
        })
        || (term.skip_bytes != 0
            && (term.head_bytes() > term.start
                || !(term.skip_bytes as usize).is_multiple_of(term.skip_width())
                || term.skip_bytes as usize / term.skip_width()
                    != (term.df as usize).div_ceil(LARGE_BLOCK_DOCS)
                || term.end - term.start > MAX_TERM_BYTES as u64))
        || term.max_tf == 0
        || term.min_len == 0
    {
        return Err(corrupt());
    }
    Ok(())
}

pub fn sidecar_key(manifest: &Manifest) -> Option<&str> {
    let table = manifest.table.as_ref()?;
    let item = table.extra.get("bm25")?;
    (item.get("snapshotId")?.as_i64()? == table.snapshot_id).then_some(item.get("key")?.as_str()?)
}

async fn read(store: &ArchiveStore, key: &str, start: u64, end: u64, cache: bool) -> Result<Bytes> {
    read_range(store, key, start, end, cache)
        .await
        .map(|(bytes, _)| bytes)
}

async fn read_range(
    store: &ArchiveStore,
    key: &str,
    start: u64,
    end: u64,
    cache: bool,
) -> Result<(Bytes, bool)> {
    if start >= end {
        return Err(corrupt());
    }
    let mut fetched = false;
    let mut fetch = || {
        fetched = true;
        async move {
            store
                .get_range(key, start..end)
                .await?
                .filter(|bytes| bytes.len() as u64 == end - start)
                .map(Bytes::from)
                .ok_or_else(corrupt)
        }
    };
    let bytes = if cache {
        let cache_key = store.uri_of(key);
        RangeCache::global()
            .get(&cache_key, start, end, fetch)
            .await?
    } else {
        fetch().await?
    };
    Ok((bytes, fetched))
}

/// Small containers can skip the V6 common table or V7 header preload.
/// Both formats still verify candidates exactly through the forward index.
fn common_table_enabled() -> bool {
    !matches!(
        std::env::var("LAYER_ARCHIVE_COLD_COMMON").as_deref(),
        Ok("off" | "false" | "0")
    )
}

pub async fn load(store: &ArchiveStore, manifest: &Manifest) -> Result<Option<Sidecar>> {
    load_with(store, manifest, common_table_enabled()).await
}

async fn load_with(
    store: &ArchiveStore,
    manifest: &Manifest,
    with_common: bool,
) -> Result<Option<Sidecar>> {
    let Some(key) = sidecar_key(manifest) else {
        return Ok(None);
    };
    let size = manifest
        .table
        .as_ref()
        .and_then(|table| table.extra.get("bm25"))
        .and_then(|item| item.get("bytes"))
        .and_then(Value::as_u64)
        .filter(|size| *size <= 64 * 1024 * 1024)
        .ok_or_else(corrupt)?;
    let bytes = read(store, key, 0, size, false).await?;
    let mut directory: Directory = serde_json::from_slice(&bytes).map_err(|_| corrupt())?;
    if directory.version >= 4 {
        for field in &mut directory.fields {
            field.average = f64::from_bits(field.average_bits.ok_or_else(corrupt)?);
        }
    }
    let resident = matches!(directory.version, 2..=7);
    let bmw = directory.version == 7;
    if !(directory.version == 1 || resident)
        || (!resident && (directory.dict_bytes != 0 || directory.numeric_bytes != 0))
        || directory.id_type != manifest.schema.id_type
        || directory.ids.len() != (directory.rows as usize).div_ceil(ID_BLOCK)
        || directory
            .ids
            .windows(2)
            .any(|pair| pair[0].first >= pair[1].first)
        || directory.fields.iter().any(|field| {
            !field.average.is_finite()
                || !(0.0..=f64::from(u16::MAX)).contains(&field.average)
                || field
                    .packs
                    .windows(2)
                    .any(|pair| pair[0].first >= pair[1].first)
                || field.dense.len() > DENSE_TERMS
                || (directory.version < 4 && !field.dense.is_empty())
                || (directory.version >= 6
                    && (!field.dense.is_empty()
                        || !field.dense_big.is_empty()
                        || (directory.rows > 0) != field.forward.is_some()))
                || (bmw && !two_phase::bmw::valid_layout(field))
                || (directory.version < 6 && (field.forward.is_some() || field.common.is_some()))
                || field.dense.windows(2).any(|pair| pair[0] == pair[1])
                || field.dense_big.iter().any(|&(doc, ordinal, tf)| {
                    doc >= directory.rows || usize::from(ordinal) >= field.dense.len() || tf < 255
                })
        })
    {
        return Err(corrupt());
    }
    let mut dict = None;
    let mut numbers = None;
    let mut forward_tables = Vec::new();
    let mut common_tables = Vec::new();
    let mut large = Vec::new();
    if resident {
        let numeric = directory.id_type == IdType::U64;
        if (directory.dict_bytes == 0 && !bmw)
            || directory.dict_bytes > MAX_DICT_BYTES
            || (numeric && directory.numeric_bytes != u64::from(directory.rows) * 8)
            || (!numeric && directory.numeric_bytes != 0)
        {
            return Err(corrupt());
        }
        let dict_path = dict_key(key);
        let blob = async {
            if directory.dict_bytes == 0 {
                Ok(Bytes::new())
            } else {
                read(store, &dict_path, 0, directory.dict_bytes, false).await
            }
        };
        let ids = async {
            if numeric && directory.numeric_bytes > 0 {
                read(store, &numeric_key(key), 0, directory.numeric_bytes, false)
                    .await
                    .map(Some)
            } else {
                Ok(None)
            }
        };
        let tables = futures::future::try_join_all(directory.fields.iter().enumerate().map(
            |(at, field)| async move {
                match &field.forward {
                    // No query can name a block of an empty V7 field.
                    Some(meta) if bmw && meta.terms == 0 => Ok(None),
                    Some(meta) => {
                        if meta.index_bytes > MAX_DICT_BYTES {
                            return Err(corrupt());
                        }
                        let bytes =
                            read(store, &index_key(key, at), 0, meta.index_bytes, false).await?;
                        ForwardIndex::parse(meta, directory.rows, &bytes).map(Some)
                    }
                    None => Ok(None),
                }
            },
        ));
        let commons = futures::future::try_join_all(directory.fields.iter().enumerate().map(
            |(at, field)| async move {
                match (&field.common, &field.forward) {
                    (Some(_), Some(_)) if !with_common => Ok(None),
                    (Some(meta), Some(forward)) => {
                        if meta.bytes > MAX_COMMON_BYTES {
                            return Err(corrupt());
                        }
                        let bytes = read(store, &common_key(key, at), 0, meta.bytes, false).await?;
                        CommonTable::parse(meta, directory.rows, forward.terms, bytes)
                            .map(|table| Some(Arc::new(table)))
                    }
                    (None, _) => Ok(None),
                    (Some(_), None) => Err(corrupt()),
                }
            },
        ));
        let (blob, ids, forward, common) = futures::try_join!(blob, ids, tables, commons)?;
        for (at, (field, forward)) in directory.fields.iter().zip(&forward).enumerate() {
            let section = field.dict.as_ref().ok_or_else(corrupt)?;
            let view = DictView::new(&blob, section, directory.version)?;
            let mut previous: Option<&str> = None;
            for index in 0..view.len() {
                let (word, number, term) = view.get(index)?;
                let pack = field.packs.get(number).ok_or_else(corrupt)?;
                check_term(&term, directory.rows, pack.index)?;
                if directory.version >= 6
                    && (term.ext != 0 || forward.as_ref().is_none_or(|f| term.fwd >= f.terms()))
                {
                    return Err(corrupt());
                }
                if bmw {
                    if term.skip_bytes != 0 || term.end - term.start > MAX_TERM_BYTES as u64 {
                        return Err(corrupt());
                    }
                    if with_common && term.end - term.start >= two_phase::bmw::RESIDENT_MIN {
                        large.push((at, number, term));
                    }
                }
                if previous.is_some_and(|previous| previous >= word) {
                    return Err(corrupt());
                }
                previous = Some(word);
            }
        }
        dict = Some(blob);
        numbers = ids;
        forward_tables = forward;
        common_tables = common;
    }
    let resident = if bmw && with_common {
        two_phase::bmw::preload(store, key, &directory, large).await?
    } else {
        Default::default()
    };
    Ok(Some(Sidecar {
        key: key.to_owned(),
        resident,
        directory,
        forward: forward_tables,
        common: common_tables,
        dict,
        numbers,
    }))
}

struct Block<'a> {
    first: u32,
    last: u32,
    max_tf: u32,
    min_len: u16,
    count: u16,
    bytes: &'a [u8],
}

impl<'a> Block<'a> {
    fn next(input: &mut &'a [u8], rows: u32) -> Result<Option<Self>> {
        if input.is_empty() {
            return Ok(None);
        }
        let first = u32_at(input)?;
        let last = u32_at(input)?;
        let max_tf = u32_at(input)?;
        let len = u32_at(input)? as usize;
        let min_len = u16_at(input)?;
        let count = u16_at(input)?;
        let bytes = take(input, len)?;
        if first > last
            || last >= rows
            || max_tf == 0
            || min_len == 0
            || !(1..=BLOCK_DOCS).contains(&usize::from(count))
        {
            return Err(corrupt());
        }
        Ok(Some(Self {
            first,
            last,
            max_tf,
            min_len,
            count,
            bytes,
        }))
    }

    fn decode(&self, out: &mut Vec<(u32, u32, u16)>) -> Result<()> {
        let mut input = self.bytes;
        let mut doc = self.first;
        out.clear();
        for i in 0..self.count {
            let delta = read_varint(&mut input)?;
            let tf = read_varint(&mut input)?;
            let len = u16::try_from(read_varint(&mut input)?).map_err(|_| corrupt())?;
            if (i == 0) != (delta == 0) || tf == 0 || tf > self.max_tf || len < self.min_len {
                return Err(corrupt());
            }
            doc = doc.checked_add(delta).ok_or_else(corrupt)?;
            out.push((doc, tf, len));
        }
        if doc != self.last || !input.is_empty() {
            return Err(corrupt());
        }
        Ok(())
    }
}

struct Cursor<'a> {
    idf: f64,
    remaining: &'a [u8],
    block: Option<Block<'a>>,
    decoded: Vec<(u32, u32, u16)>,
}

impl Cursor<'_> {
    fn advance(&mut self, rows: u32) -> Result<()> {
        let previous = self.block.as_ref().map(|block| block.last);
        let next = Block::next(&mut self.remaining, rows)?;
        if let (Some(previous), Some(next)) = (previous, &next) {
            if next.first <= previous {
                return Err(corrupt());
            }
        }
        self.block = next;
        self.decoded.clear();
        Ok(())
    }
}

fn weight(rows: u32, df: u32) -> f64 {
    ((f64::from(rows.max(df) - df) + 0.5) / (f64::from(df) + 0.5)).ln_1p()
}

fn score(tf: u32, len: u16, avg: f64, idf: f64) -> f64 {
    idf * impact(tf, len, avg)
}

#[derive(Clone, Copy, PartialEq)]
struct Hit {
    doc: u32,
    score: f64,
}

impl Eq for Hit {}
impl Ord for Hit {
    fn cmp(&self, other: &Self) -> Ordering {
        self.score
            .total_cmp(&other.score)
            .then_with(|| other.doc.cmp(&self.doc))
    }
}
impl PartialOrd for Hit {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

struct ActiveTerm<'a> {
    order: usize,
    idf: f64,
    bound: f64,
    postings: &'a [(u32, u32, u16)],
}

/// Find a WAND pivot using active block maxima. Terms before the pivot
/// cannot make a competitive score on their own. Seek those terms forward
/// until the pivot can be scored or a new pivot is needed.
fn score_interval(
    active: &mut Vec<ActiveTerm<'_>>,
    heap: &mut BinaryHeap<Reverse<Hit>>,
    k: usize,
    avg: f64,
) -> usize {
    let mut scored = 0;
    loop {
        active.retain(|term| !term.postings.is_empty());
        active.sort_unstable_by_key(|term| (term.postings[0].0, term.order));
        let threshold = if heap.len() == k {
            heap.peek().map_or(0.0, |hit| hit.0.score)
        } else {
            0.0
        };
        let mut bound = 0.0;
        let Some(pivot) = active.iter().find_map(|term| {
            bound = (bound + term.bound).next_up();
            (bound >= threshold).then_some(term.postings[0].0)
        }) else {
            return scored;
        };

        if active[0].postings[0].0 < pivot {
            for term in active
                .iter_mut()
                .take_while(|term| term.postings[0].0 < pivot)
            {
                let offset = term.postings.partition_point(|entry| entry.0 < pivot);
                term.postings = &term.postings[offset..];
            }
            continue;
        }

        let mut sum = 0.0;
        for term in active
            .iter_mut()
            .take_while(|term| term.postings[0].0 == pivot)
        {
            let (_, tf, len) = term.postings[0];
            sum += score(tf, len, avg, term.idf);
            term.postings = &term.postings[1..];
        }
        scored += 1;
        let hit = Reverse(Hit {
            doc: pivot,
            score: sum,
        });
        if heap.len() < k {
            heap.push(hit);
        } else if let Some(mut worst) = heap.peek_mut().filter(|worst| hit < **worst) {
            *worst = hit;
        }
    }
}

/// Sweep block intervals and run WAND only in intervals that can beat the
/// current top-k threshold. Skipped blocks do not need to be decompressed.
fn wand(terms: &[(Term, Bytes)], rows: u32, avg: f64, k: usize) -> Result<(Vec<Hit>, usize)> {
    let mut cursors = Vec::with_capacity(terms.len());
    for (term, bytes) in terms {
        let mut cursor = Cursor {
            idf: weight(rows, term.df),
            remaining: bytes,
            block: None,
            decoded: Vec::new(),
        };
        cursor.advance(rows)?;
        cursors.push(cursor);
    }
    let mut heap: BinaryHeap<Reverse<Hit>> = BinaryHeap::new();
    let mut start = 0;
    let mut scored = 0;
    while let Some(end) = cursors
        .iter()
        .filter_map(|cursor| cursor.block.as_ref().map(|b| b.last))
        .min()
    {
        let bound: f64 = cursors
            .iter()
            .filter_map(|cursor| {
                let block = cursor.block.as_ref().filter(|block| block.first <= end)?;
                Some(score(block.max_tf, block.min_len, avg, cursor.idf))
            })
            .fold(0.0, |sum, bound| (sum + bound).next_up());
        if heap.len() < k || heap.peek().is_some_and(|hit| bound >= hit.0.score) {
            for cursor in &mut cursors {
                if let Some(block) = cursor.block.as_ref().filter(|block| block.first <= end) {
                    if cursor.decoded.is_empty() {
                        block.decode(&mut cursor.decoded)?;
                    }
                }
            }
            let mut active = cursors
                .iter()
                .enumerate()
                .filter_map(|(order, cursor)| {
                    let block = cursor.block.as_ref().filter(|block| block.first <= end)?;
                    let left = cursor.decoded.partition_point(|posting| posting.0 < start);
                    let right = cursor.decoded.partition_point(|posting| posting.0 <= end);
                    Some(ActiveTerm {
                        order,
                        idf: cursor.idf,
                        bound: score(block.max_tf, block.min_len, avg, cursor.idf),
                        postings: &cursor.decoded[left..right],
                    })
                })
                .collect();
            scored += score_interval(&mut active, &mut heap, k, avg);
        }
        start = end + 1;
        for cursor in &mut cursors {
            if cursor.block.as_ref().is_some_and(|block| block.last == end) {
                cursor.advance(rows)?;
            }
        }
    }
    Ok((
        heap.into_sorted_vec()
            .into_iter()
            .map(|hit| hit.0)
            .collect(),
        scored,
    ))
}

impl Sidecar {
    async fn id(&self, store: &ArchiveStore, doc: u32, cache: bool) -> Result<Value> {
        let block = doc as usize / ID_BLOCK;
        let position = (doc as usize % ID_BLOCK) as u64 * 8;
        let entry = self.directory.ids.get(block).ok_or_else(corrupt)?;
        if let Some(numbers) = &self.numbers {
            let at = doc as usize * 8;
            let mut input = numbers.get(at..at + 8).ok_or_else(corrupt)?;
            return Ok(json!(u64_at(&mut input)?));
        }
        let key = id_key(&self.key, block);
        if self.directory.id_type == IdType::U64 {
            let bytes = read(store, &key, position, position + 8, cache).await?;
            return Ok(json!(u64_at(&mut bytes.as_ref())?));
        }
        let bytes = read(store, &key, position, position + 16, cache).await?;
        let mut pair = bytes.as_ref();
        let start = u64_at(&mut pair)?;
        let end = u64_at(&mut pair)?;
        if end > entry.bytes {
            return Err(corrupt());
        }
        if start == end {
            return Ok(json!(""));
        }
        let bytes = read(store, &key, start, end, cache).await?;
        Ok(json!(std::str::from_utf8(&bytes).map_err(|_| corrupt())?))
    }

    async fn contains(&self, store: &ArchiveStore, id: &str, cache: bool) -> Result<bool> {
        let ids = &self.directory.ids;
        let Some(block) = ids
            .partition_point(|entry| entry.first.as_str() <= id)
            .checked_sub(1)
        else {
            return Ok(false);
        };
        let count = (self.directory.rows as usize - block * ID_BLOCK).min(ID_BLOCK);
        if let Some(numbers) = &self.numbers {
            let target = id.parse::<u64>().map_err(|_| corrupt())?;
            let slice = numbers
                .get(block * ID_BLOCK * 8..(block * ID_BLOCK + count) * 8)
                .ok_or_else(corrupt)?;
            return Ok(slice
                .as_chunks::<8>()
                .0
                .iter()
                .any(|chunk| *chunk == target.to_le_bytes()));
        }
        let key = id_key(&self.key, block);
        let bytes = read(store, &key, 0, ids[block].bytes, cache).await?;
        let mut input = bytes.as_ref();
        if self.directory.id_type == IdType::U64 {
            let target = id.parse::<u64>().map_err(|_| corrupt())?;
            for _ in 0..count {
                if u64_at(&mut input)? == target {
                    return Ok(true);
                }
            }
        } else {
            let mut start = usize::try_from(u64_at(&mut input)?).map_err(|_| corrupt())?;
            for _ in 0..count {
                let end = usize::try_from(u64_at(&mut input)?).map_err(|_| corrupt())?;
                if bytes.get(start..end).ok_or_else(corrupt)? == id.as_bytes() {
                    return Ok(true);
                }
                start = end;
            }
        }
        Ok(false)
    }
}

/// v1 sidecars: resolve terms through per-pack JSON indexes over S3.
async fn v1_lookups(
    store: &ArchiveStore,
    sidecar: &Sidecar,
    field_index: usize,
    field: &crate::bm25_sidecar::Field,
    query_terms: &BTreeMap<String, u32>,
    cache: bool,
) -> Result<Vec<(String, Term)>> {
    let directory = &sidecar.directory;
    let mut groups = BTreeMap::<usize, Vec<String>>::new();
    for word in query_terms.keys() {
        if let Some(pack) = field
            .packs
            .partition_point(|pack| pack.first.as_str() <= word.as_str())
            .checked_sub(1)
        {
            groups.entry(pack).or_default().push(word.clone());
        }
    }
    let lookups: Vec<_> = stream::iter(groups)
        .map(|(index, words)| async move {
            let pack = &field.packs[index];
            let key = pack_key(&sidecar.key, field_index, index);
            let bytes = read(store, &key, pack.index, pack.bytes, cache).await?;
            let terms: Vec<Term> = serde_json::from_slice(&bytes).map_err(|_| corrupt())?;
            if terms.windows(2).any(|pair| pair[0].word >= pair[1].word) {
                return Err(corrupt());
            }
            let mut found = Vec::new();
            for word in words {
                if let Ok(position) = terms.binary_search_by(|term| term.word.cmp(&word)) {
                    let term = &terms[position];
                    if term.skip_bytes != 0 {
                        return Err(corrupt());
                    }
                    check_term(term, directory.rows, pack.index)?;
                    found.push((key.clone(), term.clone()));
                }
            }
            Ok(found)
        })
        .buffered(CONCURRENCY)
        .try_collect()
        .await?;
    Ok(lookups.into_iter().flatten().collect())
}

pub struct Answer {
    pub rows: Vec<Value>,
    pub namespace_size: u32,
    pub docs_scored: usize,
    /// Posting and skip-index range requests that reached object storage.
    pub postings_ranges: usize,
    /// Bytes those requests returned: skip indexes, tiers, blocks and
    /// forward-table rows.
    pub postings_bytes: u64,
    /// Sequential rounds of posting or forward reads.
    pub postings_waves: usize,
}

pub async fn query(
    store: &ArchiveStore,
    manifest: &Manifest,
    sidecar: &Sidecar,
    query: &Query<'_>,
) -> Result<Option<Answer>> {
    let Some(table) = manifest.table.as_ref() else {
        return Ok(None);
    };
    if !manifest.schema.attributes.get(query.field).is_some_and(fts) {
        return Ok(None);
    }
    let directory = &sidecar.directory;
    let Some((field_index, field)) = directory
        .fields
        .iter()
        .enumerate()
        .find(|(_, field)| field.name == query.field)
    else {
        return Ok(None);
    };
    let Some((mut overlay, _)) = build_overlay(store, manifest, table.compacted_seq).await? else {
        return Ok(None);
    };
    let (query_terms, _) = frequencies(query.text)?;
    let lookups: Vec<(String, Term)> = if let Some(blob) = &sidecar.dict {
        // Zero S3 calls: the dictionary is resident on the sidecar.
        let section = field.dict.as_ref().ok_or_else(corrupt)?;
        let view = DictView::new(blob, section, directory.version)?;
        let mut found = Vec::new();
        for word in query_terms.keys() {
            if let Some((pack, term)) = view.find(word)? {
                found.push((pack_key(&sidecar.key, field_index, pack), term));
            }
        }
        found
    } else {
        v1_lookups(
            store,
            sidecar,
            field_index,
            field,
            &query_terms,
            query.cache,
        )
        .await?
    };
    let patches: Vec<_> = std::mem::take(&mut overlay.patched)
        .into_iter()
        .filter_map(|(id, mut row)| row.remove(query.field).map(|value| (id, value)))
        .collect();
    let patched: Vec<_> = stream::iter(patches)
        .map(|(id, value)| async move {
            Ok::<_, crate::ArchiveError>(
                sidecar
                    .contains(store, &id, query.cache)
                    .await?
                    .then_some((id, value)),
            )
        })
        .buffered(CONCURRENCY)
        .try_collect()
        .await?;
    let patched: HashMap<_, _> = patched.into_iter().flatten().collect();
    let k = query.top_k + overlay.deleted.len() + overlay.replaced.len() + patched.len();
    let weights: HashMap<_, _> = lookups
        .iter()
        .map(|(_, term)| (term.word.clone(), weight(directory.rows, term.df)))
        .collect();
    let searched = if directory.version == 7 {
        two_phase::bmw::search(store, sidecar, field_index, lookups, k, query.cache).await?
    } else if let Some(table) = sidecar.forward.get(field_index).and_then(Option::as_ref) {
        two_phase::search_forward(
            store,
            lookups,
            directory.rows,
            field.average,
            k,
            query.cache,
            &two_phase::Full {
                root: &sidecar.key,
                field: field_index,
                index: table,
                common: sidecar.common.get(field_index).cloned().flatten(),
            },
        )
        .await?
    } else {
        let forward = (!field.dense.is_empty()).then(|| two_phase::Forward {
            root: &sidecar.key,
            field: field_index,
            words: &field.dense,
            big: &field.dense_big,
        });
        two_phase::search_reads(
            store,
            lookups,
            directory.rows,
            field.average,
            k,
            query.cache,
            forward.as_ref(),
        )
        .await?
    };
    let two_phase::Searched {
        hits,
        scored: docs_scored,
        ranges: postings_ranges,
        bytes: postings_bytes,
        waves: postings_waves,
    } = searched;
    let resolved: Vec<_> = stream::iter(hits)
        .map(|hit| async move {
            let id = sidecar.id(store, hit.doc, query.cache).await?;
            Ok::<_, crate::ArchiveError>((id, hit.score))
        })
        .buffered(CONCURRENCY)
        .try_collect()
        .await?;
    let mut results = Vec::new();
    for (id, score) in resolved {
        let key = crate::compact::id_text(&id)?;
        if !overlay.touches(&key) && !patched.contains_key(&key) {
            results.push((key, id, score));
        }
    }
    for (key, value) in overlay
        .replaced
        .iter()
        .filter_map(|(id, row)| row.row.get(query.field).map(|v| (id, v)))
        .chain(&patched)
    {
        let Some(text) = value.as_str() else { continue };
        let (counts, len) = frequencies(text)?;
        let score: f64 = counts
            .iter()
            .filter(|(word, _)| query_terms.contains_key(*word))
            .map(|(word, &tf)| {
                score(
                    tf,
                    len,
                    field.average,
                    weights
                        .get(word.as_str())
                        .copied()
                        .unwrap_or_else(|| weight(directory.rows, 0)),
                )
            })
            .sum();
        if score > 0.0 {
            let id = match directory.id_type {
                IdType::U64 => json!(key.parse::<u64>().map_err(|_| corrupt())?),
                _ => json!(key),
            };
            results.push((key.clone(), id, score));
        }
    }
    results.sort_unstable_by(|a, b| b.2.total_cmp(&a.2).then_with(|| a.0.cmp(&b.0)));
    results.truncate(query.top_k);
    Ok(Some(Answer {
        rows: results
            .into_iter()
            .map(|(_, id, score)| json!({"id": id, "$dist": score}))
            .collect(),
        namespace_size: directory.rows,
        docs_scored,
        postings_ranges,
        postings_bytes,
        postings_waves,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bm25_sidecar::encode_block;

    fn fixture(rows: u32) -> (Vec<(Term, Bytes)>, BTreeMap<u32, f64>) {
        let mut terms = Vec::new();
        let mut expected = BTreeMap::new();
        for (index, divisor) in [2, 3, 7].into_iter().enumerate() {
            let postings: Vec<_> = (0..rows)
                .filter(|doc| *doc < 16 || doc % divisor == 0)
                .map(|doc| {
                    (
                        doc,
                        if doc < 16 { 16 } else { doc % 2 + 1 },
                        (22 + doc % 16) as u16,
                    )
                })
                .collect();
            let df = postings.len() as u32;
            let mut bytes = Vec::new();
            for block in postings.chunks(BLOCK_DOCS) {
                encode_block(&mut block.to_vec(), &mut bytes);
                for &(doc, tf, len) in block {
                    *expected.entry(doc).or_default() += score(tf, len, 30.0, weight(rows, df));
                }
            }
            terms.push((
                Term {
                    word: index.to_string(),
                    skip_bytes: 0,
                    start: 0,
                    end: bytes.len() as u64,
                    df,
                    max_tf: 16,
                    min_len: 22,
                    max_impact: None,
                    tier: Vec::new(),
                    ext: 0,
                    fwd: 0,
                },
                Bytes::from(bytes),
            ));
        }
        (terms, expected)
    }

    #[test]
    fn block_max_wand_matches_brute_force_and_skips_blocks() {
        let rows = 4096;
        let (terms, expected) = fixture(rows);
        let mut expected: Vec<_> = expected
            .into_iter()
            .map(|(doc, score)| Hit { doc, score })
            .collect();
        expected.sort_unstable_by(|a, b| b.cmp(a));
        for k in [1, 5, 17, 200, 5000] {
            let (actual, scored) = wand(&terms, rows, 30.0, k).unwrap();
            assert!(actual == expected[..k.min(expected.len())]);
            if k <= 5 {
                assert!(scored < expected.len() / 2, "{scored}");
            }
        }
    }

    #[test]
    fn truncated_postings_and_overflowing_varints_are_corrupt() {
        let (mut terms, _) = fixture(100);
        let len = terms[0].1.len();
        terms[0].1.truncate(len - 1);
        assert!(matches!(
            wand(&terms, 100, 0.0, 5),
            Err(crate::ArchiveError::Corrupt(_))
        ));
        assert!(read_varint(&mut &[255, 255, 255, 255, 16][..]).is_err());
        assert!(score(1, 10, 0.0, 0.5).is_finite());
    }

    #[test]
    fn unsupported_shapes_are_rejected_by_the_io_free_parser() {
        for extra in [
            json!({"filters": null}),
            json!({"include_attributes": true}),
            json!({"include_attributes": ["text"]}),
        ] {
            let mut body = json!({"rank_by": ["text", "BM25", "x"]});
            body.as_object_mut()
                .unwrap()
                .extend(extra.as_object().unwrap().clone());
            assert!(Query::parse(&body).is_none());
        }
        assert!(Query::parse(
            &json!({"rank_by": ["text", "BM25", "x"], "include_attributes": ["id"]})
        )
        .is_some());
    }
}

#[cfg(test)]
mod archive_io_tests {
    mod msmarco;
    mod parity;
    mod synthetic;
    use super::*;
    use crate::bm25_sidecar::SKIP_ENTRY;
    use async_trait::async_trait;
    use std::ops::Range;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::Relaxed};
    use std::sync::Arc;
    use vectorstore_core::s3::{
        MockS3Client, S3Client, S3Error, WitnessObject, WitnessObjectStore,
    };

    #[derive(Default)]
    struct Store {
        mock: Arc<MockS3Client>,
        reading: AtomicBool,
        posting_ranges: AtomicUsize,
        posting_bytes: AtomicUsize,
        /// Ranges of the forward index objects, which answers count with the
        /// posting ranges.
        forward_ranges: AtomicUsize,
        trace: std::sync::Mutex<Option<Vec<usize>>>,
        query_gates: Option<WaveGates>,
        require_overlap: AtomicBool,
        index_ranges: AtomicUsize,
        id_ranges: AtomicUsize,
        term_ranges: AtomicUsize,
        overlapping: tokio::sync::Notify,
    }

    struct WaveGates {
        concurrent_queries: Arc<tokio::sync::Barrier>,
        first_ranges: usize,
        first: tokio::sync::Barrier,
        second: Option<tokio::sync::Barrier>,
    }

    impl WaveGates {
        async fn wait(&self, request: usize) {
            if request == 0 {
                self.concurrent_queries.wait().await;
            }
            if request < self.first_ranges {
                self.first.wait().await;
            } else if let Some(second) = &self.second {
                second.wait().await;
            }
        }
    }

    #[async_trait]
    impl S3Client for Store {
        async fn put(&self, key: &str, body: Vec<u8>) -> std::result::Result<(), S3Error> {
            self.mock.put(key, body).await
        }

        async fn put_if_not_exists(
            &self,
            key: &str,
            body: Vec<u8>,
        ) -> std::result::Result<bool, S3Error> {
            self.mock.put_if_not_exists(key, body).await
        }

        async fn get(&self, key: &str) -> std::result::Result<Option<Vec<u8>>, S3Error> {
            assert!(
                !self.reading.load(Relaxed)
                    || (!key.contains("/bm25/") && !key.ends_with(".parquet")),
                "{key}"
            );
            self.mock.get(key).await
        }

        async fn get_range(
            &self,
            key: &str,
            range: Range<u64>,
        ) -> std::result::Result<Option<Vec<u8>>, S3Error> {
            assert!(!key.ends_with(".parquet"), "{key}");
            let Some(bytes) = self.mock.get(key).await? else {
                return Ok(None);
            };
            if key.contains("/ids/") || key.ends_with("/ids.u64") {
                self.id_ranges.fetch_add(1, Relaxed);
            } else if key.ends_with("/terms") {
                self.term_ranges.fetch_add(1, Relaxed);
            } else if key.contains("/postings/") && range.end == bytes.len() as u64 {
                // Only the pack index is stored at the tail of a pack.
                self.index_ranges.fetch_add(1, Relaxed);
            }
            if key.contains("/fwd/") && !key.ends_with("/index") {
                self.forward_ranges.fetch_add(1, Relaxed);
            }
            if key.contains("/postings/") && range.end < bytes.len() as u64 {
                let bytes = (range.end - range.start) as usize;
                if let Some(trace) = self.trace.lock().unwrap().as_mut() {
                    trace.push(bytes);
                }
                self.posting_bytes.fetch_add(bytes, Relaxed);
                let request = self.posting_ranges.fetch_add(1, Relaxed);
                if let Some(gates) = &self.query_gates {
                    gates.wait(request).await;
                }
                if self.require_overlap.load(Relaxed) {
                    if request == 0 {
                        self.overlapping.notified().await;
                    } else {
                        self.overlapping.notify_one();
                    }
                }
            }
            Ok(bytes
                .get(range.start as usize..range.end as usize)
                .map(<[u8]>::to_vec))
        }

        async fn list_keys(&self, prefix: &str) -> std::result::Result<Vec<String>, S3Error> {
            self.mock.list_keys(prefix).await
        }

        async fn delete_key(&self, key: &str) -> std::result::Result<(), S3Error> {
            self.mock.delete_key(key).await
        }
    }

    #[async_trait]
    impl WitnessObjectStore for Store {
        async fn witness_get(
            &self,
            key: &str,
        ) -> std::result::Result<Option<WitnessObject>, S3Error> {
            self.mock.witness_get(key).await
        }

        async fn witness_cas(
            &self,
            key: &str,
            expected: Option<&str>,
            bytes: Vec<u8>,
        ) -> std::result::Result<bool, S3Error> {
            self.mock.witness_cas(key, expected, bytes).await
        }
    }

    #[tokio::test]
    async fn spilled_compaction_queries_use_two_overlapping_postings_ranges_and_numeric_ids() {
        let objects = Arc::new(Store::default());
        let store = ArchiveStore::new(objects.clone(), "s3://local/bm25");
        let namespace = "range-fts";
        let rows = (0..512)
            .map(|id| json!({"id": id, "text": if id == 42 { "wolf tree" } else { "forest" }}))
            .collect::<Vec<_>>();
        crate::wal::append(
            &store,
            namespace,
            &json!({
                "schema": {"id": "u64", "text": {"type": "string", "full_text_search": true}},
                "upsert_rows": rows,
            }),
        )
        .await
        .unwrap();
        let options = crate::compact::CompactOptions {
            spill_budget: 2048,
            ..Default::default()
        };
        crate::compact::compact_with_options(&store, namespace, &options)
            .await
            .unwrap();

        objects.reading.store(true, Relaxed);
        objects.require_overlap.store(true, Relaxed);
        let manifest = crate::manifest::read(&store, namespace)
            .await
            .unwrap()
            .unwrap()
            .manifest;
        let sidecar = load(&store, &manifest).await.unwrap().unwrap();
        let request = json!({"rank_by": ["text", "BM25", "wolf tree wolf"], "top_k": 3, "include_attributes": []});
        let request = Query::parse(&request).unwrap();
        let result = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            query(&store, &manifest, &sidecar, &request),
        )
        .await
        .expect("the two posting fetches must overlap")
        .unwrap()
        .unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0]["id"], 42);
        assert_eq!(result.postings_ranges, 2);
        assert_eq!(objects.posting_ranges.load(Relaxed), 2);
        assert_eq!(manifest.format_version, 1);
    }

    async fn compacted(
        id_type: &str,
        rows: u32,
    ) -> (Arc<Store>, ArchiveStore, Manifest, Vec<(String, String)>) {
        let objects = Arc::new(Store::default());
        let store = ArchiveStore::new(objects.clone(), "s3://local/bm25");
        let docs: Vec<(String, String)> = (0..rows)
            .map(|n| {
                let text = format!(
                    "{}{}{}tail{}",
                    "alpha ".repeat((n % 5 + 1) as usize),
                    "beta ".repeat((n % 3) as usize),
                    "gamma ".repeat((n % 7 / 2) as usize),
                    n % 11
                );
                let id = if id_type == "u64" {
                    (u64::from(n) * 7919 + 1_000_000_007).to_string()
                } else {
                    format!("doc-{:05}", (n * 31) % rows)
                };
                (id, text)
            })
            .collect();
        let json_rows: Vec<_> = docs
            .iter()
            .map(|(id, text)| {
                let id = if id_type == "u64" {
                    json!(id.parse::<u64>().unwrap())
                } else {
                    json!(id)
                };
                json!({"id": id, "text": text})
            })
            .collect();
        crate::wal::append(
            &store,
            "ns",
            &json!({
                "schema": {"id": id_type, "text": {"type": "string", "full_text_search": true}},
                "upsert_rows": json_rows,
            }),
        )
        .await
        .unwrap();
        let options = crate::compact::CompactOptions {
            spill_budget: 4096,
            ..Default::default()
        };
        crate::compact::compact_with_options(&store, "ns", &options)
            .await
            .unwrap();
        let manifest = crate::manifest::read(&store, "ns")
            .await
            .unwrap()
            .unwrap()
            .manifest;
        (objects, store, manifest, docs)
    }

    fn brute_force(docs: &[(String, String)], text: &str) -> Vec<(String, f64)> {
        let analyzed: Vec<_> = docs.iter().map(|(_, t)| frequencies(t).unwrap()).collect();
        let avg = analyzed.iter().map(|(_, l)| f64::from(*l)).sum::<f64>() / docs.len() as f64;
        let (query, _) = frequencies(text).unwrap();
        let dfs: HashMap<_, _> = query
            .keys()
            .map(|word| {
                let df = analyzed
                    .iter()
                    .filter(|(c, _)| c.contains_key(word))
                    .count();
                (word, df)
            })
            .collect();
        let mut out: Vec<_> = docs
            .iter()
            .zip(&analyzed)
            .map(|((id, _), (counts, len))| {
                let sum: f64 = query
                    .keys()
                    .filter_map(|word| {
                        let tf = *counts.get(word)?;
                        let df = dfs[word];
                        Some(score(tf, *len, avg, weight(docs.len() as u32, df as u32)))
                    })
                    .sum();
                (id.clone(), sum)
            })
            .filter(|(_, s)| *s > 0.0)
            .collect();
        out.sort_by(|a, b| b.1.total_cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
        out
    }

    async fn run(
        store: &ArchiveStore,
        manifest: &Manifest,
        sidecar: &Sidecar,
        text: &str,
        k: usize,
    ) -> Answer {
        let body = json!({"rank_by": ["text", "BM25", text], "top_k": k, "disable_cache": true,
            "include_attributes": []});
        let request = Query::parse(&body).unwrap();
        query(store, manifest, sidecar, &request)
            .await
            .unwrap()
            .unwrap()
    }

    fn check_against_brute_force(answer: &Answer, docs: &[(String, String)], text: &str, k: usize) {
        let expected = brute_force(docs, text);
        let by_id: HashMap<_, _> = expected.iter().cloned().collect();
        assert_eq!(answer.rows.len(), k.min(expected.len()));
        for (row, want) in answer.rows.iter().zip(&expected) {
            let got = row["$dist"].as_f64().unwrap();
            assert!((got - want.1).abs() < 1e-9, "{got} vs {}", want.1);
            let id = match &row["id"] {
                Value::String(s) => s.clone(),
                other => other.as_u64().unwrap().to_string(),
            };
            assert!((by_id[&id] - got).abs() < 1e-9);
        }
    }

    #[tokio::test]
    async fn numeric_cold_query_is_one_parallel_postings_round_trip() {
        let (objects, store, manifest, docs) = compacted("u64", 1200).await;
        let sidecar = load(&store, &manifest).await.unwrap().unwrap();
        assert!(objects.term_ranges.load(Relaxed) == 1);
        objects.id_ranges.store(0, Relaxed);
        objects.require_overlap.store(true, Relaxed);
        for counter in [&objects.index_ranges, &objects.posting_ranges] {
            counter.store(0, Relaxed);
        }
        let text = "alpha beta gamma alpha missingterm";
        let answer = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            run(&store, &manifest, &sidecar, text, 10),
        )
        .await
        .expect("three postings fetches must overlap");
        check_against_brute_force(&answer, &docs, text, 10);
        assert_eq!(answer.postings_ranges, 3);
        assert_eq!(objects.index_ranges.load(Relaxed), 0);
        assert_eq!(objects.id_ranges.load(Relaxed), 0);
        assert_eq!(objects.posting_ranges.load(Relaxed), 3);
        assert_eq!(objects.term_ranges.load(Relaxed), 1);
    }

    #[tokio::test]
    async fn string_ids_still_resolve_through_id_blocks_without_pack_index_reads() {
        let (objects, store, manifest, docs) = compacted("string", 1200).await;
        let sidecar = load(&store, &manifest).await.unwrap().unwrap();
        assert!(sidecar.numbers.is_none());
        let text = "alpha gamma";
        let answer = run(&store, &manifest, &sidecar, text, 7).await;
        check_against_brute_force(&answer, &docs, text, 7);
        assert_eq!(objects.index_ranges.load(Relaxed), 0);
        assert!(objects.id_ranges.load(Relaxed) > 0);
    }

    async fn corrupt_object(
        objects: &Arc<Store>,
        suffix: &str,
        edit: impl FnOnce(Vec<u8>) -> Vec<u8>,
    ) {
        let keys = objects.mock.list_keys("").await.unwrap();
        let key = keys.iter().find(|k| k.ends_with(suffix)).unwrap();
        let bytes = objects.mock.get(key).await.unwrap().unwrap();
        objects.mock.put(key, edit(bytes)).await.unwrap();
    }

    #[tokio::test]
    async fn corrupt_dictionary_or_id_table_fails_load_without_panicking() {
        type Edit = Box<dyn Fn(Vec<u8>) -> Vec<u8>>;
        let cases: Vec<(&str, Edit)> = vec![
            ("/terms", Box::new(|b| b[..b.len() - 1].to_vec())),
            ("/terms", Box::new(|b| b[..ENTRY / 2].to_vec())),
            // First entry's word offset points past the words section.
            (
                "/terms",
                Box::new(|mut b| {
                    b[..4].copy_from_slice(&u32::MAX.to_le_bytes());
                    b
                }),
            ),
            // First entry's word length overflows the section.
            (
                "/terms",
                Box::new(|mut b| {
                    b[4..8].copy_from_slice(&u32::MAX.to_le_bytes());
                    b
                }),
            ),
            // Pack number out of range.
            (
                "/terms",
                Box::new(|mut b| {
                    b[8..12].copy_from_slice(&u32::MAX.to_le_bytes());
                    b
                }),
            ),
            ("/ids.u64", Box::new(|b| b[..b.len() - 1].to_vec())),
            ("/ids.u64", Box::new(|b| b[..8].to_vec())),
        ];
        for (suffix, edit) in cases {
            let (objects, store, manifest, _) = compacted("u64", 300).await;
            corrupt_object(&objects, suffix, edit).await;
            assert!(
                matches!(
                    load(&store, &manifest).await,
                    Err(crate::ArchiveError::Corrupt(_))
                ),
                "{suffix}"
            );
        }
    }

    #[tokio::test]
    async fn compacted_v6_query_reads_medium_list_through_its_tier() {
        let objects = Arc::new(Store::default());
        let store = ArchiveStore::new(objects.clone(), "s3://local/bm25");
        let docs = (0..45_000)
            .map(|id| json!({"id": id, "text": if id < 12 { "beaver common common" } else { "common" }}))
            .collect::<Vec<_>>();
        crate::wal::append(
            &store,
            "ns",
            &json!({
                "schema": {"id": "u64", "text": {"type": "string", "full_text_search": true}},
                "upsert_rows": docs,
            }),
        )
        .await
        .unwrap();
        crate::compact::compact(&store, "ns").await.unwrap();
        let manifest = crate::manifest::read(&store, "ns")
            .await
            .unwrap()
            .unwrap()
            .manifest;
        let sidecar = load(&store, &manifest).await.unwrap().unwrap();
        assert_eq!(sidecar.directory.version, 6);
        let field = &sidecar.directory.fields[0];
        let dict = DictView::new(
            sidecar.dict.as_ref().unwrap(),
            field.dict.as_ref().unwrap(),
            6,
        )
        .unwrap();
        let (small_pack, small) = dict.get(0).map(|(_, pack, term)| (pack, term)).unwrap();
        let (large_pack, large) = dict.get(1).map(|(_, pack, term)| (pack, term)).unwrap();
        assert_eq!(small_pack, large_pack);
        assert_eq!(small.skip_bytes, 0);
        assert!(large.skip_bytes > 0);
        assert_eq!(small.max_impact, Some(impact(1, 3, field.average)));
        assert_eq!(
            large.max_impact,
            Some(impact(2, 3, field.average).max(impact(1, 1, field.average)))
        );
        assert_eq!(large.start - large.head_bytes(), small.end);
        assert_eq!(large.tier.len(), 2);
        assert_eq!(large.tier[1].tail, impact(1, 1, field.average));

        let result = run(&store, &manifest, &sidecar, "beaver common", 10).await;
        let expected = score(1, 3, field.average, weight(45_000, 12))
            + score(2, 3, field.average, weight(45_000, 45_000));
        assert_eq!(
            result.rows,
            // Snapshot document order breaks ties by the textual ID.
            [0, 1, 10, 11, 2, 3, 4, 5, 6, 7]
                .into_iter()
                .map(|id| json!({"id": id, "$dist": expected}))
                .collect::<Vec<_>>()
        );
        // The medium term is in every document, so the table of common terms
        // knows its frequency in each: the query reads the small term whole
        // and the head of the tier of the medium one, and nothing else.
        let ranges = result.postings_ranges;
        assert_eq!(ranges, 2);
        assert_eq!(objects.forward_ranges.load(Relaxed), 0);
        assert!(result.postings_bytes > 0);
        assert_eq!(
            objects.posting_ranges.load(Relaxed) + objects.forward_ranges.load(Relaxed),
            ranges
        );

        let body = json!({"rank_by": ["text", "BM25", "beaver common"], "top_k": 10});
        let cached = Query::parse(&body).unwrap();
        for expected_ranges in [ranges, 0] {
            objects.posting_ranges.store(0, Relaxed);
            objects.forward_ranges.store(0, Relaxed);
            let result = query(&store, &manifest, &sidecar, &cached)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(result.postings_ranges, expected_ranges);
            assert_eq!(
                objects.posting_ranges.load(Relaxed) + objects.forward_ranges.load(Relaxed),
                expected_ranges
            );
        }
    }

    /// Every term of the dictionary, by forward id.
    fn words_by_id(sidecar: &Sidecar, field: usize) -> HashMap<u32, String> {
        let dict = DictView::new(
            sidecar.dict.as_ref().unwrap(),
            sidecar.directory.fields[field].dict.as_ref().unwrap(),
            sidecar.directory.version,
        )
        .unwrap();
        (0..dict.len())
            .map(|at| {
                let (word, _, term) = dict.get(at).unwrap();
                (term.fwd, word.to_owned())
            })
            .collect()
    }

    /// The forward record of `doc`: its length and every term with its frequency.
    async fn forward_record(
        store: &ArchiveStore,
        sidecar: &Sidecar,
        words: &HashMap<u32, String>,
        doc: u32,
    ) -> (u16, BTreeMap<String, u32>) {
        let index = sidecar.forward[0].as_ref().unwrap();
        let block = index.block_of(doc);
        let (object, range) = index.locate(block).unwrap();
        let bytes = store
            .get_range(&crate::forward::object_key(&sidecar.key, 0, object), range)
            .await
            .unwrap()
            .unwrap();
        let (first, count) = index.docs_of(block);
        let mut found = None;
        crate::forward::decode_block(&bytes, first, count, index.terms(), |at, len, entries| {
            if at == doc {
                found = Some((
                    len,
                    entries
                        .iter()
                        .map(|&(id, tf)| (words[&id].clone(), tf))
                        .collect(),
                ));
            }
            Ok(())
        })
        .unwrap();
        found.unwrap()
    }

    #[tokio::test]
    async fn every_full_text_field_has_its_own_forward_index_and_table() {
        let objects = Arc::new(Store::default());
        let store = ArchiveStore::new(objects.clone(), "s3://local/bm25");
        let docs: Vec<(String, String, String)> = (0..2_000u32)
            .map(|n| {
                (
                    format!("doc-{n:05}"),
                    format!("red {} {}", "green ".repeat((n % 4) as usize), n % 13),
                    format!("blue {} wide{}", "green ".repeat((n % 3) as usize), n % 7),
                )
            })
            .collect();
        let rows: Vec<_> = docs
            .iter()
            .map(|(id, title, body)| json!({"id": id, "title": title, "body": body}))
            .collect();
        crate::wal::append(
            &store,
            "ns",
            &json!({
                "schema": {
                    "id": "string",
                    "title": {"type": "string", "full_text_search": true},
                    "body": {"type": "string", "full_text_search": true},
                },
                "upsert_rows": rows,
            }),
        )
        .await
        .unwrap();
        crate::compact::compact(&store, "ns").await.unwrap();
        let manifest = crate::manifest::read(&store, "ns")
            .await
            .unwrap()
            .unwrap()
            .manifest;
        let sidecar = load(&store, &manifest).await.unwrap().unwrap();
        assert_eq!(sidecar.directory.fields.len(), 2);
        assert!(sidecar.forward.iter().all(Option::is_some));
        assert!(sidecar.common.iter().all(Option::is_some));
        for (field, column, text) in [("title", 1, "red green 5"), ("body", 2, "blue green wide3")]
        {
            let by_field: Vec<(String, String)> = docs
                .iter()
                .map(|doc| {
                    (
                        doc.0.clone(),
                        if column == 1 { &doc.1 } else { &doc.2 }.clone(),
                    )
                })
                .collect();
            let body = json!({"rank_by": [field, "BM25", text], "top_k": 10,
                "disable_cache": true, "include_attributes": []});
            let request = Query::parse(&body).unwrap();
            let answer = query(&store, &manifest, &sidecar, &request)
                .await
                .unwrap()
                .unwrap();
            check_against_brute_force(&answer, &by_field, text, 10);
        }
    }

    #[tokio::test]
    async fn queries_stay_exact_without_the_resident_table_of_common_terms() {
        let (objects, store, manifest, docs) = compacted("u64", 3_000).await;
        let with = load_with(&store, &manifest, true).await.unwrap().unwrap();
        let without = load_with(&store, &manifest, false).await.unwrap().unwrap();
        assert!(with.common[0].is_some() && without.common[0].is_none());
        for text in ["alpha beta tail3", "gamma tail4", "alpha"] {
            for sidecar in [&with, &without] {
                let answer = run(&store, &manifest, sidecar, text, 10).await;
                check_against_brute_force(&answer, &docs, text, 10);
            }
        }
        // Without the table, the common terms of the candidates come from forward blocks.
        objects.forward_ranges.store(0, Relaxed);
        run(&store, &manifest, &without, "alpha beta tail3", 10).await;
        let forward_reads = objects.forward_ranges.load(Relaxed);
        objects.forward_ranges.store(0, Relaxed);
        run(&store, &manifest, &with, "alpha beta tail3", 10).await;
        assert!(objects.forward_ranges.load(Relaxed) <= forward_reads);
    }

    #[tokio::test]
    async fn compacted_forward_index_resolves_every_term_of_every_document() {
        let (_, store, manifest, docs) = compacted("u64", 60_000).await;
        let sidecar = load(&store, &manifest).await.unwrap().unwrap();
        assert_eq!(sidecar.directory.version, 6);
        let field = &sidecar.directory.fields[0];
        // The dense table and the inline rows of v5 are gone.
        assert!(field.dense.is_empty() && field.dense_big.is_empty());
        let meta = field.forward.as_ref().unwrap();
        assert_eq!(meta.block_docs as usize, crate::forward::BLOCK_DOCS);
        // `alpha`, `beta`, `gamma` and the tail terms are in many documents.
        let common = field.common.as_ref().unwrap();
        assert!(!common.ids.is_empty() && common.ids.len() <= crate::forward::COMMON_TERMS);
        let dict = DictView::new(
            sidecar.dict.as_ref().unwrap(),
            field.dict.as_ref().unwrap(),
            6,
        )
        .unwrap();
        assert!((0..dict.len()).all(|at| dict.get(at).unwrap().2.ext == 0));
        let words = words_by_id(&sidecar, 0);
        assert_eq!(words.len(), meta.terms as usize);
        // Documents are stored in snapshot order, which the ID table resolves.
        let by_id: HashMap<_, _> = docs.iter().cloned().collect();
        for doc in (0..60_000u32).step_by(7).chain([59_999, 15, 16, 17]) {
            let id = sidecar.id(&store, doc, false).await.unwrap();
            let id = crate::compact::id_text(&id).unwrap();
            let (want, len) = frequencies(&by_id[&id]).unwrap();
            let (got_len, got) = forward_record(&store, &sidecar, &words, doc).await;
            assert_eq!((got_len, &got), (len, &want), "doc {doc}");
            // The table of common terms agrees with the text, term by term.
            let table = sidecar.common[0].as_ref().unwrap();
            for (ordinal, &id) in common.ids.iter().enumerate() {
                assert_eq!(
                    table.tf(doc, ordinal),
                    want.get(&words[&id]).copied().unwrap_or(0),
                    "doc {doc} {}",
                    words[&id]
                );
            }
        }
        for text in [
            "alpha",
            "alpha beta",
            "alpha gamma tail3",
            "beta gamma alpha tail4",
            "tail3 tail4",
            "gamma tail5",
        ] {
            for k in [1, 10, 50] {
                let answer = run(&store, &manifest, &sidecar, text, k).await;
                check_against_brute_force(&answer, &docs, text, k);
            }
        }
    }

    #[tokio::test]
    async fn compacted_tiers_hold_the_best_postings_and_queries_stay_exact() {
        let (_, store, manifest, docs) = compacted("u64", 60_000).await;
        let sidecar = load(&store, &manifest).await.unwrap().unwrap();
        assert_eq!(sidecar.directory.version, 6);
        let field = &sidecar.directory.fields[0];
        let dict = DictView::new(
            sidecar.dict.as_ref().unwrap(),
            field.dict.as_ref().unwrap(),
            6,
        )
        .unwrap();
        let (_, alpha) = dict.find("alpha").unwrap().unwrap();
        assert_eq!(
            alpha
                .tier
                .iter()
                .map(|l| l.count as usize)
                .collect::<Vec<_>>(),
            TIER_LEVELS[..2]
        );
        // Every posting outside a level is no better than its tail, and the
        // tail is the best of them: the next impact in descending order.
        let mut impacts: Vec<f64> = docs
            .iter()
            .enumerate()
            .map(|(n, (_, text))| {
                let len = frequencies(text).unwrap().1;
                impact(n as u32 % 5 + 1, len, field.average)
            })
            .collect();
        impacts.sort_unstable_by(|a, b| b.total_cmp(a));
        for level in &alpha.tier {
            assert_eq!(level.tail, impacts[level.count as usize]);
        }
        assert!(alpha
            .tier
            .windows(2)
            .all(|pair| pair[0].tail >= pair[1].tail));
        assert!(alpha.tier.windows(2).all(|pair| pair[0].end < pair[1].end));
        // A term below the size threshold has no tier.
        let (_, tail3) = dict.find("tail3").unwrap().unwrap();
        assert!(tail3.tier.is_empty());

        let store = &store;
        for text in [
            "alpha beta",
            "alpha gamma tail3",
            "beta gamma alpha",
            "alpha",
        ] {
            let answer = run(store, &manifest, &sidecar, text, 10).await;
            check_against_brute_force(&answer, &docs, text, 10);
            assert!(answer.postings_bytes > 0);
        }
    }

    #[tokio::test]
    async fn v2_sidecars_stay_readable_through_the_resident_dictionary() {
        let (objects, store, mut manifest, docs) = compacted("u64", 600).await;
        let key = sidecar_key(&manifest).unwrap().to_owned();
        let mut directory: Directory =
            serde_json::from_slice(&store.require(&key).await.unwrap()).unwrap();
        directory.version = 2;
        // This fixture has one field and uses only the unchanged inline encoding.
        let field = directory.fields.first_mut().unwrap();
        field.forward = None;
        field.common = None;
        let dict = field.dict.as_mut().unwrap();
        let old = store.require(&dict_key(&key)).await.unwrap();
        assert_eq!(dict.entries, 0);
        let mut blob = Vec::new();
        let (entries, remainder) = old[..dict.words as usize].as_chunks::<ENTRY_V6>();
        assert!(remainder.is_empty());
        for entry in entries {
            assert_eq!(&entry[ENTRY..ENTRY_V3], &[0; 4]);
            blob.extend_from_slice(&entry[..ENTRY]);
        }
        let old_words = dict.words as usize;
        dict.words = blob.len() as u64;
        blob.extend_from_slice(&old[old_words..]);
        directory.dict_bytes = blob.len() as u64;
        store.put(&dict_key(&key), blob).await.unwrap();
        let bytes = serde_json::to_vec(&directory).unwrap();
        manifest
            .table
            .as_mut()
            .unwrap()
            .extra
            .get_mut("bm25")
            .unwrap()["bytes"] = json!(bytes.len());
        store.put(&key, bytes).await.unwrap();
        let sidecar = load(&store, &manifest).await.unwrap().unwrap();
        assert!(sidecar.dict.is_some() && sidecar.numbers.is_some());
        let answer = run(&store, &manifest, &sidecar, "alpha beta", 5).await;
        check_against_brute_force(&answer, &docs, "alpha beta", 5);
        assert_eq!(objects.index_ranges.load(Relaxed), 0);
    }

    async fn write_postings(
        store: &ArchiveStore,
        word: &str,
        postings: &[(u32, u32, u16)],
    ) -> (String, Term) {
        let (mut skip, data) =
            crate::bm25_sidecar::encode_test_term(postings.iter().copied(), None);
        let start = skip.len();
        skip.extend(data);
        let end = skip.len();
        skip.push(0); // Match the pack layout used by the range-counting mock.
        let key = format!("test/postings/{word}");
        store.put(&key, skip).await.unwrap();
        (
            key,
            Term {
                word: word.to_owned(),
                skip_bytes: start as u32,
                start: start as u64,
                end: end as u64,
                df: postings.len() as u32,
                max_tf: postings.iter().map(|p| p.1).max().unwrap(),
                min_len: postings.iter().map(|p| p.2).min().unwrap(),
                max_impact: None,
                tier: Vec::new(),
                ext: 0,
                fwd: 0,
            },
        )
    }

    fn brute_postings(rows: u32, avg: f64, lists: &[&[(u32, u32, u16)]]) -> Vec<Hit> {
        let mut scores = vec![0.0; rows as usize];
        for list in lists {
            let idf = weight(rows, list.len() as u32);
            for &(doc, tf, len) in *list {
                scores[doc as usize] += score(tf, len, avg, idf);
            }
        }
        let mut hits = scores
            .into_iter()
            .enumerate()
            .filter(|&(_, score)| score > 0.0)
            .map(|(doc, score)| Hit {
                doc: doc as u32,
                score,
            })
            .collect::<Vec<_>>();
        hits.sort_unstable_by(|a, b| b.cmp(a));
        hits
    }

    #[tokio::test]
    async fn two_phase_matches_brute_force_within_range_budget() {
        let objects = Arc::new(Store::default());
        let store = ArchiveStore::new(objects.clone(), "s3://local/bm25");
        let rows = 1_600_000;
        let avg = 180.0;
        let a: Vec<_> = (0..950_000)
            .map(|doc| {
                (
                    doc,
                    if doc < 10_240 && doc % 173 < 3 { 30 } else { 1 },
                    180 + (doc % 29) as u16,
                )
            })
            .collect();
        let b: Vec<_> = (0..rows)
            .filter(|doc| doc % 2 == 0)
            .map(|doc| {
                (
                    doc,
                    if doc < 10_240 && doc % 179 < 3 { 40 } else { 1 },
                    180 + (doc % 29) as u16,
                )
            })
            .collect();
        let c: Vec<_> = (0..384)
            .map(|i| {
                let doc = if i < 64 { 2 * i } else { i * 1319 };
                let tf = if i < 64 { 50 + i % 13 } else { 1 };
                (doc, tf, 180 + (doc % 29) as u16)
            })
            .collect();
        let lists = [a.as_slice(), b.as_slice(), c.as_slice()];
        let mut lookups = Vec::new();
        for (i, postings) in lists.into_iter().enumerate() {
            lookups.push(write_postings(&store, &i.to_string(), postings).await);
        }
        let full_bytes: usize = lookups
            .iter()
            .map(|(_, term)| {
                let inline_headers = (term.df as usize).div_ceil(BLOCK_DOCS) * SKIP_ENTRY;
                (term.end - term.start) as usize
                    + if term.skip_bytes != 0 {
                        inline_headers
                    } else {
                        0
                    }
            })
            .sum();
        assert!(lookups[..2]
            .iter()
            .all(|(_, term)| term.end - term.start > 2 * 1024 * 1024));
        assert_eq!(lookups[2].1.skip_bytes, 0);

        for indices in [&[2][..], &[0, 1, 2], &[0, 1], &[0]] {
            let expected = brute_postings(
                rows,
                avg,
                &indices.iter().map(|&i| lists[i]).collect::<Vec<_>>(),
            );
            for k in [1, 5, 10, 50] {
                let input = indices.iter().map(|&i| lookups[i].clone()).collect();
                objects.posting_bytes.store(0, Relaxed);
                objects.posting_ranges.store(0, Relaxed);
                let (hits, _, ranges) = two_phase::search(&store, input, rows, avg, k, false)
                    .await
                    .unwrap();
                assert!(hits == expected[..k], "indices {indices:?}, k {k}");
                assert_eq!(ranges, objects.posting_ranges.load(Relaxed));
                if indices == [0, 1, 2] && k == 10 {
                    let fetched = objects.posting_bytes.load(Relaxed);
                    eprintln!("cold BM25: fetched {fetched} of {full_bytes} full-list bytes across {ranges} ranges");
                    assert!(ranges <= 64);
                    assert!(fetched * 20 <= full_bytes, "{fetched} of {full_bytes}");
                }
            }
        }
    }

    #[tokio::test]
    async fn two_phase_scores_sparse_postings_in_large_logical_snapshot() {
        let store = ArchiveStore::new(Arc::new(Store::default()), "s3://local/bm25");
        let rows = 50_000_000;
        let avg = 180.0;
        let high_doc = rows - 1;
        let indexed = (0..LARGE_BLOCK_DOCS as u32 * 128)
            .map(|i| (i * 700, 1, 180))
            .chain([(high_doc, 10, 65)])
            .collect::<Vec<_>>();
        let rare = [(high_doc, 5, 65)];
        let first = write_postings(&store, "indexed", &indexed).await;
        let second = write_postings(&store, "rare", &rare).await;
        assert!(first.1.skip_bytes > 0);
        let (hits, scored, ranges) =
            two_phase::search(&store, vec![first, second], rows, avg, 1, false)
                .await
                .unwrap();
        let expected = score(10, 65, avg, weight(rows, indexed.len() as u32))
            + score(5, 65, avg, weight(rows, 1));
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].doc, high_doc);
        assert_eq!(hits[0].score.to_bits(), expected.to_bits());
        assert_eq!(scored, indexed.len());
        assert_eq!(ranges, 2);
    }

    #[tokio::test]
    async fn medium_indexed_term_fetches_index_and_payload_in_one_range() {
        let objects = Arc::new(Store::default());
        let store = ArchiveStore::new(objects.clone(), "s3://local/bm25");
        let rows = (500 * LARGE_BLOCK_DOCS) as u32;
        let postings: Vec<_> = (0..rows)
            .map(|doc| {
                let block = doc as usize / LARGE_BLOCK_DOCS;
                if block < 80 && (doc as usize).is_multiple_of(LARGE_BLOCK_DOCS) {
                    (doc, 10_000, 60_000)
                } else if block == 80 && doc as usize % LARGE_BLOCK_DOCS < 50 {
                    (doc, 1_000, 180)
                } else {
                    (doc, 1, 180)
                }
            })
            .collect();
        let lookup = write_postings(&store, "large", &postings).await;
        let expected = brute_postings(rows, 180.0, &[&postings]);
        let (hits, _, ranges) = two_phase::search(&store, vec![lookup], rows, 180.0, 50, false)
            .await
            .unwrap();
        assert!(hits == expected[..50]);
        assert_eq!(ranges, 1);
    }

    #[tokio::test]
    async fn huge_single_term_uses_parallel_full_list_chunks_for_ties() {
        let objects = Arc::new(Store::default());
        let store = ArchiveStore::new(objects.clone(), "s3://local/bm25");
        let rows = 1_200_000;
        let postings: Vec<_> = (0..rows).map(|doc| (doc, 1, 180)).collect();
        let lookup = write_postings(&store, "stopword", &postings).await;
        let (hits, _, ranges) = two_phase::search(&store, vec![lookup], rows, 180.0, 10, false)
            .await
            .unwrap();
        assert_eq!(ranges, 3, "one skip index and two payload chunks");
        assert!(hits.iter().map(|hit| hit.doc).eq(0..10));
        assert_eq!(objects.posting_ranges.load(Relaxed), 3);
    }

    #[tokio::test]
    async fn corrupt_v3_skip_indexes_reject_the_query() {
        let objects = Arc::new(Store::default());
        let store = ArchiveStore::new(objects.clone(), "s3://local/bm25");
        let rows = 50_000;
        let postings: Vec<_> = (0..rows).map(|doc| (doc, 1, 180)).collect();
        let (key, term) = write_postings(&store, "large", &postings).await;
        let original = store.require(&key).await.unwrap();
        assert!(term.skip_bytes as usize > SKIP_ENTRY);
        for (offset, value) in [
            (12, 0),                                                // empty payload
            (12, u32::MAX), // first payload overruns the data span
            (SKIP_ENTRY + 12, term.end as u32 - term.start as u32), // cumulative offset overruns
            (SKIP_ENTRY, 0), // second block starts before the first ends
            (4, rows),      // last document does not exist
        ] {
            let mut bytes = original.clone();
            bytes[offset..offset + 4].copy_from_slice(&value.to_le_bytes());
            store.put(&key, bytes).await.unwrap();
            objects.posting_ranges.store(0, Relaxed);
            assert!(matches!(
                two_phase::search(
                    &store,
                    vec![(key.clone(), term.clone())],
                    rows,
                    180.0,
                    10,
                    false
                )
                .await,
                Err(crate::ArchiveError::Corrupt(_))
            ));
            assert_eq!(objects.posting_ranges.load(Relaxed), 1);
        }
        store
            .put(&key, original[..term.start as usize - 1].to_vec())
            .await
            .unwrap();
        assert!(matches!(
            two_phase::search(&store, vec![(key, term)], rows, 180.0, 10, false).await,
            Err(crate::ArchiveError::Corrupt(_))
        ));
    }

    #[tokio::test]
    async fn v1_sidecars_stay_readable_through_pack_indexes() {
        let (objects, store, manifest, docs) = compacted("u64", 600).await;
        let key = sidecar_key(&manifest).unwrap().to_owned();
        let full = store.uri_of(&key);
        let keys = objects.mock.list_keys("").await.unwrap();
        let path = keys.iter().find(|k| full.ends_with(k.as_str())).unwrap();
        let mut directory: Value =
            serde_json::from_slice(&objects.mock.get(path).await.unwrap().unwrap()).unwrap();
        let map = directory.as_object_mut().unwrap();
        for field in map["fields"].as_array_mut().unwrap() {
            field.as_object_mut().unwrap().remove("forward");
            field.as_object_mut().unwrap().remove("common");
        }
        map.insert("version".into(), json!(1));
        map.remove("dict_bytes");
        map.remove("numeric_bytes");
        let bytes = serde_json::to_vec(&directory).unwrap();
        let mut manifest = manifest;
        manifest
            .table
            .as_mut()
            .unwrap()
            .extra
            .get_mut("bm25")
            .unwrap()["bytes"] = json!(bytes.len());
        objects.mock.put(path, bytes).await.unwrap();
        let sidecar = load(&store, &manifest).await.unwrap().unwrap();
        assert!(sidecar.dict.is_none() && sidecar.numbers.is_none());
        let answer = run(&store, &manifest, &sidecar, "alpha beta", 5).await;
        check_against_brute_force(&answer, &docs, "alpha beta", 5);
        assert!(objects.index_ranges.load(Relaxed) > 0);
    }
}
