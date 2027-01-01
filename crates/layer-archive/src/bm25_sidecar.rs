//! Snapshot-scoped BM25 sidecar. The manifest points to a small directory.
//! Posting packs have a sorted term index and contiguous ranges per term.
//! The document table is ordered by the compaction sort key and has separate
//! offset and value regions, so query workers can resolve IDs on demand.
//! V4 stores the maximum TF normalization, calculated at the snapshot's
//! average field length, in the resident dictionary and in large-block indexes.
//! The original extrema remain in the index to validate decoded postings.
//! V5 adds an impact tier to every large term. The tier holds the term's best
//! postings ordered by impact, descending, in blocks of `BLOCK_DOCS` that are
//! sorted by document only inside the block. It is cut into levels of
//! `TIER_LEVELS` postings, so a prefix of the tier is a contiguous range. The
//! tier sits between the skip index and the document-ordered blocks, so that
//! one range returns the skip index and the highest-impact postings together.
//! The dictionary records, for every level, its end offset and the exact best
//! impact of the postings that follow it. That bounds every posting a query
//! has not read, and tells it how far a prefix must reach.
//!
//! V6 answers "how often does this term occur in
//! this document" for any term and any document, without the posting list of
//! the term:
//! - A per-document forward index (`forward`): documents in order, 16 to a
//!   block, one record each (length, then the terms of the document by
//!   ascending id with their frequencies). A dictionary entry carries the id of
//!   its term, assigned in order of first appearance, so the common terms get
//!   the short codes. The offset of every block is resident; one range request
//!   returns the exact frequencies of every query term in a candidate.
//! - A resident table of the densest terms (`common`, at most 16): one nibble
//!   per document and term, with an overflow list for frequencies from 15. The
//!   queries that hold such a term never read its long posting list or a
//!   forward block for it.
//! - No dense forward table and no inline dense rows in the posting packs, which
//!   V5 had and V6 readers still understand: posting packs are what V4 wrote
//!   plus the tiers.
//!
//! V7 retains the V6 dictionary stride and forward index. Each dictionary
//! range now holds only block-max headers (see `blocks`). The forward blocks
//! are the sole exact payload. Small snapshots still use V6, where a short
//! posting list can settle a query without a separate verification read.

pub(crate) mod blocks;

use std::cmp::Reverse;
use std::collections::{BTreeMap, BinaryHeap, HashMap};
use std::ffi::c_void;

use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};

use crate::compact_spill::Spill;
use crate::forward::{common_key, common_plan, CommonBuilder, ForwardWriter};
use crate::schema::{IdType, NamespaceSchema};
use crate::{store::Result, ArchiveError, ArchiveStore};

pub(crate) const BLOCK_DOCS: usize = 128;
pub(crate) const LARGE_BLOCK_DOCS: usize = 512;
// first, last, max_tf, byte_len, min_len, count. Large-block payload
// offsets are cumulative, so 8M postings need only 312,500 index bytes.
pub(crate) const SKIP_ENTRY: usize = 20;
pub(crate) const SKIP_ENTRY_V4: usize = SKIP_ENTRY + 8;
const SMALL_TERM_BYTES: usize = 128 * 1024;
/// Cumulative postings at the end of each level of the impact tier of a large
/// term. Multiples of `BLOCK_DOCS`. A level that would not leave postings
/// outside the tier is not written.
pub(crate) const TIER_LEVELS: [usize; 3] = [4096, 16384, 65536];
/// Tier levels whose postings carry the inline dense frequencies of their
/// documents. The deeper level is the largest and is read least often.
pub(crate) const TIER_EXT_LEVELS: usize = 2;
/// Postings of a term without a tier, the best ones by impact, that carry
/// inline dense frequencies. Bounds the sidecar growth: a row costs about 4
/// bytes for the mask and one byte per dense term the document contains.
#[cfg(test)]
pub(crate) const EXT_POSTINGS: usize = 1024;
/// Terms with fewer postings carry no inline rows: their few documents are
/// completed from the forward table, and the rows would be most of their bytes.
#[cfg(test)]
pub(crate) const EXT_MIN_DF: usize = 32;

/// `EXT_POSTINGS`; replay benchmarks set LAYER_EXT_POSTINGS to measure it.
#[cfg(test)]
pub(crate) fn ext_postings() -> usize {
    if cfg!(test) {
        std::env::var("LAYER_EXT_POSTINGS")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(EXT_POSTINGS)
    } else {
        EXT_POSTINGS
    }
}

/// `EXT_MIN_DF`; replay benchmarks set LAYER_EXT_MIN_DF to measure it.
#[cfg(test)]
fn ext_min_df() -> usize {
    if cfg!(test) {
        std::env::var("LAYER_EXT_MIN_DF")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(EXT_MIN_DF)
    } else {
        EXT_MIN_DF
    }
}

/// A term gets a tier only when its blocks take this many bytes. A query reads
/// a smaller term whole, which costs about the same as a tier and its checks.
/// Unit tests use a smaller threshold so that small fixtures have tiers.
pub(crate) const TIER_MIN_BYTES: usize = if cfg!(test) { 64 * 1024 } else { 512 * 1024 };

/// `TIER_MIN_BYTES`; replay benchmarks set LAYER_TIER_MIN_BYTES=524288 to
/// tier only the terms that production would.
fn tier_min_bytes() -> usize {
    if cfg!(test) {
        std::env::var("LAYER_TIER_MIN_BYTES")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(TIER_MIN_BYTES)
    } else {
        TIER_MIN_BYTES
    }
}

/// The encoded bytes of an impact tier and its levels.
pub(crate) type Tier = (Vec<u8>, Vec<TierLevel>);

/// End of one tier level: its cumulative postings and bytes, and the best
/// impact among the postings after it.
#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub(crate) struct TierLevel {
    pub count: u32,
    pub end: u32,
    pub tail: f64,
}
pub(crate) const ID_BLOCK: usize = 4096;
pub(crate) const SUMMARY: &str = "hevlayer.bm25";
const PACK_TERMS: usize = 4096;
const PACK_BYTES: usize = 8 * 1024 * 1024;
// A term is contiguous in storage. A single term can exceed the pack target,
// but 10M postings fit within this hard ceiling, even with wide frequencies.
pub(crate) const MAX_TERM_BYTES: usize = 128 * 1024 * 1024;

pub(crate) fn corrupt() -> ArchiveError {
    ArchiveError::Corrupt("invalid BM25 sidecar".into())
}

pub(crate) fn fts(spec: &crate::schema::AttributeSpec) -> bool {
    spec.wire_type == "string"
        && spec
            .flags
            .get("full_text_search")
            .is_some_and(|value| value == &Value::Bool(true) || value.is_object())
}

type Frequencies = (BTreeMap<String, u32>, u16);

unsafe extern "C" {
    fn layer_archive_bm25_tokens(
        text: *const u8,
        len: usize,
        context: *mut c_void,
        emit: unsafe extern "C" fn(*mut c_void, *const u8, usize),
    ) -> bool;
}

pub(crate) fn frequencies(text: &str) -> Result<Frequencies> {
    unsafe extern "C" fn emit(context: *mut c_void, term: *const u8, len: usize) {
        // The analyzer calls synchronously with a live stack context and a
        // borrowed UTF-8 span valid only during this callback.
        let (terms, length) = unsafe { &mut *context.cast::<Frequencies>() };
        let bytes = if len == 0 {
            &[]
        } else {
            unsafe { std::slice::from_raw_parts(term, len) }
        };
        if let Ok(term) = std::str::from_utf8(bytes) {
            *terms.entry(term.to_owned()).or_default() += 1;
            *length = length.saturating_add(1);
        }
    }

    let mut output = Frequencies::default();
    let context = (&mut output as *mut Frequencies).cast();
    if unsafe { layer_archive_bm25_tokens(text.as_ptr(), text.len(), context, emit) } {
        Ok(output)
    } else {
        Err(ArchiveError::Store("BM25 analyzer failed".into()))
    }
}

#[derive(Serialize, Deserialize)]
pub(crate) struct Directory {
    pub version: u32,
    pub rows: u32,
    pub id_type: IdType,
    pub ids: Vec<IdBlock>,
    pub fields: Vec<Field>,
    /// v2: size of the `terms` object (term dictionary for every field).
    #[serde(default)]
    pub dict_bytes: u64,
    /// v2 with `IdType::U64`: size of the `ids.u64` object (8 bytes per row).
    #[serde(default)]
    pub numeric_bytes: u64,
}

#[derive(Serialize, Deserialize)]
pub(crate) struct IdBlock {
    pub first: String,
    pub bytes: u64,
}

#[derive(Serialize, Deserialize)]
pub(crate) struct Field {
    pub name: String,
    pub average: f64,
    /// V4 preserves the exact float shared by the scorer and stored impacts.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub average_bits: Option<u64>,
    pub packs: Vec<Pack>,
    #[serde(default)]
    pub dict: Option<Dict>,
    /// The terms of the forward table, densest first. A document row holds
    /// one saturating frequency byte per term, in this order.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub dense: Vec<String>,
    /// Exact frequencies of `(document, dense term, tf)` where tf is at least
    /// 255, the byte that saturates in the forward table.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub dense_big: Vec<(u32, u8, u32)>,
    /// V6: the per-document forward index, which resolves the exact frequency
    /// of any term in a document and replaces the dense table.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub forward: Option<crate::forward::ForwardMeta>,
    /// V6: the exact frequencies of the densest terms in every document,
    /// resident while the sidecar is open.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub common: Option<crate::forward::CommonMeta>,
}

/// Location of one field's section inside the `terms` object: a sorted table
/// of fixed-width entries followed by the concatenated words.
#[derive(Clone, Copy, Serialize, Deserialize)]
pub(crate) struct Dict {
    pub count: u32,
    pub entries: u64,
    pub words: u64,
    pub words_len: u64,
    /// V5: the tier side table, `tier_count` fixed-width records after the
    /// words, sorted by entry index.
    #[serde(default)]
    pub tiers: u64,
    #[serde(default)]
    pub tier_count: u32,
}

#[derive(Serialize, Deserialize)]
pub(crate) struct Pack {
    pub first: String,
    pub bytes: u64,
    pub index: u64,
}

#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct Term {
    pub word: String,
    /// The skip index immediately precedes the data at `start`. Zero is inline.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub skip_bytes: u32,
    pub start: u64,
    pub end: u64,
    pub df: u32,
    pub max_tf: u32,
    pub min_len: u16,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_impact: Option<f64>,
    /// V5: the levels of the impact tier, which sits between the skip index
    /// and the data. Empty when the term has no tier.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tier: Vec<TierLevel>,
    /// V5: bytes of inline dense frequencies. A term without a tier holds
    /// them at the end of `start..end`; a term with a tier holds them inside
    /// its levels. Zero when there are none.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub ext: u32,
    /// V6: the id of the term in the forward index of its field.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub fwd: u32,
}

impl Term {
    /// Bytes of the encoded posting blocks: all of `start..end`, less the
    /// inline rows that end a term without a tier.
    pub(crate) fn block_bytes(&self) -> u64 {
        let ext = if self.tier.is_empty() { self.ext } else { 0 };
        self.end - self.start - u64::from(ext)
    }

    /// Bytes of the whole impact tier.
    pub(crate) fn tier_bytes(&self) -> u32 {
        self.tier.last().map_or(0, |level| level.end)
    }

    /// Bytes that precede the data of the term: skip index and tier.
    pub(crate) fn head_bytes(&self) -> u64 {
        u64::from(self.skip_bytes) + u64::from(self.tier_bytes())
    }

    pub(crate) fn skip_width(&self) -> usize {
        if self.max_impact.is_some() {
            SKIP_ENTRY_V4
        } else {
            SKIP_ENTRY
        }
    }
}

pub(crate) fn impact(tf: u32, len: u16, avg: f64) -> f64 {
    let tf = f64::from(tf);
    let norm = if avg > 0.0 { f64::from(len) / avg } else { 0.0 };
    (2.2 * tf) / (tf + 1.2 * (0.25 + 0.75 * norm))
}

pub(crate) fn read_impact(input: &mut &[u8]) -> Result<f64> {
    let impact = f64::from_bits(u64_at(input)?);
    if impact > 0.0 && impact <= 2.2 {
        Ok(impact)
    } else {
        Err(corrupt())
    }
}

fn is_zero(value: &u32) -> bool {
    *value == 0
}

fn json_bytes(value: &impl Serialize) -> Result<Vec<u8>> {
    serde_json::to_vec(value).map_err(|error| ArchiveError::Store(error.to_string()))
}

/// Group repeated words before sorting. Equal spill keys merge in insertion
/// order, so concatenating their runs preserves increasing document IDs.
/// This avoids sorting, cloning and framing a string per *occurrence* at
/// each level of the external merge. Each run restarts its gap at zero.
#[derive(Default)]
struct Run {
    previous: u32,
    data: Vec<u8>,
}

struct Batches {
    pending: HashMap<(usize, String), Run>,
    bytes: usize,
    limit: usize,
    spill: Spill,
}

impl Batches {
    fn new(budget: usize) -> Result<Self> {
        let limit = (budget / 4).min(8 << 20);
        Ok(Self {
            pending: HashMap::new(),
            bytes: 0,
            limit,
            spill: Spill::new(budget - limit)?,
        })
    }

    fn push(&mut self, field: usize, word: String, doc: u32, tf: u32, len: u16) -> Result<()> {
        let size = size_of::<((usize, String), Run)>() + word.capacity();
        let run = self.pending.entry((field, word)).or_insert_with(|| {
            self.bytes += size;
            Run::default()
        });
        let capacity = run.data.capacity();
        varint(doc - run.previous, &mut run.data);
        varint(tf, &mut run.data);
        varint(u32::from(len), &mut run.data);
        self.bytes += run.data.capacity() - capacity;
        run.previous = doc;
        if self.bytes >= self.limit {
            self.flush()?;
        }
        Ok(())
    }

    fn flush(&mut self) -> Result<()> {
        for ((field, word), run) in self.pending.drain() {
            self.spill.push(format!("{field:010}{word}"), run.data)?;
        }
        self.bytes = 0;
        Ok(())
    }
}

pub(crate) struct Builder {
    batches: Batches,
    directory: Directory,
    sums: Vec<u64>,
    ids: Vec<String>,
    numbers: Vec<u8>,
    dict: Vec<(Vec<u8>, Vec<u8>, Vec<u8>)>,
    forwards: Vec<ForwardWriter>,
    lengths: Vec<Vec<u8>>,
}

impl Builder {
    pub(crate) fn new(schema: &NamespaceSchema, budget: usize) -> Result<Option<Self>> {
        let fields: Vec<_> = schema
            .attributes
            .iter()
            .filter(|(_, spec)| fts(spec))
            .map(|(name, _)| Field {
                name: name.clone(),
                average: 0.0,
                average_bits: None,
                packs: Vec::new(),
                dict: None,
                dense: Vec::new(),
                dense_big: Vec::new(),
                forward: None,
                common: None,
            })
            .collect();
        if fields.is_empty() {
            return Ok(None);
        }
        Ok(Some(Self {
            batches: Batches::new(budget)?,
            sums: vec![0; fields.len()],
            dict: vec![(Vec::new(), Vec::new(), Vec::new()); fields.len()],
            forwards: fields.iter().map(|_| ForwardWriter::new()).collect(),
            lengths: vec![Vec::new(); fields.len()],
            numbers: Vec::new(),
            directory: Directory {
                version: VERSION,
                rows: 0,
                id_type: schema.id_type,
                ids: Vec::new(),
                fields,
                dict_bytes: 0,
                numeric_bytes: 0,
            },
            ids: Vec::with_capacity(ID_BLOCK),
        }))
    }

    pub(crate) async fn add(
        &mut self,
        store: &ArchiveStore,
        key: &str,
        id: &str,
        row: &Map<String, Value>,
    ) -> Result<()> {
        let doc = self.directory.rows;
        self.directory.rows = doc
            .checked_add(1)
            .ok_or_else(|| ArchiveError::Invalid("too many BM25 documents".into()))?;
        for (index, field) in self.directory.fields.iter().enumerate() {
            let (terms, len) = frequencies(
                row.get(&field.name)
                    .and_then(Value::as_str)
                    .unwrap_or_default(),
            )?;
            self.sums[index] += u64::from(len);
            self.lengths[index].extend_from_slice(&len.to_le_bytes());
            self.forwards[index]
                .add(store, key, index, &terms, len)
                .await?;
            for (term, tf) in terms {
                self.batches.push(index, term, doc, tf, len)?;
            }
        }
        self.ids.push(id.to_owned());
        if self.ids.len() == ID_BLOCK {
            self.flush_ids(store, key).await?;
        }
        Ok(())
    }

    async fn flush_ids(&mut self, store: &ArchiveStore, key: &str) -> Result<()> {
        let Some(first) = self.ids.first().cloned() else {
            return Ok(());
        };
        let mut bytes = Vec::new();
        if self.directory.id_type == IdType::U64 {
            for id in self.ids.drain(..) {
                let number: u64 = id.parse().map_err(|_| corrupt())?;
                bytes.extend_from_slice(&number.to_le_bytes());
            }
            self.numbers.extend_from_slice(&bytes);
        } else {
            let mut offset = (self.ids.len() as u64 + 1) * 8;
            bytes.extend_from_slice(&offset.to_le_bytes());
            for id in &self.ids {
                offset += id.len() as u64;
                bytes.extend_from_slice(&offset.to_le_bytes());
            }
            for id in self.ids.drain(..) {
                bytes.extend_from_slice(id.as_bytes());
            }
        }
        let size = bytes.len() as u64;
        create(store, &id_key(key, self.directory.ids.len()), bytes).await?;
        self.directory.ids.push(IdBlock { first, bytes: size });
        Ok(())
    }

    pub(crate) async fn finish(mut self, store: &ArchiveStore, key: &str) -> Result<Value> {
        self.flush_ids(store, key).await?;
        // Below one full 64K impact tier the short V6 paths cost less to
        // open and can avoid the second (forward verification) wave.
        let bmw = self.directory.rows >= MIN_BLOCK_ROWS;
        self.directory.version = if bmw { VERSION } else { 6 };
        for (field, sum) in self.directory.fields.iter_mut().zip(&self.sums) {
            field.average = *sum as f64 / f64::from(self.directory.rows.max(1));
            field.average_bits = Some(field.average.to_bits());
        }
        // The densest terms of every field are known from the document counts
        // of the forward index, and their frequencies fill the table of common
        // terms as their postings stream by.
        let mut commons: Vec<Option<CommonBuilder>> = self
            .forwards
            .iter()
            .map(|writer| {
                if bmw {
                    return None;
                }
                let ids = common_plan(writer.dfs(), self.directory.rows);
                (!ids.is_empty()).then(|| CommonBuilder::new(ids, self.directory.rows))
            })
            .collect();
        self.batches.flush()?;
        self.batches.pending = HashMap::new();
        let mut merge = self.batches.spill.finish()?;
        let mut next = merge.next()?;
        let mut pack = PackWriter {
            bmw,
            ..PackWriter::default()
        };
        let mut field_index = 0;
        while let Some((sort_key, _)) = next.as_ref() {
            let index: usize = sort_key[..10].parse().map_err(|_| corrupt())?;
            let word = sort_key[10..].to_owned();
            let sort_key = sort_key.clone();
            if index != field_index {
                pack.flush(
                    store,
                    key,
                    field_index,
                    &mut self.directory.fields[field_index],
                )
                .await?;
                field_index = index;
            }
            let mut term = Term {
                fwd: self.forwards[field_index].id(&word).ok_or_else(corrupt)?,
                word,
                skip_bytes: 0,
                start: 0,
                end: 0,
                df: 0,
                max_tf: 0,
                min_len: u16::MAX,
                max_impact: Some(0.0),
                tier: Vec::new(),
                ext: 0,
            };
            let avg = self.directory.fields[field_index].average;
            let ordinal = commons[field_index]
                .as_ref()
                .and_then(|common| common.ordinal_of(term.fwd));
            let mut postings = TermWriter {
                average: Some(avg),
                ..TermWriter::default()
            };
            let mut headers = blocks::Writer::default();
            while next
                .as_ref()
                .is_some_and(|(candidate, _)| candidate == &sort_key)
            {
                let (_, payload) = next.take().ok_or_else(corrupt)?;
                let mut payload = payload.as_slice();
                let mut doc = 0u32;
                while !payload.is_empty() {
                    doc = doc
                        .checked_add(read_varint(&mut payload)?)
                        .ok_or_else(corrupt)?;
                    let tf = read_varint(&mut payload)?;
                    let len = u16::try_from(read_varint(&mut payload)?).map_err(|_| corrupt())?;
                    let value = impact(tf, len, avg);
                    term.df += 1;
                    term.max_tf = term.max_tf.max(tf);
                    term.min_len = term.min_len.min(len);
                    term.max_impact = Some(term.max_impact.unwrap_or_default().max(value));
                    if bmw {
                        headers.push(doc, value)?;
                    } else {
                        postings.push((doc, tf, len))?;
                        if let (Some(ordinal), Some(common)) =
                            (ordinal, commons[field_index].as_mut())
                        {
                            common.set(ordinal, doc, tf);
                        }
                    }
                }
                next = merge.next()?;
            }
            let tier = if bmw {
                postings.data = headers.finish(term.max_impact.ok_or_else(corrupt)?)?;
                None
            } else {
                postings.finish()?;
                term.skip_bytes = u32::try_from(postings.skip.len()).map_err(|_| corrupt())?;
                postings.tier(None)?
            };
            if let Some((_, levels)) = &tier {
                term.tier = levels.clone();
            }
            let tier_len = tier.as_ref().map_or(0, |(tier, _)| tier.len());
            let field = &mut self.directory.fields[field_index];
            if pack.bytes.len() + postings.skip.len() + tier_len + postings.data.len() > PACK_BYTES
                || pack.terms.len() == PACK_TERMS
            {
                pack.flush(store, key, field_index, field).await?;
            }
            pack.bytes.append(&mut postings.skip);
            if let Some((mut tier, _)) = tier {
                pack.bytes.append(&mut tier);
            }
            term.start = pack.bytes.len() as u64;
            pack.bytes.append(&mut postings.data);
            term.end = pack.bytes.len() as u64;
            let (entries, words, tiers) = &mut self.dict[field_index];
            push_entry(entries, words, tiers, field.packs.len(), &term)?;
            // Only V6 needs a JSON index. V7 retains the first word to name
            // the pack and rolls over by bytes, even for singleton terms.
            if !bmw || pack.terms.is_empty() {
                pack.terms.push(term);
            }
        }
        pack.flush(
            store,
            key,
            field_index,
            &mut self.directory.fields[field_index],
        )
        .await?;
        if bmw {
            for (index, mut lengths) in self.lengths.into_iter().enumerate() {
                blocks::seal(&mut lengths, self.directory.fields[index].average);
                create(store, &blocks::lengths_key(key, index), lengths).await?;
            }
        }
        // Release each forward writer's vocabulary before assembling the
        // dictionary. The first field's entry buffer doubles as the blob.
        for (index, mut writer) in self.forwards.into_iter().enumerate() {
            self.directory.fields[index].forward = writer.finish(store, key, index).await?;
        }
        for (index, common) in commons.into_iter().enumerate() {
            if let Some(common) = common {
                let (meta, bytes) = common.finish();
                create(store, &common_key(key, index), bytes).await?;
                self.directory.fields[index].common = Some(meta);
            }
        }
        let mut blob = Vec::new();
        for (field, (entries, words, tiers)) in self.directory.fields.iter_mut().zip(self.dict) {
            field.dict = Some(Dict {
                count: u32::try_from(entries.len() / ENTRY_V6).map_err(|_| corrupt())?,
                entries: blob.len() as u64,
                words: (blob.len() + entries.len()) as u64,
                words_len: words.len() as u64,
                tiers: (blob.len() + entries.len() + words.len()) as u64,
                tier_count: u32::try_from(tiers.len() / TIER_RECORD).map_err(|_| corrupt())?,
            });
            if blob.is_empty() {
                blob = entries;
            } else {
                blob.extend(entries);
            }
            blob.extend(words);
            blob.extend(tiers);
        }
        self.directory.dict_bytes = blob.len() as u64;
        create(store, &dict_key(key), blob).await?;
        if self.directory.id_type == IdType::U64 {
            self.directory.numeric_bytes = self.numbers.len() as u64;
            create(store, &numeric_key(key), self.numbers).await?;
        }
        let bytes = json_bytes(&self.directory)?;
        let size = bytes.len();
        create(store, key, bytes).await?;
        Ok(json!({"key": key, "bytes": size}))
    }
}

/// Retain only the initial small-term prefix so it can be repacked at the
/// larger block size if its inline encoding crosses the size threshold.
#[derive(Default)]
struct TermWriter {
    best: Best,
    df: usize,
    prefix: Vec<(u32, u32, u16)>,
    block: Vec<(u32, u32, u16)>,
    data: Vec<u8>,
    skip: Vec<u8>,
    large: bool,
    average: Option<f64>,
    /// Bytes of inline dense rows that `tier` wrote.
    tier_ext: u32,
}

impl TermWriter {
    fn push(&mut self, posting: (u32, u32, u16)) -> Result<()> {
        self.df += 1;
        if !self.large {
            self.prefix.push(posting);
        } else if let Some(average) = self.average {
            self.best.offer(posting, average);
        }
        self.block.push(posting);
        if self.block.len()
            == if self.large {
                LARGE_BLOCK_DOCS
            } else {
                BLOCK_DOCS
            }
        {
            self.flush()?;
        }
        Ok(())
    }

    fn flush(&mut self) -> Result<()> {
        self.write_block()?;
        if !self.large && self.data.len() > SMALL_TERM_BYTES {
            self.large = true;
            self.data.clear();
            let prefix = std::mem::take(&mut self.prefix);
            if let Some(average) = self.average {
                for &posting in &prefix {
                    self.best.offer(posting, average);
                }
            }
            let (chunks, remainder) = prefix.as_chunks::<LARGE_BLOCK_DOCS>();
            for chunk in chunks {
                self.block.extend_from_slice(chunk);
                self.write_block()?;
            }
            self.block.extend_from_slice(remainder);
        }
        Ok(())
    }

    fn finish(&mut self) -> Result<()> {
        self.flush()?;
        // Conversion at the end of the term can leave a partial large block.
        self.write_block()
    }

    /// The impact tier of a large term: its encoded bytes and its levels.
    fn tier(&mut self, dense: Option<&DenseRows<'_>>) -> Result<Option<Tier>> {
        if !self.large || self.average.is_none() || self.data.len() < tier_min_bytes() {
            return Ok(None);
        }
        let average = self.average.unwrap_or_default();
        let df = self.df;
        let (postings, last_tail) = std::mem::take(&mut self.best).finish();
        // Levels end at fixed counts, and only while postings remain after them.
        let ends: Vec<usize> = TIER_LEVELS
            .iter()
            .copied()
            .filter(|&end| end < df && end <= postings.len())
            .collect();
        let mut bytes = Vec::new();
        let mut levels = Vec::new();
        let mut start = 0;
        for (slot, end) in ends.into_iter().enumerate() {
            let mut docs = Vec::new();
            for chunk in postings[start..end].chunks(BLOCK_DOCS) {
                let mut block = chunk.to_vec();
                block.sort_unstable_by_key(|posting| posting.0);
                docs.extend(block.iter().map(|posting| posting.0));
                let (header, payload) = encode_postings(&mut block);
                bytes.extend_from_slice(&header);
                bytes.extend_from_slice(&payload);
            }
            // The inline rows follow the blocks, in the order of their postings.
            if let Some(dense) = dense.filter(|_| slot < TIER_EXT_LEVELS) {
                let before = bytes.len();
                for doc in docs {
                    dense.push_row(doc, &mut bytes);
                }
                self.tier_ext += (bytes.len() - before) as u32;
            }
            let tail = postings
                .get(end)
                .map_or(last_tail, |&(_, tf, len)| impact(tf, len, average));
            levels.push(TierLevel {
                count: end as u32,
                end: u32::try_from(bytes.len()).map_err(|_| corrupt())?,
                tail,
            });
            start = end;
        }
        Ok((!levels.is_empty()).then_some((bytes, levels)))
    }

    /// Append the inline dense rows of a term without a tier after its blocks
    /// and return their length: the best `EXT_POSTINGS` postings by impact,
    /// as `n`, `n` document deltas and `n` rows.
    #[cfg(test)]
    fn finish_ext(&mut self, dense: Option<&DenseRows<'_>>) -> Result<u32> {
        let (Some(dense), Some(average)) = (dense, self.average) else {
            return Ok(0);
        };
        if self.df < ext_min_df() {
            return Ok(0);
        }
        let mut best: Vec<(u32, u32, u16)> = if self.large {
            std::mem::take(&mut self.best).finish().0
        } else {
            self.prefix.clone()
        };
        if best.is_empty() {
            return Ok(0);
        }
        let limit = ext_postings();
        if best.len() > limit {
            best.sort_unstable_by(|a, b| {
                impact(b.1, b.2, average)
                    .total_cmp(&impact(a.1, a.2, average))
                    .then(a.0.cmp(&b.0))
            });
            best.truncate(limit);
        }
        best.sort_unstable_by_key(|posting| posting.0);
        let before = self.data.len();
        varint(best.len() as u32, &mut self.data);
        let mut previous = 0;
        for posting in &best {
            varint(posting.0 - previous, &mut self.data);
            previous = posting.0;
        }
        for posting in &best {
            dense.push_row(posting.0, &mut self.data);
        }
        u32::try_from(self.data.len() - before).map_err(|_| corrupt())
    }

    fn write_block(&mut self) -> Result<()> {
        if !self.block.is_empty() {
            let block_impact = self.average.filter(|_| self.large).map(|average| {
                self.block
                    .iter()
                    .map(|&(_, tf, len)| impact(tf, len, average))
                    .fold(0.0, f64::max)
            });
            let (header, bytes) = encode_postings(&mut self.block);
            if self.large {
                self.skip.extend_from_slice(&header);
                if let Some(block_impact) = block_impact {
                    self.skip.extend_from_slice(&block_impact.to_le_bytes());
                }
            } else {
                self.data.extend_from_slice(&header);
            }
            self.data.extend_from_slice(&bytes);
            if self.data.len() > MAX_TERM_BYTES {
                return Err(ArchiveError::Invalid(
                    "BM25 term exceeds posting pack capacity".into(),
                ));
            }
        }
        Ok(())
    }
}

/// The best postings of one term, kept while its postings stream by in
/// document order. Memory is bounded by `TIER_POSTINGS`.
#[derive(Default)]
struct Best {
    heap: BinaryHeap<Reverse<Ranked>>,
    tail: f64,
}

#[derive(Clone, Copy, PartialEq)]
struct Ranked {
    impact: f64,
    posting: (u32, u32, u16),
}

impl Eq for Ranked {}

impl Ord for Ranked {
    /// Higher impact first; on a tie the smaller document is the better one.
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.impact
            .total_cmp(&other.impact)
            .then_with(|| other.posting.0.cmp(&self.posting.0))
    }
}

impl PartialOrd for Ranked {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Best {
    fn offer(&mut self, posting: (u32, u32, u16), average: f64) {
        let ranked = Ranked {
            impact: impact(posting.1, posting.2, average),
            posting,
        };
        if self.heap.len() < TIER_LEVELS[TIER_LEVELS.len() - 1] {
            self.heap.push(Reverse(ranked));
        } else if let Some(mut worst) = self.heap.peek_mut().filter(|worst| ranked > worst.0) {
            self.tail = self.tail.max(worst.0.impact);
            *worst = Reverse(ranked);
        } else {
            self.tail = self.tail.max(ranked.impact);
        }
    }

    /// The kept postings, best first, and the best impact that was left out.
    fn finish(self) -> (Vec<(u32, u32, u16)>, f64) {
        let postings = self
            .heap
            .into_sorted_vec()
            .into_iter()
            .map(|Reverse(ranked)| ranked.posting)
            .collect();
        (postings, self.tail)
    }
}

/// The skip index and data of a term, without its impact tier.
#[cfg(test)]
pub(crate) fn encode_test_term(
    postings: impl IntoIterator<Item = (u32, u32, u16)>,
    average: Option<f64>,
) -> (Vec<u8>, Vec<u8>) {
    let (skip, _, data, _) = encode_test_term_tiered(postings, average, None);
    (skip, data)
}

/// Like `encode_test_term`, with the impact tier of a large term as
/// `(bytes, levels)`.
#[cfg(test)]
pub(crate) fn encode_test_term_tiered(
    postings: impl IntoIterator<Item = (u32, u32, u16)>,
    average: Option<f64>,
    dense: Option<&DenseRows<'_>>,
) -> (Vec<u8>, Option<Tier>, Vec<u8>, u32) {
    let mut writer = TermWriter {
        average,
        ..TermWriter::default()
    };
    for posting in postings {
        writer.push(posting).unwrap();
    }
    writer.finish().unwrap();
    let tier = writer.tier(dense).unwrap();
    let ext = if tier.is_some() {
        writer.tier_ext
    } else {
        writer.finish_ext(dense).unwrap()
    };
    (writer.skip, tier, writer.data, ext)
}

/// One term laid out as the compactor writes it: skip index, tier and data,
/// followed by a pad byte so that the term never ends the object. Returns the
/// object and the dictionary entry that describes it.
#[cfg(test)]
pub(crate) fn test_term_object(
    word: &str,
    postings: impl IntoIterator<Item = (u32, u32, u16)>,
    average: f64,
) -> (Vec<u8>, Term) {
    test_term_object_dense(word, postings, average, None)
}

/// As `test_term_object`, with the inline dense rows of a field.
#[cfg(test)]
pub(crate) fn test_term_object_dense(
    word: &str,
    postings: impl IntoIterator<Item = (u32, u32, u16)>,
    average: f64,
    dense: Option<&DenseRows<'_>>,
) -> (Vec<u8>, Term) {
    let postings: Vec<_> = postings.into_iter().collect();
    let (mut object, tier, data, ext) =
        encode_test_term_tiered(postings.iter().copied(), Some(average), dense);
    let skip_bytes = object.len() as u32;
    let mut term = Term {
        word: word.to_owned(),
        skip_bytes,
        start: 0,
        end: 0,
        df: postings.len() as u32,
        max_tf: postings.iter().map(|p| p.1).max().unwrap_or(1),
        min_len: postings.iter().map(|p| p.2).min().unwrap_or(1),
        max_impact: postings
            .iter()
            .map(|p| impact(p.1, p.2, average))
            .reduce(f64::max),
        tier: Vec::new(),
        ext,
        fwd: 0,
    };
    if let Some((tier, levels)) = tier {
        term.tier = levels;
        object.extend(tier);
    }
    term.start = object.len() as u64;
    object.extend(data);
    term.end = object.len() as u64;
    object.push(0);
    (object, term)
}

#[derive(Default)]
struct PackWriter {
    bmw: bool,
    bytes: Vec<u8>,
    terms: Vec<Term>,
}

impl PackWriter {
    async fn flush(
        &mut self,
        store: &ArchiveStore,
        root: &str,
        index: usize,
        field: &mut Field,
    ) -> Result<()> {
        let Some(first) = self.terms.first().map(|term| term.word.clone()) else {
            return Ok(());
        };
        let offset = self.bytes.len() as u64;
        // V7 addresses every header through the resident dictionary.
        // Only the legacy formats have a redundant JSON pack index.
        if !self.bmw {
            self.bytes.extend(json_bytes(&self.terms)?);
        }
        let bytes = std::mem::take(&mut self.bytes);
        let size = bytes.len() as u64;
        create(store, &pack_key(root, index, field.packs.len()), bytes).await?;
        field.packs.push(Pack {
            first,
            bytes: size,
            index: offset,
        });
        self.terms.clear();
        Ok(())
    }
}

async fn create(store: &ArchiveStore, key: &str, bytes: Vec<u8>) -> Result<()> {
    if !store.create(key, bytes).await? {
        return Err(ArchiveError::Conflict(format!(
            "BM25 object {key} already exists"
        )));
    }
    Ok(())
}

/// Width of one dictionary entry: word offset, word length, pack, start, end,
/// df, max_tf, min_len.
pub(crate) const ENTRY: usize = 4 + 4 + 4 + 8 + 8 + 4 + 4 + 2;

pub(crate) const ENTRY_V3: usize = ENTRY + 4;
pub(crate) const ENTRY_V4: usize = ENTRY_V3 + 8;
/// V5 adds the byte length of the inline dense frequencies of a term. The
/// impact tiers of the few large terms live in a side table, so that every
/// other term pays nothing for them.
pub(crate) const ENTRY_V5: usize = ENTRY_V4 + 4;
/// V6 adds the id of the term in the forward index of its field, and drops
/// the inline dense frequencies, so that `ext` is always zero.
pub(crate) const ENTRY_V6: usize = ENTRY_V5 + 4;
/// V7 uses V6 entries with a range of headers and no tiers or inline rows.
pub(crate) const VERSION: u32 = 7;
pub(crate) const MIN_BLOCK_ROWS: u32 = 1 << 16;
/// One record of the tier side table: the entry index, then `TIER_LEVELS`
/// slots of end offset and tail impact. A slot with end 0 is absent; the
/// postings of a slot are fixed by `TIER_LEVELS`.
pub(crate) const TIER_RECORD: usize = 4 + TIER_LEVELS.len() * (4 + 8);

fn push_entry(
    entries: &mut Vec<u8>,
    words: &mut Vec<u8>,
    tiers: &mut Vec<u8>,
    pack: usize,
    term: &Term,
) -> Result<()> {
    if !term.tier.is_empty() {
        let index = u32::try_from(entries.len() / ENTRY_V6).map_err(|_| corrupt())?;
        tiers.extend_from_slice(&index.to_le_bytes());
        for slot in 0..TIER_LEVELS.len() {
            let (end, tail) = term
                .tier
                .get(slot)
                .map_or((0, 0.0), |level| (level.end, level.tail));
            tiers.extend_from_slice(&end.to_le_bytes());
            tiers.extend_from_slice(&tail.to_le_bytes());
        }
    }
    let offset = u32::try_from(words.len()).map_err(|_| corrupt())?;
    let len = u32::try_from(term.word.len()).map_err(|_| corrupt())?;
    entries.extend_from_slice(&offset.to_le_bytes());
    entries.extend_from_slice(&len.to_le_bytes());
    entries.extend_from_slice(&u32::try_from(pack).map_err(|_| corrupt())?.to_le_bytes());
    entries.extend_from_slice(&term.start.to_le_bytes());
    entries.extend_from_slice(&term.end.to_le_bytes());
    entries.extend_from_slice(&term.df.to_le_bytes());
    entries.extend_from_slice(&term.max_tf.to_le_bytes());
    entries.extend_from_slice(&term.min_len.to_le_bytes());
    entries.extend_from_slice(&term.skip_bytes.to_le_bytes());
    entries.extend_from_slice(&term.max_impact.ok_or_else(corrupt)?.to_le_bytes());
    entries.extend_from_slice(&term.ext.to_le_bytes());
    entries.extend_from_slice(&term.fwd.to_le_bytes());
    words.extend_from_slice(term.word.as_bytes());
    Ok(())
}

pub(crate) fn dict_key(root: &str) -> String {
    format!("{root}/terms")
}

pub(crate) fn numeric_key(root: &str) -> String {
    format!("{root}/ids.u64")
}

pub(crate) const DENSE_TERMS: usize = 32;
pub(crate) const DENSE_CHUNK: usize = 1 << 20;
pub(crate) fn fwd_key(root: &str, field: usize, chunk: usize) -> String {
    format!("{root}/fwd/{field}/{chunk}")
}

/// Frequency columns of the dense terms of one field, one byte per document
/// each, with the frequencies that saturate the byte.
pub(crate) struct DenseRows<'a> {
    pub columns: Vec<&'a [u8]>,
    pub big: &'a [(u32, u8, u32)],
}

impl DenseRows<'_> {
    /// The inline row of one document: a mask of the dense terms it contains,
    /// two bits per contained term (the frequency 1 to 3, or 0 for "4 or
    /// more"), then a varint of `tf - 4` for each of the latter.
    fn push_row(&self, doc: u32, out: &mut Vec<u8>) {
        let mut mask = 0u32;
        let mut codes: Vec<u8> = Vec::with_capacity(self.columns.len());
        let mut large: Vec<u32> = Vec::new();
        for (ordinal, column) in self.columns.iter().enumerate() {
            let mut tf = u32::from(column[doc as usize]);
            if tf == 255 {
                let at = self
                    .big
                    .partition_point(|&(d, o, _)| (d, usize::from(o)) < (doc, ordinal));
                tf = self
                    .big
                    .get(at)
                    .filter(|&&(d, o, _)| (d, usize::from(o)) == (doc, ordinal))
                    .map_or(255, |&(_, _, tf)| tf);
            }
            if tf > 0 {
                mask |= 1 << ordinal;
                if tf <= 3 {
                    codes.push(tf as u8);
                } else {
                    codes.push(0);
                    large.push(tf - 4);
                }
            }
        }
        out.extend_from_slice(&mask.to_le_bytes());
        for chunk in codes.chunks(4) {
            let mut byte = 0u8;
            for (slot, &code) in chunk.iter().enumerate() {
                byte |= code << (2 * slot);
            }
            out.push(byte);
        }
        for tf in large {
            varint(tf, out);
        }
    }
}

/// One inline dense frequency: `(document, length, dense ordinal, tf)`. Every
/// row is preceded by `(document, length, u8::MAX, 0)`, which marks a document
/// whose dense frequencies are all known.
pub(crate) type InlineTf = (u32, u16, u8, u32);

/// Decode the inline rows of `docs`, in order, into `out`. Every row of the
/// input must be consumed exactly, and only ordinals below `width` may occur.
pub(crate) fn read_rows(
    input: &mut &[u8],
    docs: &[(u32, u16)],
    width: usize,
    out: &mut Vec<InlineTf>,
) -> Result<()> {
    for &(doc, len) in docs {
        // A row without any dense term still resolves its document.
        out.push((doc, len, u8::MAX, 0));
        let mask = u32_at(input)?;
        if width < 32 && mask >> width != 0 {
            return Err(corrupt());
        }
        let present = mask.count_ones() as usize;
        let codes = take(input, present.div_ceil(4))?;
        let start = out.len();
        let mut ordinals = (0..32u8).filter(|ordinal| mask >> ordinal & 1 == 1);
        for slot in 0..present {
            let ordinal = ordinals.next().ok_or_else(corrupt)?;
            let tf = u32::from(codes[slot / 4] >> (2 * (slot % 4)) & 3);
            out.push((doc, len, ordinal, tf));
        }
        for entry in &mut out[start..] {
            if entry.3 == 0 {
                let extra = read_varint(input)?;
                entry.3 = extra.checked_add(4).ok_or_else(corrupt)?;
            }
        }
    }
    Ok(())
}

pub(crate) fn id_key(root: &str, block: usize) -> String {
    format!("{root}/ids/{block}")
}

pub(crate) fn pack_key(root: &str, field: usize, pack: usize) -> String {
    format!("{root}/postings/{field}/{pack}")
}

#[cfg(test)]
pub(crate) fn encode_block(block: &mut Vec<(u32, u32, u16)>, out: &mut Vec<u8>) {
    let (header, bytes) = encode_postings(block);
    out.extend_from_slice(&header);
    out.extend_from_slice(&bytes);
}

fn encode_postings(block: &mut Vec<(u32, u32, u16)>) -> ([u8; SKIP_ENTRY], Vec<u8>) {
    let first = block[0].0;
    let last = block[block.len() - 1].0;
    let max_tf = block.iter().map(|p| p.1).max().unwrap_or_default();
    let min_len = block.iter().map(|p| p.2).min().unwrap_or_default();
    let count = block.len() as u16;
    let mut encoded = Vec::new();
    let mut previous = first;
    for (doc, tf, len) in block.drain(..) {
        varint(doc - previous, &mut encoded);
        varint(tf, &mut encoded);
        varint(u32::from(len), &mut encoded);
        previous = doc;
    }
    let mut header = [0; SKIP_ENTRY];
    for (slot, value) in header[..16].as_chunks_mut::<4>().0.iter_mut().zip([
        first,
        last,
        max_tf,
        encoded.len() as u32,
    ]) {
        slot.copy_from_slice(&value.to_le_bytes());
    }
    header[16..18].copy_from_slice(&min_len.to_le_bytes());
    header[18..20].copy_from_slice(&count.to_le_bytes());
    (header, encoded)
}

fn varint(mut value: u32, out: &mut Vec<u8>) {
    while value >= 128 {
        out.push(value as u8 | 128);
        value >>= 7;
    }
    out.push(value as u8);
}

pub(crate) fn take<'a>(input: &mut &'a [u8], len: usize) -> Result<&'a [u8]> {
    let (head, tail) = input.split_at_checked(len).ok_or_else(corrupt)?;
    *input = tail;
    Ok(head)
}

pub(crate) fn u32_at(input: &mut &[u8]) -> Result<u32> {
    Ok(u32::from_le_bytes(
        take(input, 4)?.try_into().map_err(|_| corrupt())?,
    ))
}

pub(crate) fn u16_at(input: &mut &[u8]) -> Result<u16> {
    Ok(u16::from_le_bytes(
        take(input, 2)?.try_into().map_err(|_| corrupt())?,
    ))
}

pub(crate) fn u64_at(input: &mut &[u8]) -> Result<u64> {
    Ok(u64::from_le_bytes(
        take(input, 8)?.try_into().map_err(|_| corrupt())?,
    ))
}

pub(crate) fn read_varint(input: &mut &[u8]) -> Result<u32> {
    let mut value = 0;
    for shift in (0..=28).step_by(7) {
        let byte = take(input, 1)?[0];
        if shift == 28 && byte > 15 {
            return Err(corrupt());
        }
        value |= u32::from(byte & 127) << shift;
        if byte < 128 {
            return Ok(value);
        }
    }
    Err(corrupt())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn v4_skip_entries_store_the_best_document_impact_not_independent_extrema() {
        let average = 50.0;
        let largest_tf = (40, 60_000);
        let shortest = (1, 5);
        let postings = (0..100_000).map(|doc| {
            let (tf, len) = if doc % 2 == 0 { largest_tf } else { shortest };
            (doc, tf, len)
        });
        let (skip, _) = encode_test_term(postings, Some(average));
        let exact = impact(largest_tf.0, largest_tf.1, average)
            .max(impact(shortest.0, shortest.1, average));
        assert!(exact < impact(largest_tf.0, shortest.1, average));
        assert_eq!(
            skip.len(),
            100_000_usize.div_ceil(LARGE_BLOCK_DOCS) * SKIP_ENTRY_V4
        );
        for entry in skip.as_chunks::<SKIP_ENTRY_V4>().0 {
            assert_eq!(read_impact(&mut &entry[SKIP_ENTRY..]).unwrap(), exact);
        }
    }

    #[test]
    fn large_terms_get_an_impact_tier_of_the_best_postings() {
        let average = 50.0;
        // Documents differ in length, and a few repeat the term.
        let posting = |doc: u32| {
            let len = 5 + (doc * 7919 % 180) as u16;
            let tf =
                1 + u32::from(doc.is_multiple_of(97)) * 3 + u32::from(doc.is_multiple_of(1009)) * 5;
            (doc, tf.min(u32::from(len)), len)
        };
        let postings: Vec<_> = (0..300_000).map(posting).collect();
        let (skip, tier, data, _) =
            encode_test_term_tiered(postings.iter().copied(), Some(average), None);
        assert!(data.len() >= TIER_MIN_BYTES);
        let (bytes, levels) = tier.unwrap();
        assert_eq!(
            levels.iter().map(|l| l.count as usize).collect::<Vec<_>>(),
            TIER_LEVELS
        );
        assert_eq!(levels.last().unwrap().end as usize, bytes.len());
        assert_eq!(
            skip.len(),
            postings.len().div_ceil(LARGE_BLOCK_DOCS) * SKIP_ENTRY_V4
        );

        // The first N decoded postings of the tier are the N best, whatever
        // order they have inside their blocks, and the tail bounds the rest.
        let mut best = postings.clone();
        best.sort_by(|a, b| {
            impact(b.1, b.2, average)
                .total_cmp(&impact(a.1, a.2, average))
                .then(a.0.cmp(&b.0))
        });
        let mut input = bytes.as_slice();
        let mut decoded = Vec::new();
        let mut at = 0;
        let mut all = Vec::new();
        for level in &levels {
            let mut seen = Vec::new();
            while at < level.count as usize {
                let (first, last, count, len) = {
                    let mut head = &input[..SKIP_ENTRY];
                    let first = u32_at(&mut head).unwrap();
                    let last = u32_at(&mut head).unwrap();
                    let _max_tf = u32_at(&mut head).unwrap();
                    let len = u32_at(&mut head).unwrap() as usize;
                    let _min_len = u16_at(&mut head).unwrap();
                    (first, last, u16_at(&mut head).unwrap(), len)
                };
                let body = &input[SKIP_ENTRY..SKIP_ENTRY + len];
                let mut cursor = body;
                let mut doc = first;
                decoded.clear();
                for i in 0..count {
                    let delta = read_varint(&mut cursor).unwrap();
                    let tf = read_varint(&mut cursor).unwrap();
                    let len = read_varint(&mut cursor).unwrap() as u16;
                    assert_eq!(i == 0, delta == 0);
                    doc += delta;
                    decoded.push((doc, tf, len));
                }
                assert_eq!(doc, last);
                seen.extend(decoded.iter().copied());
                input = &input[SKIP_ENTRY + len..];
                at += usize::from(count);
            }
            all.extend(seen.iter().copied());
            let mut want = best[..level.count as usize].to_vec();
            want.sort_unstable();
            let mut have = all.clone();
            have.sort_unstable();
            assert!(have == want, "level of {} postings", level.count);
            let worst = seen
                .iter()
                .map(|p| impact(p.1, p.2, average))
                .fold(f64::INFINITY, f64::min);
            assert!(worst >= level.tail);
            assert_eq!(
                level.tail,
                impact(
                    best[level.count as usize].1,
                    best[level.count as usize].2,
                    average
                )
            );
        }
        assert!(input.is_empty());
    }

    #[test]
    fn small_terms_have_no_tier() {
        let postings = (0..20_000).map(|doc| (doc, 1, 20));
        let (_, tier, _, _) = encode_test_term_tiered(postings, Some(50.0), None);
        assert!(tier.is_none());
    }

    type DenseFixture = (Vec<Vec<u8>>, Vec<(u32, u8, u32)>);

    /// Dense columns for three terms over 600 documents: one that every
    /// document has with a varying frequency, one in every third document, and
    /// one that saturates the table byte in a single document.
    fn dense_fixture() -> DenseFixture {
        let columns = vec![
            (0..600u32).map(|d| (d % 7 + 1) as u8).collect::<Vec<_>>(),
            (0..600u32)
                .map(|d| if d % 3 == 0 { 1 + (d % 4) as u8 } else { 0 })
                .collect(),
            (0..600u32)
                .map(|d| if d == 500 { 255 } else { 0 })
                .collect(),
        ];
        (columns, vec![(500, 2, 912)])
    }

    #[test]
    fn inline_rows_round_trip_every_frequency_class() {
        let (columns, big) = dense_fixture();
        let rows = DenseRows {
            columns: columns.iter().map(Vec::as_slice).collect(),
            big: &big,
        };
        let mut bytes = Vec::new();
        let docs: Vec<(u32, u16)> = (0..600u32).map(|d| (d, d as u16 + 1)).collect();
        for &(doc, _) in &docs {
            rows.push_row(doc, &mut bytes);
        }
        let mut input = bytes.as_slice();
        let mut decoded = Vec::new();
        read_rows(&mut input, &docs, 3, &mut decoded).unwrap();
        assert!(input.is_empty());
        for &(doc, len) in &docs {
            let mut resolved = false;
            let mut seen = [0u32; 3];
            for &(_, l, ordinal, tf) in decoded.iter().filter(|e| e.0 == doc) {
                assert_eq!(l, len);
                if ordinal == u8::MAX {
                    resolved = true;
                } else {
                    seen[usize::from(ordinal)] = tf;
                }
            }
            assert!(resolved, "document {doc} is marked as resolved");
            let want = |ordinal: usize| {
                let tf = u32::from(columns[ordinal][doc as usize]);
                if tf == 255 {
                    912
                } else {
                    tf
                }
            };
            assert_eq!(seen, [want(0), want(1), want(2)], "doc {doc}");
        }
        // Frequencies from 4 up cost an escape varint; 1 to 3 do not.
        let (mut small, mut large) = (Vec::new(), Vec::new());
        rows.push_row(0, &mut small);
        rows.push_row(500, &mut large);
        assert_eq!(small.len(), 4 + 1);
        assert!(large.len() > 4 + 1);
    }

    #[test]
    fn inline_rows_reject_ordinals_outside_the_dense_table_and_short_input() {
        let (columns, big) = dense_fixture();
        let rows = DenseRows {
            columns: columns.iter().map(Vec::as_slice).collect(),
            big: &big,
        };
        let mut bytes = Vec::new();
        // Document 500 has all three dense terms, but a field has only two.
        rows.push_row(500, &mut bytes);
        let mut out = Vec::new();
        assert!(read_rows(&mut bytes.as_slice(), &[(500, 4)], 2, &mut out).is_err());
        assert!(read_rows(&mut &bytes[..bytes.len() - 1], &[(500, 4)], 3, &mut out).is_err());
        assert!(read_rows(&mut bytes.as_slice(), &[(500, 4)], 3, &mut out).is_ok());
    }

    #[test]
    fn terms_without_a_tier_keep_inline_rows_for_their_best_postings() {
        let (columns, big) = dense_fixture();
        let rows = DenseRows {
            columns: columns.iter().map(Vec::as_slice).collect(),
            big: &big,
        };
        let postings: Vec<(u32, u32, u16)> = (0..600u32)
            .map(|d| (d, d % 5 + 1, 10 + (d % 40) as u16))
            .collect();
        let (object, term) =
            test_term_object_dense("w", postings.iter().copied(), 30.0, Some(&rows));
        assert!(term.ext > 0 && term.tier.is_empty());
        let (_, plain) = test_term_object("w", postings.iter().copied(), 30.0);
        assert_eq!(plain.ext, 0);
        // The rows follow the blocks, and the blocks are unchanged.
        assert_eq!(term.block_bytes(), plain.end - plain.start);
        let (blocks, _) = object.split_at((term.start + term.block_bytes()) as usize);
        let (plain_object, _) = test_term_object("w", postings.iter().copied(), 30.0);
        assert_eq!(&plain_object[..blocks.len()], blocks);
    }

    #[test]
    fn inline_rows_cover_exactly_the_best_postings_of_a_long_term() {
        let columns = [vec![1u8; 5000]];
        let rows = DenseRows {
            columns: columns.iter().map(Vec::as_slice).collect(),
            big: &[],
        };
        let average = 30.0;
        let postings: Vec<(u32, u32, u16)> = (0..5000u32)
            .map(|d| (d, d * 7 % 11 + 1, 5 + (d * 13 % 90) as u16))
            .collect();
        let (object, term) =
            test_term_object_dense("w", postings.iter().copied(), average, Some(&rows));
        let mut best = postings.clone();
        best.sort_unstable_by(|a, b| {
            impact(b.1, b.2, average)
                .total_cmp(&impact(a.1, a.2, average))
                .then(a.0.cmp(&b.0))
        });
        best.truncate(EXT_POSTINGS);
        best.sort_unstable_by_key(|p| p.0);
        let mut input = &object[(term.start + term.block_bytes()) as usize..object.len() - 1];
        assert_eq!(input.len(), term.ext as usize);
        let count = read_varint(&mut input).unwrap() as usize;
        assert_eq!(count, EXT_POSTINGS);
        let mut doc = 0;
        for want in &best {
            doc += read_varint(&mut input).unwrap();
            assert_eq!(doc, want.0);
        }
        let docs: Vec<_> = best.iter().map(|p| (p.0, p.2)).collect();
        let mut decoded = Vec::new();
        read_rows(&mut input, &docs, 1, &mut decoded).unwrap();
        assert!(input.is_empty());
        assert_eq!(decoded.len(), 2 * EXT_POSTINGS);
    }

    #[test]
    fn analyzer_keeps_one_character_terms_and_matches_luxir_default_chain() {
        let (terms, length) = frequencies("X x CAFÉ cafe Straße STRASSE Aging").unwrap();
        assert_eq!(length, 7);
        assert_eq!(
            terms,
            BTreeMap::from([
                ("age".into(), 1),
                ("cafe".into(), 2),
                ("strasse".into(), 2),
                ("x".into(), 2),
            ])
        );
    }
}
