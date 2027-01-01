//! The per-document forward index of BM25 sidecar v6.
//!
//! A posting list answers "which documents contain this term". The forward
//! index answers the inverse question for one document: the exact frequency of
//! every term in it. A cold query uses it to finish the exact score of a
//! candidate document with one small range request, whatever the terms are,
//! instead of reading the long posting lists of the common terms.
//!
//! Documents are stored in order, `block_docs` of them to a block. A document
//! is one record: its length, the number of its distinct terms, and the terms
//! by ascending term id. Term ids are assigned in order of first appearance
//! while the compactor adds the documents, so the common terms, which appear
//! in the first documents, get the small ids and the shortest codes. The
//! dictionary entry of a term carries its id.
//!
//! Each term takes one varint of `gap << 2 | code`, where `gap` is the
//! distance from the previous id (the first id itself) and `code` is `tf - 1`
//! for the frequencies 1 to 3, or 3 for "4 or more", which a second varint
//! of `tf - 4` follows. The blocks are concatenated into objects of about
//! `OBJECT_BYTES`. The start offset of every block is resident for the
//! lifetime of the sidecar (4 bytes for each `block_docs` documents), so one
//! range request covers the blocks of one candidate, or of many candidates
//! that are close together.
use std::collections::{BTreeMap, HashMap};
use std::ops::Range;

use serde::{Deserialize, Serialize};

use crate::bm25_sidecar::{corrupt, fwd_key, take};
use crate::store::Result;
use crate::{ArchiveError, ArchiveStore};

/// Documents in one block, and so the granularity of a forward read.
pub(crate) const BLOCK_DOCS: usize = 16;
/// An object is closed once it holds at least this many bytes. Offsets within
/// an object are 32 bits, and a block of 16 documents of at most 65,535 terms
/// each stays far below the remainder.
const OBJECT_BYTES: usize = 32 * 1024 * 1024;
/// Largest object a reader accepts: offsets must fit 32 bits.
const MAX_OBJECT_BYTES: u64 = 3 << 30;

/// Where the forward index of one field lives, recorded in the directory.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub(crate) struct ForwardMeta {
    pub block_docs: u32,
    /// Blocks held by every object, in order.
    pub objects: Vec<u32>,
    /// Distinct terms of the field: every term id is below this.
    pub terms: u32,
    /// Total bytes of the forward objects.
    pub bytes: u64,
    /// Bytes of the resident offset table.
    pub index_bytes: u64,
}

pub(crate) fn index_key(root: &str, field: usize) -> String {
    format!("{root}/fwd/{field}/index")
}

pub(crate) fn object_key(root: &str, field: usize, object: usize) -> String {
    fwd_key(root, field, object)
}

pub(crate) fn varint64(mut value: u64, out: &mut Vec<u8>) {
    while value >= 128 {
        out.push(value as u8 | 128);
        value >>= 7;
    }
    out.push(value as u8);
}

pub(crate) fn read_varint64(input: &mut &[u8]) -> Result<u64> {
    let mut value = 0u64;
    for shift in (0..=63).step_by(7) {
        let byte = take(input, 1)?[0];
        if shift == 63 && byte > 1 {
            return Err(corrupt());
        }
        value |= u64::from(byte & 127) << shift;
        if byte < 128 {
            return Ok(value);
        }
    }
    Err(corrupt())
}

/// Encode one document: its length and the `(term id, tf)` pairs, which must
/// be sorted by id and free of repeats.
pub(crate) fn encode_record(len: u16, terms: &[(u32, u32)], out: &mut Vec<u8>) {
    varint64(u64::from(len), out);
    varint64(terms.len() as u64, out);
    let mut previous: Option<u32> = None;
    for &(id, tf) in terms {
        debug_assert!(tf > 0 && previous.is_none_or(|p| p < id));
        let gap = u64::from(id - previous.map_or(0, |p| p + 1));
        previous = Some(id);
        let code = u64::from((tf - 1).min(3));
        varint64(gap << 2 | code, out);
        if tf > 3 {
            varint64(u64::from(tf - 4), out);
        }
    }
}

/// Decode one record into `out`, which is cleared first. Every term id must
/// be below `terms`. Returns the document length.
pub(crate) fn decode_record(
    input: &mut &[u8],
    terms: u32,
    out: &mut Vec<(u32, u32)>,
) -> Result<u16> {
    out.clear();
    let len = u16::try_from(read_varint64(input)?).map_err(|_| corrupt())?;
    let count = read_varint64(input)?;
    // Every term takes at least one byte.
    if count > input.len() as u64 {
        return Err(corrupt());
    }
    let mut next = 0u64;
    for _ in 0..count {
        let word = read_varint64(input)?;
        let id = next.checked_add(word >> 2).ok_or_else(corrupt)?;
        if id >= u64::from(terms) {
            return Err(corrupt());
        }
        let tf = match word & 3 {
            3 => read_varint64(input)?
                .checked_add(4)
                .and_then(|tf| u32::try_from(tf).ok())
                .ok_or_else(corrupt)?,
            code => code as u32 + 1,
        };
        out.push((id as u32, tf));
        next = id + 1;
    }
    Ok(len)
}

/// Visit every document of a block in order. `first` is the document number
/// of the first record and `count` the number of records, which the bytes
/// must hold exactly.
pub(crate) fn decode_block(
    mut input: &[u8],
    first: u32,
    count: usize,
    terms: u32,
    mut visit: impl FnMut(u32, u16, &[(u32, u32)]) -> Result<()>,
) -> Result<()> {
    let mut entries = Vec::new();
    for at in 0..count {
        let len = decode_record(&mut input, terms, &mut entries)?;
        visit(first + at as u32, len, &entries)?;
    }
    if input.is_empty() {
        Ok(())
    } else {
        Err(corrupt())
    }
}

/// Resident offsets of the blocks of one field's forward index.
pub(crate) struct ForwardIndex {
    block_docs: u32,
    rows: u32,
    terms: u32,
    /// First block of every object, and the total number of blocks last.
    first: Vec<u32>,
    /// For every object, the start of each of its blocks and then its length.
    offsets: Vec<u32>,
}

impl ForwardIndex {
    pub(crate) fn parse(meta: &ForwardMeta, rows: u32, bytes: &[u8]) -> Result<Self> {
        let block_docs = meta.block_docs;
        if block_docs == 0 || block_docs > 4096 {
            return Err(corrupt());
        }
        let blocks = rows.div_ceil(block_docs);
        let mut first = Vec::with_capacity(meta.objects.len() + 1);
        let mut total = 0u32;
        for &count in &meta.objects {
            if count == 0 {
                return Err(corrupt());
            }
            first.push(total);
            total = total.checked_add(count).ok_or_else(corrupt)?;
        }
        first.push(total);
        let entries = u64::from(total) + meta.objects.len() as u64;
        if total != blocks
            || bytes.len() as u64 != meta.index_bytes
            || meta.index_bytes != entries * 4
            || (rows > 0 && meta.terms == 0)
        {
            return Err(corrupt());
        }
        let offsets: Vec<u32> = bytes
            .as_chunks::<4>()
            .0
            .iter()
            .map(|word| u32::from_le_bytes(*word))
            .collect();
        let mut at = 0usize;
        let mut sum = 0u64;
        for &count in &meta.objects {
            let object = &offsets[at..at + count as usize + 1];
            at += count as usize + 1;
            if object[0] != 0
                || object.windows(2).any(|pair| pair[0] >= pair[1])
                || u64::from(object[object.len() - 1]) > MAX_OBJECT_BYTES
            {
                return Err(corrupt());
            }
            sum += u64::from(object[object.len() - 1]);
        }
        if sum != meta.bytes {
            return Err(corrupt());
        }
        Ok(Self {
            block_docs,
            rows,
            terms: meta.terms,
            first,
            offsets,
        })
    }

    pub(crate) fn terms(&self) -> u32 {
        self.terms
    }

    /// The block that holds `doc`.
    pub(crate) fn block_of(&self, doc: u32) -> u32 {
        doc / self.block_docs
    }

    /// Documents of `block`: the first and how many.
    pub(crate) fn docs_of(&self, block: u32) -> (u32, usize) {
        let first = block * self.block_docs;
        (first, (self.rows - first).min(self.block_docs) as usize)
    }

    /// The object that holds `block` and the byte range of the block in it.
    pub(crate) fn locate(&self, block: u32) -> Result<(usize, Range<u64>)> {
        let object = self
            .first
            .partition_point(|&first| first <= block)
            .checked_sub(1)
            .filter(|&object| object + 1 < self.first.len())
            .ok_or_else(corrupt)?;
        let at = (self.first[object] as usize + object) + (block - self.first[object]) as usize;
        let (start, end) = (
            *self.offsets.get(at).ok_or_else(corrupt)?,
            *self.offsets.get(at + 1).ok_or_else(corrupt)?,
        );
        Ok((object, u64::from(start)..u64::from(end)))
    }
}

/// Most terms in the resident table of common terms.
pub(crate) const COMMON_TERMS: usize = 16;
/// Frequencies from this up live in the table's overflow list.
const COMMON_ESCAPE: u32 = 15;
/// A term joins the table only when this share of the documents hold it.
const COMMON_MIN_SHARE: u32 = 64;

/// Where the table of common terms of one field lives.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub(crate) struct CommonMeta {
    /// Forward ids of the terms, densest first: the nibble of a document.
    pub ids: Vec<u32>,
    /// Frequencies of `COMMON_ESCAPE` or more.
    pub big: u32,
    /// Bytes of the object: the nibbles, then `big` entries of 9 bytes.
    pub bytes: u64,
}

pub(crate) fn common_key(root: &str, field: usize) -> String {
    format!("{root}/common/{field}")
}

fn common_width(terms: usize) -> usize {
    terms.div_ceil(2)
}

/// The exact frequency, in every document, of the densest terms of a field:
/// one nibble each, with an overflow list for the frequencies a nibble cannot
/// hold. A query that holds some of these terms needs neither their long
/// posting lists nor any forward block to know them: they stay resident for
/// the lifetime of the sidecar, 8 bytes for each document.
pub(crate) struct CommonTable {
    ids: Vec<u32>,
    width: usize,
    nibbles: bytes::Bytes,
    /// `(document, ordinal, tf)`, sorted.
    big: Vec<(u32, u8, u32)>,
}

impl CommonTable {
    pub(crate) fn parse(
        meta: &CommonMeta,
        rows: u32,
        terms: u32,
        bytes: bytes::Bytes,
    ) -> Result<Self> {
        let width = common_width(meta.ids.len());
        let table = (rows as usize).checked_mul(width).ok_or_else(corrupt)?;
        let tail = (meta.big as usize).checked_mul(9).ok_or_else(corrupt)?;
        if meta.ids.is_empty()
            || meta.ids.len() > COMMON_TERMS
            || meta.ids.iter().any(|&id| id >= terms)
            || (1..meta.ids.len()).any(|at| meta.ids[..at].contains(&meta.ids[at]))
            || bytes.len() as u64 != meta.bytes
            || bytes.len() != table.checked_add(tail).ok_or_else(corrupt)?
        {
            return Err(corrupt());
        }
        let mut input = &bytes[table..];
        let mut big = Vec::with_capacity(meta.big as usize);
        for _ in 0..meta.big {
            let doc = crate::bm25_sidecar::u32_at(&mut input)?;
            let ordinal = take(&mut input, 1)?[0];
            let tf = crate::bm25_sidecar::u32_at(&mut input)?;
            if doc >= rows
                || usize::from(ordinal) >= meta.ids.len()
                || tf < COMMON_ESCAPE
                || big.last().is_some_and(|&last| last >= (doc, ordinal, tf))
            {
                return Err(corrupt());
            }
            big.push((doc, ordinal, tf));
        }
        let nibbles = bytes.slice(..table);
        // An escape in the table needs its entry, and the other way round.
        let table = Self {
            ids: meta.ids.clone(),
            width,
            nibbles,
            big,
        };
        let escapes: usize = (0..rows)
            .map(|doc| {
                (0..meta.ids.len())
                    .filter(|&o| table.nibble(doc, o) == COMMON_ESCAPE)
                    .count()
            })
            .sum();
        if escapes != table.big.len() {
            return Err(corrupt());
        }
        Ok(table)
    }

    /// The position of a term, by its forward id.
    pub(crate) fn ordinal_of(&self, id: u32) -> Option<usize> {
        self.ids.iter().position(|&known| known == id)
    }

    fn nibble(&self, doc: u32, ordinal: usize) -> u32 {
        let byte = self.nibbles[doc as usize * self.width + ordinal / 2];
        u32::from(if ordinal.is_multiple_of(2) {
            byte & 15
        } else {
            byte >> 4
        })
    }

    /// The frequency of the term at `ordinal` in `doc`.
    pub(crate) fn tf(&self, doc: u32, ordinal: usize) -> u32 {
        match self.nibble(doc, ordinal) {
            COMMON_ESCAPE => {
                let at = self
                    .big
                    .partition_point(|&(d, o, _)| (d, usize::from(o)) < (doc, ordinal));
                self.big.get(at).map_or(COMMON_ESCAPE, |entry| entry.2)
            }
            tf => tf,
        }
    }
}

/// The terms of a field that the table of common terms holds: the densest,
/// at most `COMMON_TERMS`, each in at least `rows / COMMON_MIN_SHARE`
/// documents. `dfs` is the number of documents of every forward id.
pub(crate) fn common_plan(dfs: &[u32], rows: u32) -> Vec<u32> {
    let floor = (rows / COMMON_MIN_SHARE).max(2);
    let mut ids: Vec<u32> = (0..dfs.len() as u32)
        .filter(|&id| dfs[id as usize] >= floor)
        .collect();
    ids.sort_unstable_by(|&a, &b| dfs[b as usize].cmp(&dfs[a as usize]).then(a.cmp(&b)));
    ids.truncate(COMMON_TERMS);
    ids
}

/// Collects the table of common terms while the postings of those terms
/// stream by.
pub(crate) struct CommonBuilder {
    ids: Vec<u32>,
    width: usize,
    rows: usize,
    nibbles: Vec<u8>,
    big: Vec<(u32, u8, u32)>,
}

impl CommonBuilder {
    pub(crate) fn new(ids: Vec<u32>, rows: u32) -> Self {
        let width = common_width(ids.len());
        Self {
            width,
            rows: rows as usize,
            nibbles: vec![0; rows as usize * width],
            big: Vec::new(),
            ids,
        }
    }

    pub(crate) fn ordinal_of(&self, id: u32) -> Option<usize> {
        self.ids.iter().position(|&known| known == id)
    }

    pub(crate) fn set(&mut self, ordinal: usize, doc: u32, tf: u32) {
        debug_assert!((doc as usize) < self.rows);
        let slot = &mut self.nibbles[doc as usize * self.width + ordinal / 2];
        let value = tf.min(COMMON_ESCAPE) as u8;
        if ordinal.is_multiple_of(2) {
            *slot = *slot & 0xF0 | value;
        } else {
            *slot = *slot & 0x0F | value << 4;
        }
        if tf >= COMMON_ESCAPE {
            self.big.push((doc, ordinal as u8, tf));
        }
    }

    /// The object: nibbles, then the sorted overflow entries.
    pub(crate) fn finish(mut self) -> (CommonMeta, Vec<u8>) {
        self.big.sort_unstable();
        let mut bytes = self.nibbles;
        for &(doc, ordinal, tf) in &self.big {
            bytes.extend_from_slice(&doc.to_le_bytes());
            bytes.push(ordinal);
            bytes.extend_from_slice(&tf.to_le_bytes());
        }
        (
            CommonMeta {
                ids: self.ids,
                big: self.big.len() as u32,
                bytes: bytes.len() as u64,
            },
            bytes,
        )
    }
}

/// Builds the forward index of one field while the compactor adds documents.
#[derive(Default)]
pub(crate) struct ForwardWriter {
    ids: HashMap<String, u32>,
    /// Documents that hold each term, by id.
    dfs: Vec<u32>,
    block: Vec<u8>,
    in_block: usize,
    object: Vec<u8>,
    starts: Vec<u32>,
    index: Vec<u8>,
    meta: ForwardMeta,
    entries: Vec<(u32, u32)>,
}

impl ForwardWriter {
    pub(crate) fn new() -> Self {
        Self {
            meta: ForwardMeta {
                block_docs: BLOCK_DOCS as u32,
                ..ForwardMeta::default()
            },
            ..Self::default()
        }
    }

    /// The number of documents of every term, by id.
    pub(crate) fn dfs(&self) -> &[u32] {
        &self.dfs
    }

    /// The id of a term, once the document that holds it has been added.
    pub(crate) fn id(&self, word: &str) -> Option<u32> {
        self.ids.get(word).copied()
    }

    pub(crate) async fn add(
        &mut self,
        store: &ArchiveStore,
        root: &str,
        field: usize,
        terms: &BTreeMap<String, u32>,
        len: u16,
    ) -> Result<()> {
        self.entries.clear();
        for (word, &tf) in terms {
            let id = match self.ids.get(word) {
                Some(&id) => id,
                None => {
                    let id = u32::try_from(self.ids.len())
                        .map_err(|_| ArchiveError::Invalid("too many BM25 terms".into()))?;
                    self.ids.insert(word.clone(), id);
                    self.dfs.push(0);
                    id
                }
            };
            self.dfs[id as usize] += 1;
            self.entries.push((id, tf));
        }
        self.entries.sort_unstable_by_key(|entry| entry.0);
        encode_record(len, &self.entries, &mut self.block);
        self.in_block += 1;
        if self.in_block == BLOCK_DOCS {
            self.close_block(store, root, field).await?;
        }
        Ok(())
    }

    async fn close_block(&mut self, store: &ArchiveStore, root: &str, field: usize) -> Result<()> {
        if self.in_block == 0 {
            return Ok(());
        }
        self.starts
            .push(u32::try_from(self.object.len()).map_err(|_| corrupt())?);
        self.object.append(&mut self.block);
        self.in_block = 0;
        if self.object.len() >= OBJECT_BYTES {
            self.close_object(store, root, field).await?;
        }
        Ok(())
    }

    async fn close_object(&mut self, store: &ArchiveStore, root: &str, field: usize) -> Result<()> {
        if self.starts.is_empty() {
            return Ok(());
        }
        let blocks = u32::try_from(self.starts.len()).map_err(|_| corrupt())?;
        for start in self.starts.drain(..) {
            self.index.extend_from_slice(&start.to_le_bytes());
        }
        let length = u32::try_from(self.object.len()).map_err(|_| corrupt())?;
        self.index.extend_from_slice(&length.to_le_bytes());
        self.meta.objects.push(blocks);
        self.meta.bytes += u64::from(length);
        let bytes = std::mem::take(&mut self.object);
        let key = object_key(root, field, self.meta.objects.len() - 1);
        if !store.create(&key, bytes).await? {
            return Err(ArchiveError::Conflict(format!(
                "BM25 object {key} already exists"
            )));
        }
        Ok(())
    }

    /// Write the last objects and the offset table. Returns `None` for an
    /// index without any document.
    pub(crate) async fn finish(
        &mut self,
        store: &ArchiveStore,
        root: &str,
        field: usize,
    ) -> Result<Option<ForwardMeta>> {
        self.close_block(store, root, field).await?;
        self.close_object(store, root, field).await?;
        if self.meta.objects.is_empty() {
            return Ok(None);
        }
        self.meta.terms = u32::try_from(self.ids.len()).map_err(|_| corrupt())?;
        self.meta.index_bytes = self.index.len() as u64;
        let key = index_key(root, field);
        if !store.create(&key, std::mem::take(&mut self.index)).await? {
            return Err(ArchiveError::Conflict(format!(
                "BM25 object {key} already exists"
            )));
        }
        Ok(Some(self.meta.clone()))
    }
}

/// Test helpers that lay out a forward index without the compactor: used by
/// the replay benchmarks, which know every document up front.
#[cfg(test)]
pub(crate) mod fixture {
    use super::*;

    /// One forward object under construction.
    #[derive(Default)]
    pub(crate) struct ObjectBuilder {
        bytes: Vec<u8>,
        starts: Vec<u32>,
        block: Vec<u8>,
        in_block: usize,
    }

    impl ObjectBuilder {
        pub(crate) fn push(&mut self, record: &[u8]) {
            self.block.extend_from_slice(record);
            self.in_block += 1;
            if self.in_block == BLOCK_DOCS {
                self.close();
            }
        }

        fn close(&mut self) {
            if self.in_block > 0 {
                self.starts.push(self.bytes.len() as u32);
                self.bytes.append(&mut self.block);
                self.in_block = 0;
            }
        }

        /// The object and the start of each of its blocks.
        pub(crate) fn finish(mut self) -> (Vec<u8>, Vec<u32>) {
            self.close();
            (self.bytes, self.starts)
        }
    }

    /// Directory entry and resident offset table for finished objects.
    pub(crate) fn index(objects: &[(usize, Vec<u32>)], terms: u32) -> (ForwardMeta, Vec<u8>) {
        let mut meta = ForwardMeta {
            block_docs: BLOCK_DOCS as u32,
            terms,
            ..ForwardMeta::default()
        };
        let mut table = Vec::new();
        for (length, starts) in objects {
            for start in starts {
                table.extend_from_slice(&start.to_le_bytes());
            }
            table.extend_from_slice(&(*length as u32).to_le_bytes());
            meta.objects.push(starts.len() as u32);
            meta.bytes += *length as u64;
        }
        meta.index_bytes = table.len() as u64;
        (meta, table)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn records_round_trip_every_frequency_class() {
        let terms = [
            (0, 1),
            (1, 2),
            (2, 3),
            (3, 4),
            (9, 130),
            (1_000_000, 1),
            (u32::MAX - 1, 70_000),
        ];
        let mut bytes = Vec::new();
        encode_record(321, &terms, &mut bytes);
        let mut input = bytes.as_slice();
        let mut out = Vec::new();
        assert_eq!(decode_record(&mut input, u32::MAX, &mut out).unwrap(), 321);
        assert!(input.is_empty());
        assert_eq!(out, terms);
        // A common term with a frequency below 4 costs one byte.
        let mut small = Vec::new();
        encode_record(10, &[(5, 2)], &mut small);
        assert_eq!(small.len(), 3);
        let mut empty = Vec::new();
        encode_record(0, &[], &mut empty);
        assert_eq!(empty, [0, 0]);
    }

    #[test]
    fn truncated_and_out_of_range_records_are_corrupt() {
        let mut bytes = Vec::new();
        encode_record(40, &[(3, 1), (50, 9)], &mut bytes);
        let mut out = Vec::new();
        for cut in 0..bytes.len() {
            assert!(decode_record(&mut &bytes[..cut], 100, &mut out).is_err());
        }
        assert!(decode_record(&mut bytes.as_slice(), 50, &mut out).is_err());
        assert!(decode_record(&mut bytes.as_slice(), 51, &mut out).is_ok());
    }

    #[tokio::test]
    async fn writer_and_index_locate_every_document() {
        let store = ArchiveStore::new(
            std::sync::Arc::new(vectorstore_core::s3::MockS3Client::new()),
            "s3://local/forward",
        );
        let mut writer = ForwardWriter::new();
        let rows = 5 * BLOCK_DOCS + 3;
        let mut expected = Vec::new();
        for doc in 0..rows {
            let terms: BTreeMap<String, u32> = (0..(doc % 5) + 1)
                .map(|n| (format!("w{}", (doc + n * 7) % 11), (doc + n) as u32 % 6 + 1))
                .collect();
            expected.push(terms.clone());
            writer
                .add(&store, "root", 0, &terms, doc as u16 + 1)
                .await
                .unwrap();
        }
        let meta = writer.finish(&store, "root", 0).await.unwrap().unwrap();
        assert_eq!(meta.terms, 11);
        let index = store.get(&index_key("root", 0)).await.unwrap().unwrap();
        let view = ForwardIndex::parse(&meta, rows as u32, &index).unwrap();
        for doc in 0..rows as u32 {
            let block = view.block_of(doc);
            let (object, range) = view.locate(block).unwrap();
            let bytes = store
                .get_range(&object_key("root", 0, object), range)
                .await
                .unwrap()
                .unwrap();
            let (first, count) = view.docs_of(block);
            let mut seen = false;
            decode_block(&bytes, first, count, view.terms(), |at, len, entries| {
                if at == doc {
                    seen = true;
                    assert_eq!(len as u32, doc + 1);
                    let want = &expected[doc as usize];
                    assert_eq!(entries.len(), want.len());
                    for &(id, tf) in entries {
                        let word = writer.ids.iter().find(|(_, &v)| v == id).unwrap().0;
                        assert_eq!(want[word], tf);
                    }
                }
                Ok(())
            })
            .unwrap();
            assert!(seen);
        }
    }

    #[test]
    fn common_table_round_trips_every_nibble_and_overflow() {
        let rows = 40u32;
        // Three terms: an odd count, so that the last byte holds one nibble.
        let mut builder = CommonBuilder::new(vec![7, 3, 12], rows);
        let tf = |doc: u32, ordinal: usize| (doc * 5 + ordinal as u32 * 3) % 20;
        for doc in 0..rows {
            for ordinal in 0..3 {
                if tf(doc, ordinal) > 0 {
                    builder.set(ordinal, doc, tf(doc, ordinal));
                }
            }
        }
        let (meta, bytes) = builder.finish();
        assert_eq!(meta.ids, [7, 3, 12]);
        assert!(meta.big > 0);
        let table = CommonTable::parse(&meta, rows, 13, bytes::Bytes::from(bytes.clone())).unwrap();
        for doc in 0..rows {
            for ordinal in 0..3 {
                assert_eq!(table.tf(doc, ordinal), tf(doc, ordinal), "{doc} {ordinal}");
            }
        }
        assert_eq!(table.ordinal_of(3), Some(1));
        assert_eq!(table.ordinal_of(4), None);
        // Wrong sizes, ids outside the index and a lost overflow entry.
        assert!(
            CommonTable::parse(&meta, rows + 1, 13, bytes::Bytes::from(bytes.clone())).is_err()
        );
        assert!(CommonTable::parse(&meta, rows, 12, bytes::Bytes::from(bytes.clone())).is_err());
        let mut lost = meta.clone();
        lost.big -= 1;
        lost.bytes -= 9;
        let shorter = bytes[..bytes.len() - 9].to_vec();
        assert!(CommonTable::parse(&lost, rows, 13, bytes::Bytes::from(shorter)).is_err());
        let mut twice = meta.clone();
        twice.ids[1] = 7;
        assert!(CommonTable::parse(&twice, rows, 13, bytes::Bytes::from(bytes)).is_err());
    }

    #[test]
    fn common_plan_takes_the_densest_terms_above_the_floor() {
        // 640 documents: the floor is 10.
        let dfs = [640, 9, 10, 500, 3, 640, 200];
        assert_eq!(common_plan(&dfs, 640), [0, 5, 3, 6, 2]);
        assert!(common_plan(&[1, 1], 640).is_empty());
        let many: Vec<u32> = (0..40).map(|n| 1000 - n).collect();
        let plan = common_plan(&many, 640);
        assert_eq!(plan.len(), COMMON_TERMS);
        assert_eq!(plan[0], 0);
    }

    #[test]
    fn index_rejects_inconsistent_tables() {
        let meta = ForwardMeta {
            block_docs: 16,
            objects: vec![2],
            terms: 4,
            bytes: 30,
            index_bytes: 12,
        };
        let mut bytes = Vec::new();
        for value in [0u32, 10, 30] {
            bytes.extend_from_slice(&value.to_le_bytes());
        }
        assert!(ForwardIndex::parse(&meta, 32, &bytes).is_ok());
        assert!(ForwardIndex::parse(&meta, 33, &bytes).is_err());
        assert!(ForwardIndex::parse(&meta, 16, &bytes).is_err());
        let mut bad = bytes.clone();
        bad[4..8].copy_from_slice(&30u32.to_le_bytes());
        assert!(ForwardIndex::parse(&meta, 32, &bad).is_err());
        let mut short = meta.clone();
        short.bytes = 29;
        assert!(ForwardIndex::parse(&short, 32, &bytes).is_err());
    }
}
