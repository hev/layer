//! Stable external sort for compaction. Each run covers a contiguous span of
//! replay order. Merging equal IDs from earlier runs first preserves that order.

use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::fs::{self, DirBuilder, File};
use std::io::{self, BufReader, BufWriter, Read, Write};
use std::path::{Path, PathBuf};

use serde::{de::Error, Deserialize, Deserializer};
use serde_json::{value::RawValue, Map, Value};

use crate::store::{ArchiveError, Result};

const FAN_IN: usize = 16;

pub(crate) fn spill_error(error: io::Error) -> ArchiveError {
    ArchiveError::Store(format!("compaction spill: {error}"))
}

/// Spill rows already contain the numbers decoded from WAL or Iceberg. Parse
/// their serialized floats exactly without changing JSON parsing elsewhere.
pub(crate) fn decode_row<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> std::result::Result<Map<String, Value>, D::Error> {
    let raw = <&RawValue>::deserialize(deserializer)?;
    decode_object(raw.get()).map_err(D::Error::custom)
}

fn decode_object(raw: &str) -> serde_json::Result<Map<String, Value>> {
    struct Object;
    impl<'de> serde::de::Visitor<'de> for Object {
        type Value = Map<String, Value>;

        fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            formatter.write_str("a spill row object")
        }

        fn visit_map<A: serde::de::MapAccess<'de>>(
            self,
            mut entries: A,
        ) -> std::result::Result<Self::Value, A::Error> {
            let mut object = Map::new();
            while let Some((key, raw)) = entries.next_entry::<String, &RawValue>()? {
                object.insert(key, decode_value(raw.get()).map_err(A::Error::custom)?);
            }
            Ok(object)
        }
    }

    serde_json::Deserializer::from_str(raw).deserialize_map(Object)
}

fn decode_value(raw: &str) -> serde_json::Result<Value> {
    match raw.as_bytes().first() {
        Some(b'{') => Ok(Value::Object(decode_object(raw)?)),
        Some(b'[') => serde_json::from_str::<Vec<&RawValue>>(raw)?
            .into_iter()
            .map(|value| decode_value(value.get()))
            .collect::<serde_json::Result<Vec<_>>>()
            .map(Value::Array),
        Some(b'-' | b'0'..=b'9') if raw.contains(['.', 'e', 'E']) => raw
            .parse::<f64>()
            .map(Value::from)
            .map_err(serde_json::Error::custom),
        _ => serde_json::from_str(raw),
    }
}

struct Directory(PathBuf);

impl Directory {
    fn new() -> io::Result<Self> {
        let path = std::env::temp_dir().join(format!("layer-compact-{}", uuid::Uuid::new_v4()));
        let mut builder = DirBuilder::new();
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            builder.mode(0o700);
        }
        builder.create(&path)?;
        Ok(Self(path))
    }
}

impl Drop for Directory {
    fn drop(&mut self) {
        if let Err(error) = fs::remove_dir_all(&self.0) {
            tracing::warn!(%error, path = %self.0.display(), "failed to remove compaction spill");
        }
    }
}

struct Record {
    id: String,
    payload: Vec<u8>,
}

impl Record {
    fn write(&self, writer: &mut impl Write) -> io::Result<()> {
        writer.write_all(&(self.id.len() as u64).to_le_bytes())?;
        writer.write_all(&(self.payload.len() as u64).to_le_bytes())?;
        writer.write_all(self.id.as_bytes())?;
        writer.write_all(&self.payload)
    }

    fn read(reader: &mut impl Read) -> io::Result<Option<Self>> {
        let mut id_len = [0; 8];
        if reader.read(&mut id_len[..1])? == 0 {
            return Ok(None);
        }
        reader.read_exact(&mut id_len[1..])?;
        let mut payload_len = [0; 8];
        reader.read_exact(&mut payload_len)?;
        let id_len = u64::from_le_bytes(id_len);
        let payload_len = u64::from_le_bytes(payload_len);
        // Local ephemeral records are capped so corrupt framing cannot request
        // an unbounded allocation. Normal vector rows are only a few KiB.
        if id_len.saturating_add(payload_len) > 256 * 1024 * 1024 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "spill record exceeds 256 MiB",
            ));
        }
        let mut id = vec![0; id_len as usize];
        let mut payload = vec![0; payload_len as usize];
        reader.read_exact(&mut id)?;
        reader.read_exact(&mut payload)?;
        let id = String::from_utf8(id).map_err(io::Error::other)?;
        Ok(Some(Self { id, payload }))
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
#[cfg_attr(not(test), allow(dead_code))]
enum RunMode {
    Retain,
    Consume,
}

pub(crate) struct Spill {
    directory: Directory,
    budget: usize,
    buffered: usize,
    records: Vec<Record>,
    runs: Vec<PathBuf>,
    next_run: usize,
}

impl Spill {
    pub(crate) fn new(budget: usize) -> Result<Self> {
        Ok(Self {
            directory: Directory::new().map_err(spill_error)?,
            budget,
            buffered: 0,
            records: Vec::new(),
            runs: Vec::new(),
            next_run: 0,
        })
    }

    pub(crate) fn push(&mut self, id: String, payload: Vec<u8>) -> Result<()> {
        let size = id.capacity() + payload.capacity() + size_of::<Record>();
        if !self.records.is_empty() && self.buffered + size > self.budget {
            self.flush().map_err(spill_error)?;
        }
        self.buffered += size;
        self.records.push(Record { id, payload });
        Ok(())
    }

    fn new_run(&mut self) -> io::Result<(PathBuf, RunWriter)> {
        let path = self.directory.0.join(self.next_run.to_string());
        self.next_run += 1;
        fs::create_dir(&path)?;
        let writer = RunWriter::new(path.clone())?;
        Ok((path, writer))
    }

    fn flush(&mut self) -> io::Result<()> {
        if self.records.is_empty() {
            return Ok(());
        }
        self.records.sort_by(|left, right| left.id.cmp(&right.id));
        let (path, mut writer) = self.new_run()?;
        for record in self.records.drain(..) {
            record.write(&mut writer)?;
        }
        writer.finish()?;
        self.runs.push(path);
        self.buffered = 0;
        Ok(())
    }

    /// Read the sorted records without unlinking the final runs. BM25 scans
    /// document frequencies before it can write postings in a second pass.
    #[cfg(test)]
    pub(crate) fn scan(&mut self) -> Result<Merge> {
        self.finish_runs(RunMode::Retain).map_err(spill_error)
    }

    pub(crate) fn finish(&mut self) -> Result<Merge> {
        self.finish_runs(RunMode::Consume).map_err(spill_error)
    }

    fn finish_runs(&mut self, mode: RunMode) -> io::Result<Merge> {
        self.flush()?;
        while self.runs.len() > FAN_IN {
            let runs = std::mem::take(&mut self.runs);
            for group in runs.chunks(FAN_IN) {
                let (path, mut writer) = self.new_run()?;
                {
                    let mut merge = Merge::new(group, RunMode::Consume)?;
                    while let Some(record) = merge.pop()? {
                        record.write(&mut writer)?;
                    }
                }
                writer.finish()?;
                self.runs.push(path);
            }
        }
        Merge::new(&self.runs, mode)
    }
}

pub(crate) struct Merge {
    heads: BinaryHeap<Reverse<(String, usize)>>,
    readers: Vec<Option<RunReader>>,
    payloads: Vec<Vec<u8>>,
}

impl Merge {
    fn new(paths: &[PathBuf], mode: RunMode) -> io::Result<Self> {
        let mut merge = Self {
            heads: BinaryHeap::new(),
            readers: Vec::new(),
            payloads: Vec::new(),
        };
        for path in paths {
            let index = merge.readers.len();
            merge.readers.push(Some(open_run(path, mode)?));
            merge.payloads.push(Vec::new());
            merge.advance(index)?;
        }
        Ok(merge)
    }

    fn advance(&mut self, index: usize) -> io::Result<()> {
        if let Some(record) = Record::read(self.readers[index].as_mut().expect("active run"))? {
            self.heads.push(Reverse((record.id, index)));
            self.payloads[index] = record.payload;
        } else {
            let reader = self.readers[index].take().expect("active run");
            if reader.mode == RunMode::Consume {
                fs::remove_dir(reader.path)?;
            }
        }
        Ok(())
    }

    fn pop(&mut self) -> io::Result<Option<Record>> {
        let Some(Reverse((id, index))) = self.heads.pop() else {
            return Ok(None);
        };
        let payload = std::mem::take(&mut self.payloads[index]);
        self.advance(index)?;
        Ok(Some(Record { id, payload }))
    }

    pub(crate) fn next(&mut self) -> Result<Option<(String, Vec<u8>)>> {
        Ok(self.pop().map_err(spill_error)?.map(|r| (r.id, r.payload)))
    }
}

// A logical run can grow to many GiB during merge passes. Independent frames
// bound retained disk even while that run feeds a second external sort.
const CHUNK_BYTES: usize = 8 * 1024 * 1024;
type Encoder = zstd::stream::write::Encoder<'static, BufWriter<File>>;
type Decoder = zstd::stream::read::Decoder<'static, BufReader<File>>;

struct RunWriter {
    path: PathBuf,
    index: usize,
    bytes: usize,
    encoder: Option<Encoder>,
}
impl RunWriter {
    fn new(path: PathBuf) -> io::Result<Self> {
        let mut writer = Self {
            path,
            index: 0,
            bytes: 0,
            encoder: None,
        };
        writer.open()?;
        Ok(writer)
    }
    fn open(&mut self) -> io::Result<()> {
        let file = File::create_new(self.path.join(self.index.to_string()))?;
        let mut encoder =
            zstd::stream::write::Encoder::new(BufWriter::with_capacity(64 * 1024, file), 1)?;
        encoder.include_checksum(true)?;
        self.encoder = Some(encoder);
        self.bytes = 0;
        Ok(())
    }
    fn finish_frame(&mut self) -> io::Result<()> {
        if let Some(encoder) = self.encoder.take() {
            encoder.finish()?.flush()?;
        }
        Ok(())
    }
    fn finish(mut self) -> io::Result<()> {
        self.finish_frame()
    }
}
impl Write for RunWriter {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        if data.is_empty() {
            return Ok(0);
        }
        if self.bytes == CHUNK_BYTES {
            self.finish_frame()?;
            self.index += 1;
            self.open()?;
        }
        let n = data.len().min(CHUNK_BYTES - self.bytes);
        let written = self
            .encoder
            .as_mut()
            .expect("open frame")
            .write(&data[..n])?;
        self.bytes += written;
        Ok(written)
    }
    fn flush(&mut self) -> io::Result<()> {
        self.encoder.as_mut().expect("open frame").flush()
    }
}

struct RunReader {
    mode: RunMode,
    path: PathBuf,
    index: usize,
    chunks: usize,
    decoder: Option<Decoder>,
}
fn open_run(path: &Path, mode: RunMode) -> io::Result<RunReader> {
    let chunks = fs::read_dir(path)?.count();
    let mut reader = RunReader {
        mode,
        path: path.to_owned(),
        index: 0,
        chunks,
        decoder: None,
    };
    reader.open()?;
    Ok(reader)
}
impl RunReader {
    fn open(&mut self) -> io::Result<()> {
        if self.index < self.chunks {
            let mut decoder = zstd::stream::read::Decoder::new(File::open(
                self.path.join(self.index.to_string()),
            )?)?;
            decoder.window_log_max(23)?;
            self.decoder = Some(decoder);
        }
        Ok(())
    }
}
impl Read for RunReader {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        if out.is_empty() {
            return Ok(0);
        }
        loop {
            let Some(decoder) = &mut self.decoder else {
                return Ok(0);
            };
            let n = decoder.read(out)?;
            if n != 0 {
                return Ok(n);
            }
            self.decoder = None;
            if self.mode == RunMode::Consume {
                fs::remove_file(self.path.join(self.index.to_string()))?;
            }
            self.index += 1;
            self.open()?;
        }
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use crate::rows::DecodedRow;

    #[test]
    fn scan_preserves_final_runs_until_the_consuming_pass() {
        use super::*;
        let mut spill = Spill::new(1).unwrap();
        // Cross the fan-in boundary so the scan also merges intermediate runs.
        for n in 0..=FAN_IN {
            spill.push("same".into(), vec![n as u8]).unwrap();
        }
        let mut scan = spill.scan().unwrap();
        for n in 0..=FAN_IN {
            assert_eq!(scan.next().unwrap().unwrap().1, [n as u8]);
        }
        assert!(scan.next().unwrap().is_none());
        drop(scan);
        assert_eq!(fs::read_dir(&spill.directory.0).unwrap().count(), 2);
        let mut merge = spill.finish().unwrap();
        for n in 0..=FAN_IN {
            assert_eq!(merge.next().unwrap().unwrap().1, [n as u8]);
        }
        assert!(merge.next().unwrap().is_none());
        assert_eq!(fs::read_dir(&spill.directory.0).unwrap().count(), 0);
    }

    #[test]
    fn chunks_cross_record_boundaries_and_release_disk_before_run_end() {
        use super::*;
        let mut spill = Spill::new(1).unwrap();
        let payload = vec![42; CHUNK_BYTES * 2 + 333];
        spill.push("large".into(), payload.clone()).unwrap();
        spill.flush().unwrap();
        let path = spill.runs[0].clone();
        assert_eq!(fs::read_dir(&path).unwrap().count(), 3);
        let mut merge = spill.finish().unwrap();
        // Priming one large record consumes two frames; its tail remains
        // buffered while later records could still be read from this run.
        assert_eq!(fs::read_dir(&path).unwrap().count(), 1);
        assert_eq!(merge.next().unwrap().unwrap(), ("large".into(), payload));
        assert!(!path.exists());
        assert!(merge.next().unwrap().is_none());
    }

    #[test]
    fn damaged_runs_and_io_errors_are_reported_and_cleaned_up() {
        use super::*;
        let mut spill = Spill::new(1).unwrap();
        spill.push("a".into(), vec![1, 2, 3]).unwrap();
        spill.flush().unwrap();
        let directory = spill.directory.0.clone();
        fs::write(spill.runs[0].join("0"), b"not a zstd frame").unwrap();
        assert!(spill.finish().is_err());
        drop(spill);
        assert!(!directory.exists());
        let mut spill = Spill::new(1).unwrap();
        fs::remove_dir(&spill.directory.0).unwrap();
        spill.push("a".into(), vec![1]).unwrap();
        assert!(spill.finish().is_err());
        let mut bad = Vec::new();
        bad.extend_from_slice(&u64::MAX.to_le_bytes());
        bad.extend_from_slice(&0_u64.to_le_bytes());
        assert!(Record::read(&mut bad.as_slice()).is_err());
        for end in 1..16 {
            assert!(Record::read(&mut &bad[..end]).is_err());
        }
    }

    #[test]
    fn spill_preserves_float_bits_in_nested_values() {
        let float = 0.12286932142342229_f64;
        let row = json!({"id": "doc", "nested": [{"double": float, "integer": u64::MAX}]});
        let decoded = DecodedRow {
            row: row.as_object().unwrap().clone(),
            seq: 1,
            ts_micros: 2,
            embed: None,
        };
        let bytes = serde_json::to_vec(&decoded).unwrap();
        let restored: DecodedRow = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(restored, decoded);
        assert_eq!(
            restored.row["nested"][0]["double"]
                .as_f64()
                .unwrap()
                .to_bits(),
            float.to_bits()
        );
    }
}
