//! V7 skip headers. There is no second copy of the postings or impact tier.
//! The payload is the forward index: its resident offsets address the eight
//! 16-document blocks covered by one aligned 128-document header.
//!
//! Within a term, omit empty groups. Store (group gap, maximum, cardinality)
//! followed by positional impact ceilings. Cardinality encodes the jump to
//! the next header without decoding any of those ceilings. Slots distinguish
//! disjoint maxima in the same group. They omit TF and document length.
//! A separate length table can resolve a ceiling to a single possible TF.
//! A collision or a saturated length still requires exact forward verification.
//!
//! A truncated SHA-256 covers each header range and its exact term maximum.
//! A damaged *low* bound could silently exclude a winner, before anyone
//! reads its forward block. Likewise, lengths bind the exact field average.

use super::{corrupt, read_varint, take, varint, Result, MAX_TERM_BYTES};
use sha2::{Digest, Sha256};

pub(crate) const DOCS: usize = 128;
const MASK: usize = DOCS / 8;
const CHECK: usize = 8;
const MAX_IMPACT: f64 = 2.2;
const LEVELS: f64 = u8::MAX as f64;

pub(crate) fn ceiling(code: u8) -> f64 {
    // TF saturation crowds the highest impacts together. Space the
    // endpoints quadratically so those near-ties do not all fall into
    // one bin and force a forward read for every matching block.
    let gap = (LEVELS - f64::from(code)) / LEVELS;
    MAX_IMPACT * (1.0 - gap * gap)
}

/// Code zero is absence. Use the very same boundaries when encoding and
/// decoding. Rounding in the inverse can put a value on the wrong side
/// of an endpoint, so check the proposed interval in the forward direction.
fn encode(value: f64) -> u8 {
    let gap = (1.0 - value / MAX_IMPACT).sqrt();
    let code = ((LEVELS * (1.0 - gap)).ceil() as u8).max(1);
    if ceiling(code) < value {
        code + 1
    } else if ceiling(code - 1) > value {
        code - 1
    } else {
        code
    }
}

pub(crate) fn lengths_key(root: &str, field: usize) -> String {
    format!("{root}/lengths/{field}")
}

fn checksum(data: &[u8], parameter: f64) -> [u8; CHECK] {
    // Bind the bounds to the encoding too. The same bytes interpreted
    // using different bin endpoints would no longer be conservative.
    let digest = Sha256::new()
        .chain_update(b"bm25-v7-quadratic")
        .chain_update(parameter.to_le_bytes())
        .chain_update(data)
        .finalize();
    let mut result = [0; CHECK];
    result.copy_from_slice(&digest[..CHECK]);
    result
}

pub(super) fn seal(data: &mut Vec<u8>, parameter: f64) {
    data.extend_from_slice(&checksum(data, parameter));
}

fn unseal(bytes: bytes::Bytes, parameter: f64) -> Result<bytes::Bytes> {
    let len = bytes.len().checked_sub(CHECK).ok_or_else(corrupt)?;
    if checksum(&bytes[..len], parameter) != bytes[len..] {
        return Err(corrupt());
    }
    Ok(bytes.slice(..len))
}

/// For a document of length L there are only L possible positive
/// frequencies. Impact (and therefore the code) increases monotonically
/// with frequency. Find the first possible integer with the writer's exact
/// floating-point expression and check whether the next is possible too.
/// Never invert a rounded float algebraically or guess between two TFs.
pub(crate) struct Lengths {
    lengths: bytes::Bytes,
    average: f64,
}

impl Lengths {
    pub(crate) fn size(rows: u32) -> u64 {
        u64::from(rows) * 2 + CHECK as u64
    }

    pub(crate) fn parse(bytes: bytes::Bytes, rows: u32, average: f64) -> Result<Self> {
        if bytes.len() as u64 != Self::size(rows) {
            return Err(corrupt());
        }
        Ok(Self {
            lengths: unseal(bytes, average)?,
            average,
        })
    }

    pub(crate) fn resolve(&self, doc: u32, code: u8) -> Option<f64> {
        let len = u16::from_le_bytes(self.lengths.as_chunks::<2>().0[doc as usize]);
        // The analyzer saturates lengths but keeps counting occurrences.
        if len == 0 || len == u16::MAX {
            return None;
        }
        let value = |tf| super::impact(tf, len, self.average);
        let mut lo = 1;
        let mut hi = u32::from(len);
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            if encode(value(mid)) < code {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        let exact = value(lo);
        (encode(exact) == code && (lo == u32::from(len) || encode(value(lo + 1)) != code))
            .then_some(exact)
    }
}

#[derive(Default)]
pub(super) struct Writer {
    data: Vec<u8>,
    group: u32,
    next: u32,
    slots: Vec<[u8; 2]>,
    max: u8,
}

impl Writer {
    pub(super) fn push(&mut self, doc: u32, impact: f64) -> Result<()> {
        let group = doc / DOCS as u32;
        if group != self.group {
            self.flush()?;
            self.group = group;
        }
        let code = encode(impact);
        self.max = self.max.max(code);
        self.slots.push([(doc % DOCS as u32) as u8, code]);
        Ok(())
    }

    fn flush(&mut self) -> Result<()> {
        let n = self.slots.len();
        if n == 0 {
            return Ok(());
        }
        varint(
            self.group.checked_sub(self.next).ok_or_else(corrupt)?,
            &mut self.data,
        );
        self.next = self.group + 1;
        self.data.extend_from_slice(&[self.max, n as u8]);
        let base = self.data.len();
        if n <= MASK {
            self.data.extend_from_slice(self.slots.as_flattened());
        } else if n < DOCS - MASK {
            let mut mask = 0u128;
            for &[slot, _] in &self.slots {
                mask |= 1u128 << slot;
            }
            self.data.extend_from_slice(&mask.to_le_bytes());
            self.data.extend(self.slots.iter().map(|s| s[1]));
        } else {
            self.data.resize(base + DOCS, 0);
            for &[slot, code] in &self.slots {
                self.data[base + usize::from(slot)] = code;
            }
        }
        if self.data.len() + CHECK > MAX_TERM_BYTES {
            return Err(crate::ArchiveError::Invalid(
                "BM25 term headers exceed 128 MiB".into(),
            ));
        }
        self.slots.clear();
        self.max = 0;
        Ok(())
    }

    pub(super) fn finish(mut self, maximum: f64) -> Result<Vec<u8>> {
        self.flush()?;
        seal(&mut self.data, maximum);
        Ok(self.data)
    }
}

pub(crate) struct Header<'a> {
    pub first: u32,
    pub max: u8,
    n: usize,
    cells: &'a [u8],
}

impl Header<'_> {
    /// Probe just a surviving document. The bitmap's rank is the offset
    /// among its occupied slots. The sparse case has at most 16 pairs.
    pub(crate) fn at(&self, doc: u32) -> Option<u8> {
        let slot = doc.checked_sub(self.first)? as usize;
        if slot >= DOCS {
            return None;
        }
        if self.n <= MASK {
            self.cells
                .as_chunks::<2>()
                .0
                .iter()
                .find_map(|&[i, c]| (usize::from(i) == slot).then_some(c))
        } else if self.n < DOCS - MASK {
            let (bits, codes) = self.cells.split_at(MASK);
            let bits = u128::from_le_bytes(bits.try_into().expect("128-bit mask"));
            let mask = 1u128 << slot;
            (bits & mask != 0).then(|| codes[(bits & (mask - 1)).count_ones() as usize])
        } else {
            Some(self.cells[slot]).filter(|&code| code != 0)
        }
    }

    /// Refine a competitive group. Check the positional encoding here so
    /// a noncompetitive group can jump directly to its successor.
    pub(crate) fn visit(&self, mut emit: impl FnMut(usize, u8)) -> Result<()> {
        let mut previous = None;
        let mut found = 0;
        let mut peak = 0;
        let mut checked = |slot, code| {
            if slot >= DOCS || previous.is_some_and(|p| slot <= p) || code == 0 {
                return Err(corrupt());
            }
            found += 1;
            peak = peak.max(code);
            previous = Some(slot);
            emit(slot, code);
            Ok(())
        };
        if self.n <= MASK {
            for &[slot, code] in self.cells.as_chunks::<2>().0 {
                checked(usize::from(slot), code)?;
            }
        } else if self.n < DOCS - MASK {
            let (bits, codes) = self.cells.split_at(MASK);
            let mut bits = u128::from_le_bytes(bits.try_into().expect("128-bit mask"));
            for &code in codes {
                let slot = bits.trailing_zeros() as usize;
                bits &= bits - 1;
                checked(slot, code)?;
            }
        } else {
            for (i, &code) in self.cells.iter().enumerate() {
                if code != 0 {
                    checked(i, code)?;
                }
            }
        }
        if found != self.n || peak != self.max {
            return Err(corrupt());
        }
        Ok(())
    }
}

#[derive(Default)]
pub(crate) struct Cursor<'a> {
    input: &'a [u8],
    next: u32,
}

impl<'a> Cursor<'a> {
    pub(crate) fn new(input: &'a [u8]) -> Self {
        Self { input, next: 0 }
    }

    pub(crate) fn advance(&mut self) -> Result<Option<Header<'a>>> {
        if self.input.is_empty() {
            return Ok(None);
        }
        let group = self
            .next
            .checked_add(read_varint(&mut self.input)?)
            .ok_or_else(corrupt)?;
        let first = group.checked_mul(DOCS as u32).ok_or_else(corrupt)?;
        self.next = group + 1;
        let meta = take(&mut self.input, 2)?;
        let max = meta[0];
        let n = usize::from(meta[1]);
        if max == 0 || !(1..=DOCS).contains(&n) {
            return Err(corrupt());
        }
        let width = (n * 2).min(n + MASK).min(DOCS);
        let cells = take(&mut self.input, width)?;
        if n > MASK && n < DOCS - MASK {
            let bits = u128::from_le_bytes(cells[..MASK].try_into().map_err(|_| corrupt())?);
            if bits.count_ones() as usize != n {
                return Err(corrupt());
            }
        }
        Ok(Some(Header {
            first,
            max,
            n,
            cells,
        }))
    }
}

/// Check the seal, group boundaries and dictionary counts on admission.
/// Skip the positional bytes of complete groups. Only a partial final
/// group needs to prove its last slot is inside the snapshot.
pub(crate) fn checked(bytes: bytes::Bytes, rows: u32, term: &super::Term) -> Result<bytes::Bytes> {
    let maximum = term.max_impact.ok_or_else(corrupt)?;
    let bytes = unseal(bytes, maximum)?;
    let mut cursor = Cursor::new(&bytes);
    let mut count = 0u32;
    let mut max = 0;
    while let Some(block) = cursor.advance()? {
        let remaining = rows.checked_sub(block.first).ok_or_else(corrupt)?;
        if remaining < DOCS as u32 {
            let mut valid = true;
            block.visit(|slot, _| valid &= (slot as u32) < remaining)?;
            if !valid {
                return Err(corrupt());
            }
        }
        count = count.checked_add(block.n as u32).ok_or_else(corrupt)?;
        max = max.max(block.max);
    }
    if count != term.df || max != encode(maximum) {
        return Err(corrupt());
    }
    Ok(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn adjacent_floats_are_bracketed_at_every_bin_boundary() {
        assert_eq!(ceiling(0), 0.0);
        assert_eq!(ceiling(u8::MAX), MAX_IMPACT);
        for code in 1..=u8::MAX {
            let edge = ceiling(code);
            assert!(ceiling(code - 1) < edge);
            for value in [edge.next_down(), edge, edge.next_up().min(MAX_IMPACT)] {
                let bin = encode(value);
                assert!(ceiling(bin - 1) <= value && value <= ceiling(bin));
            }
        }
    }

    #[test]
    fn saturated_impacts_prune_even_before_exact_verification() {
        // A long document can repeat the same word hundreds of times.
        // These two impacts share a uniform 8-bit bin. The winner's
        // lower bound should already exclude every copy of the other.
        let weaker = super::super::impact(184, 1000, 160.0);
        let stronger = super::super::impact(200, 1000, 160.0);
        let uniform = |impact: f64| (LEVELS * impact / MAX_IMPACT).ceil();
        assert_eq!(uniform(weaker), uniform(stronger));
        assert!(ceiling(encode(weaker)) < ceiling(encode(stronger) - 1));
    }

    #[test]
    fn sparse_bitmap_dense_and_large_gaps_round_trip() {
        let mut w = Writer::default();
        let shapes = [1, 16, 17, 111, 112, 128, 4];
        for (i, &n) in shapes.iter().enumerate() {
            let group = i as u32 * 20_000;
            for slot in 0..n {
                w.push(group * DOCS as u32 + slot, ceiling(slot as u8 + 1))
                    .unwrap();
            }
        }
        let data = w.finish(ceiling(128)).unwrap();
        let mut cursor = Cursor::new(&data[..data.len() - CHECK]);
        for (i, &n) in shapes.iter().enumerate() {
            let header = cursor.advance().unwrap().unwrap();
            assert_eq!(header.first, i as u32 * 20_000 * DOCS as u32);
            let mut next = 0;
            header
                .visit(|slot, code| {
                    assert_eq!(slot, next);
                    assert_eq!(header.at(header.first + slot as u32), Some(code));
                    assert!(ceiling(code - 1) <= ceiling(slot as u8 + 1));
                    assert!(ceiling(code) >= ceiling(slot as u8 + 1));
                    next += 1;
                })
                .unwrap();
            assert_eq!(next, n as usize);
            assert_eq!(header.at(header.first + n), None);
        }
        assert!(cursor.advance().unwrap().is_none());
    }

    #[test]
    fn length_hints_only_settle_unique_frequencies() {
        let lengths = [0u16, 1, 2, 4, 31, 127, 254, 255, 400, 8192, 65534, 65535];
        let rows = lengths.len() as u32;
        for avg in [0.1, 1.0, 157.125, 65535.0] {
            let mut bytes: Vec<_> = lengths.iter().flat_map(|l| l.to_le_bytes()).collect();
            seal(&mut bytes, avg);
            let hints = Lengths::parse(bytes.clone().into(), rows, avg).unwrap();
            for (doc, &len) in lengths.iter().enumerate() {
                let mut values = vec![Vec::new(); 256];
                if len != u16::MAX {
                    for tf in 1..=len {
                        let exact = super::super::impact(u32::from(tf), len, avg);
                        values[usize::from(encode(exact))].push(exact.to_bits());
                    }
                }
                for code in 1..=u8::MAX {
                    let expected = match values[usize::from(code)].as_slice() {
                        [one] => Some(*one),
                        _ => None,
                    };
                    assert_eq!(hints.resolve(doc as u32, code).map(f64::to_bits), expected);
                }
            }
            assert!(Lengths::parse(bytes.clone().into(), rows - 1, avg).is_err());
            assert!(Lengths::parse(bytes.clone().into(), rows, avg.next_up()).is_err());
            bytes[1] ^= 1;
            assert!(Lengths::parse(bytes.into(), rows, avg).is_err());
        }
    }

    #[test]
    fn corrupt_header_shapes_fail_closed() {
        for data in [
            vec![0, 10, 0],
            vec![0, 0, 1, 5, 6],
            vec![0, 1, 17],
            vec![0, 1, 129],
            vec![255, 255, 255, 255, 15, 1, 1, 0, 1],
            // Empty bitmap with 17 purported scores.
            [vec![0, 1, 17], vec![0; 33]].concat(),
        ] {
            assert!(Cursor::new(&data).advance().is_err());
        }
        for data in [
            vec![0, 1, 1, 128, 1],     // slot outside the group
            vec![0, 1, 1, 0, 2],       // understated maximum
            vec![0, 1, 2, 5, 1, 5, 1], // repeated slot
            vec![0, 1, 1, 3, 0],       // explicit absence in a sparse group
        ] {
            let block = Cursor::new(&data).advance().unwrap().unwrap();
            assert!(block.visit(|_, _| {}).is_err());
        }
    }
}
