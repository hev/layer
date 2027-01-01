//! Private, ephemeral mutation encoding. Float arrays use f32 only when every
//! element widens back bit-for-bit; arbitrary JSON numbers retain their type.
use std::io::{self, Read};

use serde_json::{Map, Number, Value};

use crate::compact::Mutation;
use crate::rows::DecodedRow;
use crate::store::{ArchiveError, Result};

fn error(e: io::Error) -> ArchiveError {
    ArchiveError::Corrupt(format!("compaction binary: {e}"))
}
fn invalid() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "invalid spill value")
}
fn len(out: &mut Vec<u8>, n: usize) -> io::Result<()> {
    out.extend_from_slice(&u32::try_from(n).map_err(|_| invalid())?.to_le_bytes());
    Ok(())
}
fn string(out: &mut Vec<u8>, s: &str) -> io::Result<()> {
    len(out, s.len())?;
    out.extend_from_slice(s.as_bytes());
    Ok(())
}
fn value(out: &mut Vec<u8>, v: &Value, depth: usize) -> io::Result<()> {
    if depth > 128 {
        return Err(invalid());
    }
    match v {
        Value::Null => out.push(0),
        Value::Bool(b) => out.push(if *b { 2 } else { 1 }),
        Value::Number(n) => {
            if n.is_f64() {
                out.push(5);
                out.extend_from_slice(&n.as_f64().unwrap().to_le_bytes());
            } else if let Some(n) = n.as_u64() {
                out.push(4);
                out.extend_from_slice(&n.to_le_bytes());
            } else {
                out.push(3);
                out.extend_from_slice(&n.as_i64().unwrap().to_le_bytes());
            }
        }
        Value::String(s) => {
            out.push(6);
            string(out, s)?;
        }
        Value::Array(a) => {
            let f32s = !a.is_empty()
                && a.iter().all(|v| {
                    v.as_number().is_some_and(|n| {
                        n.is_f64()
                            && n.as_f64()
                                .is_some_and(|f| ((f as f32) as f64).to_bits() == f.to_bits())
                    })
                });
            out.push(if f32s { 9 } else { 7 });
            len(out, a.len())?;
            if f32s {
                // Byte planes expose repeated exponent/sign bytes to zstd
                // without changing any IEEE bits.
                for byte in 0..4 {
                    for v in a {
                        out.push((v.as_f64().unwrap() as f32).to_le_bytes()[byte]);
                    }
                }
            } else {
                for v in a {
                    value(out, v, depth + 1)?;
                }
            }
        }
        Value::Object(m) => {
            out.push(8);
            len(out, m.len())?;
            for (k, v) in m {
                string(out, k)?;
                value(out, v, depth + 1)?;
            }
        }
    }
    Ok(())
}
fn bytes<const N: usize>(input: &mut &[u8]) -> io::Result<[u8; N]> {
    let mut b = [0; N];
    input.read_exact(&mut b)?;
    Ok(b)
}
fn count(input: &mut &[u8]) -> io::Result<usize> {
    let n = u32::from_le_bytes(bytes(input)?) as usize;
    // Every container element consumes at least one byte. Reject impossible
    // lengths before allocating, even for damaged local runs.
    if n > input.len() {
        return Err(invalid());
    }
    Ok(n)
}
fn text(input: &mut &[u8]) -> io::Result<String> {
    let n = count(input)?;
    let (s, rest) = input.split_at(n);
    *input = rest;
    String::from_utf8(s.to_vec()).map_err(|_| invalid())
}
fn read_value(input: &mut &[u8], depth: usize) -> io::Result<Value> {
    if depth > 128 {
        return Err(invalid());
    }
    Ok(match bytes::<1>(input)?[0] {
        0 => Value::Null,
        1 => Value::Bool(false),
        2 => Value::Bool(true),
        3 => Value::from(i64::from_le_bytes(bytes(input)?)),
        4 => Value::from(u64::from_le_bytes(bytes(input)?)),
        5 => {
            Value::Number(Number::from_f64(f64::from_le_bytes(bytes(input)?)).ok_or_else(invalid)?)
        }
        6 => Value::String(text(input)?),
        tag @ (7 | 9) => {
            let n = count(input)?;
            if tag == 9 && n > input.len() / 4 {
                return Err(invalid());
            }
            let mut a = Vec::new();
            if tag == 9 {
                let (planes, rest) = input.split_at(n * 4);
                *input = rest;
                for i in 0..n {
                    let b = [
                        planes[i],
                        planes[n + i],
                        planes[2 * n + i],
                        planes[3 * n + i],
                    ];
                    a.push(Value::Number(
                        Number::from_f64(f32::from_le_bytes(b) as f64).ok_or_else(invalid)?,
                    ));
                }
            } else {
                for _ in 0..n {
                    a.push(read_value(input, depth + 1)?);
                }
            }
            Value::Array(a)
        }
        8 => {
            let n = count(input)?;
            let mut m = Map::new();
            for _ in 0..n {
                let k = text(input)?;
                m.insert(k, read_value(input, depth + 1)?);
            }
            Value::Object(m)
        }
        _ => return Err(invalid()),
    })
}

pub(crate) fn encode(mutation: &Mutation) -> Result<Vec<u8>> {
    let (tag, row) = match mutation {
        Mutation::Base(r) => (0, Some(r)),
        Mutation::Upsert(r) => (1, Some(r)),
        Mutation::Patch(r) => (2, Some(r)),
        Mutation::Delete => (3, None),
    };
    let mut out = vec![tag];
    if let Some(row) = row {
        out.extend_from_slice(&row.seq.to_le_bytes());
        out.extend_from_slice(&row.ts_micros.to_le_bytes());
        match &row.embed {
            Some(s) => {
                out.push(1);
                string(&mut out, s).map_err(error)?;
            }
            None => out.push(0),
        }
        // Iterate the map directly rather than cloning a vector-sized row.
        out.push(8);
        len(&mut out, row.row.len()).map_err(error)?;
        for (k, v) in &row.row {
            string(&mut out, k).map_err(error)?;
            value(&mut out, v, 1).map_err(error)?;
        }
    }
    Ok(out)
}

pub(crate) fn decode(mut input: &[u8]) -> Result<Mutation> {
    let read = |input: &mut &[u8]| -> io::Result<Mutation> {
        let tag = bytes::<1>(input)?[0];
        if tag == 3 {
            return Ok(Mutation::Delete);
        }
        let seq = i64::from_le_bytes(bytes(input)?);
        let ts_micros = i64::from_le_bytes(bytes(input)?);
        let embed = match bytes::<1>(input)?[0] {
            0 => None,
            1 => Some(text(input)?),
            _ => return Err(invalid()),
        };
        let Value::Object(row) = read_value(input, 0)? else {
            return Err(invalid());
        };
        let row = DecodedRow {
            row,
            seq,
            ts_micros,
            embed,
        };
        match tag {
            0 => Ok(Mutation::Base(row)),
            1 => Ok(Mutation::Upsert(row)),
            2 => Ok(Mutation::Patch(row)),
            _ => Err(invalid()),
        }
    };
    let mutation = read(&mut input).map_err(error)?;
    if !input.is_empty() {
        return Err(error(invalid()));
    }
    Ok(mutation)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::compact_spill::Spill;
    use serde_json::json;

    #[test]
    fn mutations_round_trip_across_merge_passes() {
        let mut spill = Spill::new(1).unwrap();
        let row = DecodedRow {
            row: json!({"id": "doc", "vector": [-0.0, 0.5, -1.25],
                "nested": [null, true, {"float": 0.12286932142342229_f64,
                "max": u64::MAX, "min": i64::MIN}], "text": "雪"})
            .as_object()
            .unwrap()
            .clone(),
            seq: -1,
            ts_micros: i64::MAX,
            embed: Some("model".into()),
        };
        let mutations = [
            Mutation::Base(row.clone()),
            Mutation::Upsert(row.clone()),
            Mutation::Patch(row),
            Mutation::Delete,
        ];
        let mut expected = Vec::new();
        for i in 0..65 {
            let m = &mutations[i % mutations.len()];
            let encoded = encode(m).unwrap();
            assert_eq!(encoded, encode(m).unwrap());
            expected.push(serde_json::to_vec(m).unwrap());
            spill.push("doc".into(), encoded).unwrap();
        }
        let mut merge = spill.finish().unwrap();
        for expected in expected {
            let (id, payload) = merge.next().unwrap().unwrap();
            assert_eq!(id, "doc");
            assert_eq!(
                serde_json::to_vec(&decode(&payload).unwrap()).unwrap(),
                expected
            );
        }
        assert!(merge.next().unwrap().is_none());
    }

    #[test]
    fn compact_vectors_are_lossless_and_small() {
        for floats in [
            vec![
                -0.0,
                f32::MIN as f64,
                f32::MAX as f64,
                f32::from_bits(1) as f64,
            ],
            vec![0.12286932142342229_f64, 1.0],
        ] {
            let v = Value::Array(floats.iter().copied().map(Value::from).collect());
            let mut out = Vec::new();
            value(&mut out, &v, 0).unwrap();
            let restored = read_value(&mut out.as_slice(), 0).unwrap();
            for (i, f) in floats.iter().enumerate() {
                assert_eq!(restored[i].as_f64().unwrap().to_bits(), f.to_bits());
            }
        }
        let mut out = Vec::new();
        value(&mut out, &json!(vec![0.5; 1024]), 0).unwrap();
        assert_eq!(out.len(), 5 + 4096);
    }

    #[test]
    fn rejects_truncation_invalid_tags_lengths_and_trailing_bytes() {
        let row = DecodedRow {
            row: json!({"id":"a", "vector":[0.5, 1.0]})
                .as_object()
                .unwrap()
                .clone(),
            seq: 1,
            ts_micros: 2,
            embed: None,
        };
        let encoded = encode(&Mutation::Upsert(row)).unwrap();
        for end in 0..encoded.len() {
            assert!(decode(&encoded[..end]).is_err(), "end={end}");
        }
        assert!(decode(&[255]).is_err());
        assert!(decode(&[3, 0]).is_err());
        assert!(read_value(&mut [7, 255, 255, 255, 255].as_slice(), 0).is_err());
        assert!(read_value(&mut [6, 1, 0, 0, 0, 255].as_slice(), 0).is_err());
    }
}
