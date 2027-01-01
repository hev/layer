//! IVF centroids for cold ANN: bounded-sample k-means, assignment, and the
//! `centroids.bin` sidecar that maps each centroid to the exact Parquet row
//! group byte ranges holding its rows.
//!
//! The sidecar is derived, immutable and optional. The Iceberg table stays
//! complete and standard without it; a reader that ignores it loses nothing.
//!
//! ```text
//! magic "LYRCENT1" | version u32 | metric u8 | dims u32 | nlist u32
//! total_rows u64 | snapshot_id i64 | column (u16 len + utf8)
//! files u32 { key (u16 len + utf8) | size u64 | footer (u32 len + thrift) }
//! groups u32 { centroid u32 | file u32 | row_group u32 | rows u32 | start u64 | len u64 }
//! centroid matrix: nlist * dims f32 little-endian
//! [optional] "LYRBNDS1" | nlist f32 bounds | sha256(32)
//! ```
//!
//! `footer` is the Parquet footer (the Thrift file metadata, without the
//! trailing length and magic) so a cold query never needs a HEAD or footer
//! round trip. `groups` are sorted by `(centroid, file, row_group)`.
use std::ops::Range;
use std::sync::{Arc, OnceLock};

use parquet::file::metadata::{ParquetMetaData, ParquetMetaDataReader};

use crate::store::{ArchiveError, Result};

pub const MAGIC: &[u8; 8] = b"LYRCENT1";
pub const VERSION: u32 = 1;

/// Tagged extension: per-group distance bounds appended after the centroid
/// matrix. Old decoders stop at the matrix and never see this.
const BOUNDS_MAGIC: &[u8; 8] = b"LYRBNDS1";

/// Rows whose vector is missing or malformed go to this pseudo-centroid.
pub const UNCLUSTERED: u32 = u32::MAX;

/// Safe f32 squared-norm band for Cosine pruning. Inside this range,
/// `q_norm_sq * v_norm_sq` stays in `[1e-30, 1e30]` — no overflow,
/// underflow, or subnormal loss in f32 — and
/// `|dot(q, v)| <= 1e15 << f32::MAX`.
pub const SAFE_COSINE_NORM_SQ_MIN: f32 = 1e-15;
pub const SAFE_COSINE_NORM_SQ_MAX: f32 = 1e15;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Metric {
    Cosine,
    Euclidean,
    Dot,
}

impl Metric {
    pub fn parse(name: &str) -> Option<Self> {
        match name {
            "cosine_distance" => Some(Self::Cosine),
            "euclidean_squared" => Some(Self::Euclidean),
            "dot_product" => Some(Self::Dot),
            _ => None,
        }
    }

    pub fn name(self) -> &'static str {
        match self {
            Self::Cosine => "cosine_distance",
            Self::Euclidean => "euclidean_squared",
            Self::Dot => "dot_product",
        }
    }

    fn code(self) -> u8 {
        match self {
            Self::Cosine => 0,
            Self::Euclidean => 1,
            Self::Dot => 2,
        }
    }

    fn from_code(code: u8) -> Option<Self> {
        match code {
            0 => Some(Self::Cosine),
            1 => Some(Self::Euclidean),
            2 => Some(Self::Dot),
            _ => None,
        }
    }

    /// The `$dist` of a stored vector against a query: smaller is nearer.
    /// Dot product is reported negated, as Turbopuffer does.
    pub fn distance(self, query: &[f32], vector: &[f32]) -> f32 {
        match self {
            Self::Cosine => {
                let denominator = (dot(query, query) * dot(vector, vector)).sqrt();
                if denominator > 0.0 {
                    1.0 - dot(query, vector) / denominator
                } else {
                    1.0
                }
            }
            Self::Euclidean => squared_distance(query, vector),
            Self::Dot => -dot(query, vector),
        }
    }
}

/// Round a positive f64 UP to f32: if the f32 cast rounds down, take next_up.
/// A positive f64 never rounds down to 0.0_f32.
pub fn f64_to_f32_up(v: f64) -> f32 {
    let f = v as f32;
    if (f as f64) < v {
        f.next_up()
    } else {
        f
    }
}

/// Round an f64 DOWN to f32: if the f32 cast rounds up, take next_down.
pub fn f64_to_f32_down(v: f64) -> f32 {
    let f = v as f32;
    if (f as f64) > v {
        f.next_down()
    } else {
        f
    }
}

/// Per-query distance interval [lower, upper] for a row group.
#[derive(Clone, Copy, Debug)]
pub struct DistBounds {
    pub lower: f32,
    pub upper: f32,
}

impl DistBounds {
    /// Compute conservative [lower, upper] bounds on the distance from `query`
    /// to any vector in a row group assigned to `centroid`, given:
    /// - `d_qc`: `metric.distance(query, centroid)` computed in **f64**
    /// - `max_r`: for Euclidean/Cosine the max `metric.distance(centroid, v)`;
    ///   for Dot the **unsquared L2 radius** `||v - c||_2` (rounded up to f32)
    /// - `query_norm`: `||q||_2` computed in f64 (used only for Dot)
    /// - `centroid_norm`: `||c||_2` computed in f64 (used only for Dot)
    /// - `dims`: vector dimensionality, for scaling the rounding margin
    ///
    /// All arithmetic is done in f64 to avoid f32 rounding causing false
    /// pruning. The final lower is rounded DOWN and upper UP to f32, then
    /// widened by a dimension-scaled epsilon so that exact ties on the
    /// boundary and f32 summation rounding are never pruned.
    pub fn compute(
        metric: Metric,
        d_qc: f64,
        max_r: f32,
        query_norm: f64,
        centroid_norm: f64,
        dims: usize,
    ) -> Self {
        if !d_qc.is_finite() || !max_r.is_finite() || !query_norm.is_finite() {
            return Self {
                lower: f32::NEG_INFINITY,
                upper: f32::INFINITY,
            };
        }
        let dim_scale = (dims as f64).max(1.0);
        let (lo, hi) = match metric {
            Metric::Cosine | Metric::Euclidean => {
                let d = d_qc.max(0.0).sqrt();
                let r = (max_r.max(0.0) as f64).sqrt();
                let lo = (d - r).max(0.0);
                let hi = d + r;
                (lo * lo, hi * hi)
            }
            Metric::Dot => {
                let r = max_r.max(0.0) as f64;
                (d_qc - query_norm * r, d_qc + query_norm * r)
            }
        };
        let eps = match metric {
            Metric::Cosine => (dim_scale + 16.0) * 1e-6,
            Metric::Euclidean => hi.abs() * (dim_scale + 16.0) * 1e-6 + 1e-10,
            Metric::Dot => {
                let base_eps = lo.abs().max(hi.abs()) * (dim_scale + 16.0) * 1e-6 + 1e-10;
                base_eps
                    + (dim_scale + 16.0)
                        * 1e-6
                        * query_norm
                        * (centroid_norm + max_r.max(0.0) as f64)
            }
        };
        let lower = f64_to_f32_down(lo - eps);
        let upper = f64_to_f32_up(hi + eps);
        match metric {
            Metric::Cosine | Metric::Euclidean => Self {
                lower: lower.max(0.0),
                upper,
            },
            Metric::Dot => Self { lower, upper },
        }
    }
}

pub fn dot(a: &[f32], b: &[f32]) -> f32 {
    let mut lanes = [0.0_f32; 8];
    let (left, left_rest) = a.as_chunks::<8>();
    let (right, right_rest) = b.as_chunks::<8>();
    for (x, y) in left.iter().zip(right) {
        for lane in 0..8 {
            lanes[lane] += x[lane] * y[lane];
        }
    }
    let mut sum: f32 = lanes.iter().sum();
    for (x, y) in left_rest.iter().zip(right_rest) {
        sum += x * y;
    }
    sum
}

pub fn squared_distance(a: &[f32], b: &[f32]) -> f32 {
    let mut lanes = [0.0_f32; 8];
    let (left, left_rest) = a.as_chunks::<8>();
    let (right, right_rest) = b.as_chunks::<8>();
    for (x, y) in left.iter().zip(right) {
        for lane in 0..8 {
            let d = x[lane] - y[lane];
            lanes[lane] += d * d;
        }
    }
    let mut sum: f32 = lanes.iter().sum();
    for (x, y) in left_rest.iter().zip(right_rest) {
        let d = x - y;
        sum += d * d;
    }
    sum
}

fn normalize(vector: &mut [f32]) {
    let norm = dot(vector, vector).sqrt();
    if norm > 0.0 {
        for value in vector {
            *value /= norm;
        }
    }
}

/// Run `work` over `0..n` split into at most `threads` ranges.
fn parallel<T: Send>(n: usize, threads: usize, work: impl Fn(Range<usize>) -> T + Sync) -> Vec<T> {
    let threads = threads.clamp(1, n.max(1));
    if threads == 1 {
        return vec![work(0..n)];
    }
    let step = n.div_ceil(threads);
    std::thread::scope(|scope| {
        let work = &work;
        let handles: Vec<_> = (0..threads)
            .map(|index| {
                let range = (index * step).min(n)..((index + 1) * step).min(n);
                scope.spawn(move || work(range))
            })
            .collect();
        handles
            .into_iter()
            .map(|handle| handle.join().expect("centroid worker panicked"))
            .collect()
    })
}

pub fn default_threads() -> usize {
    std::thread::available_parallelism()
        .map_or(4, |n| n.get())
        .min(8)
}

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    fn below(&mut self, bound: u64) -> u64 {
        self.next() % bound.max(1)
    }

    fn unit(&mut self) -> f64 {
        (self.next() >> 11) as f64 / (1_u64 << 53) as f64
    }
}

/// A uniform sample of at most `capacity` vectors from a stream, held flat.
pub struct Reservoir {
    dims: usize,
    capacity: usize,
    data: Vec<f32>,
    seen: u64,
    rng: Rng,
    /// Capacity follows [`sample_size`] of the vectors seen so far.
    adaptive: bool,
}

impl Reservoir {
    pub fn new(dims: usize, capacity: usize) -> Self {
        Self {
            dims,
            adaptive: false,
            capacity: capacity.max(1),
            data: Vec::new(),
            seen: 0,
            rng: Rng(0x9E37_79B9_7F4A_7C15),
        }
    }

    /// A reservoir whose size is `max(nlist * 32, 32768)` for the `nlist` the
    /// stream so far would get, capped by the rows seen. The row count is not
    /// known before the stream ends, and memory stays bounded by the sample.
    pub fn adaptive(dims: usize) -> Self {
        Self {
            adaptive: true,
            ..Self::new(dims, 32_768)
        }
    }

    pub fn dims(&self) -> usize {
        self.dims
    }

    /// Vectors offered so far.
    pub fn seen(&self) -> u64 {
        self.seen
    }

    pub fn push(&mut self, vector: &[f32]) {
        if vector.len() != self.dims {
            return;
        }
        self.seen += 1;
        if self.adaptive {
            self.capacity = sample_size(default_nlist(self.seen), u64::MAX);
        }
        let held = self.data.len() / self.dims;
        if held < self.capacity {
            self.data.extend_from_slice(vector);
        } else {
            let slot = self.rng.below(self.seen) as usize;
            if slot < self.capacity {
                self.data[slot * self.dims..(slot + 1) * self.dims].copy_from_slice(vector);
            }
        }
    }

    pub fn len(&self) -> usize {
        self.data.len() / self.dims
    }

    pub fn is_empty(&self) -> bool {
        self.data.is_empty()
    }

    pub fn into_flat(self) -> Vec<f32> {
        self.data
    }
}

/// `nlist = clamp(round(sqrt(n)), 1, 4096)`.
pub fn default_nlist(rows: u64) -> usize {
    ((rows as f64).sqrt().round() as usize).clamp(1, 4096)
}

/// `max(nlist * 32, 32768)`, never more than the rows there are.
pub fn sample_size(nlist: usize, rows: u64) -> usize {
    (nlist * 32).max(32_768).min(rows as usize)
}

#[derive(Clone, Debug, PartialEq)]
pub struct Centroids {
    pub metric: Metric,
    pub dims: usize,
    pub nlist: usize,
    /// `nlist * dims`, unit length for cosine.
    pub data: Vec<f32>,
    /// `|c|^2 / 2` for Euclidean-style scoring; zero for cosine.
    half_norms: Vec<f32>,
}

impl Centroids {
    pub fn new(metric: Metric, dims: usize, data: Vec<f32>) -> Self {
        let nlist = data.len() / dims.max(1);
        let half_norms = (0..nlist)
            .map(|c| match metric {
                Metric::Cosine => 0.0,
                _ => {
                    let row = &data[c * dims..(c + 1) * dims];
                    dot(row, row) / 2.0
                }
            })
            .collect();
        Self {
            metric,
            dims,
            nlist,
            data,
            half_norms,
        }
    }

    pub fn centroid(&self, index: usize) -> &[f32] {
        &self.data[index * self.dims..(index + 1) * self.dims]
    }

    /// Smaller is nearer; comparable across centroids for one `x`.
    fn score(&self, x: &[f32], c: usize) -> f32 {
        self.half_norms[c] - dot(x, self.centroid(c))
    }

    /// The nearest centroid of an already prepared vector.
    fn nearest_prepared(&self, x: &[f32]) -> u32 {
        let mut best = (f32::INFINITY, 0_u32);
        for c in 0..self.nlist {
            let score = self.score(x, c);
            if score < best.0 {
                best = (score, c as u32);
            }
        }
        best.1
    }

    fn prepare(&self, x: &[f32]) -> Vec<f32> {
        let mut x = x.to_vec();
        if self.metric == Metric::Cosine {
            normalize(&mut x);
        }
        x
    }

    pub fn assign(&self, x: &[f32]) -> u32 {
        self.nearest_prepared(&self.prepare(x))
    }

    /// The `nprobe` centroids a query should visit, nearest first. Dot
    /// product probes by inner product, the usual choice for MIPS.
    pub fn probe(&self, query: &[f32], nprobe: usize) -> Vec<u32> {
        let x = match self.metric {
            Metric::Dot => query.to_vec(),
            _ => self.prepare(query),
        };
        let mut scored: Vec<(f32, u32)> = (0..self.nlist)
            .map(|c| {
                let score = match self.metric {
                    Metric::Dot => -dot(&x, self.centroid(c)),
                    _ => self.score(&x, c),
                };
                (score, c as u32)
            })
            .collect();
        let keep = nprobe.clamp(1, self.nlist.max(1));
        if keep < scored.len() {
            scored.select_nth_unstable_by(keep - 1, |a, b| a.0.total_cmp(&b.0));
            scored.truncate(keep);
        }
        scored.sort_by(|a, b| a.0.total_cmp(&b.0));
        scored.into_iter().map(|(_, c)| c).collect()
    }

    /// Distance from centroid `c` to `vector`, suitable for bounds.
    /// For Euclidean/Cosine this is `metric.distance(centroid, vector)`
    /// computed in f64 and rounded UP to f32.
    /// For Dot it is the **unsquared L2 radius** `||v - c||_2` computed
    /// in f64 and rounded UP to f32, so tiny coordinate differences
    /// cannot underflow to zero by squaring.
    pub fn radius_dist(&self, c: usize, vector: &[f32]) -> f32 {
        let centroid = self.centroid(c);
        match self.metric {
            Metric::Dot => {
                let sum: f64 = centroid
                    .iter()
                    .zip(vector)
                    .map(|(a, b)| {
                        let d = *a as f64 - *b as f64;
                        d * d
                    })
                    .sum();
                f64_to_f32_up(sum.sqrt())
            }
            Metric::Euclidean => {
                let sum: f64 = centroid
                    .iter()
                    .zip(vector)
                    .map(|(a, b)| {
                        let d = *a as f64 - *b as f64;
                        d * d
                    })
                    .sum();
                f64_to_f32_up(sum)
            }
            Metric::Cosine => {
                let v_norm_sq = dot(vector, vector);
                let c_norm_sq = dot(centroid, centroid);
                if !v_norm_sq.is_finite()
                    || !c_norm_sq.is_finite()
                    || v_norm_sq < SAFE_COSINE_NORM_SQ_MIN
                    || v_norm_sq > SAFE_COSINE_NORM_SQ_MAX
                    || c_norm_sq < SAFE_COSINE_NORM_SQ_MIN
                    || c_norm_sq > SAFE_COSINE_NORM_SQ_MAX
                {
                    return f32::INFINITY;
                }
                let dot_ab: f64 = centroid
                    .iter()
                    .zip(vector)
                    .map(|(a, b)| *a as f64 * *b as f64)
                    .sum();
                let norm_a: f64 = centroid
                    .iter()
                    .map(|a| (*a as f64).powi(2))
                    .sum::<f64>()
                    .sqrt();
                let norm_b: f64 = vector
                    .iter()
                    .map(|b| (*b as f64).powi(2))
                    .sum::<f64>()
                    .sqrt();
                let denom = norm_a * norm_b;
                let cos_dist = if denom > 0.0 {
                    1.0 - dot_ab / denom
                } else {
                    1.0
                };
                f64_to_f32_up(cos_dist.max(0.0))
            }
        }
    }

    /// Assign many vectors (`flat`, `dims` each) in parallel.
    pub fn assign_many(&self, flat: &[f32], threads: usize) -> Vec<u32> {
        let n = flat.len() / self.dims;
        parallel(n, threads, |range| {
            range
                .map(|i| self.assign(&flat[i * self.dims..(i + 1) * self.dims]))
                .collect::<Vec<_>>()
        })
        .into_iter()
        .flatten()
        .collect()
    }
}

/// k-means++ seeding then `iterations` rounds of Lloyd over a bounded sample.
/// Euclidean and dot-product spaces cluster by L2 on the raw vectors; cosine
/// clusters unit vectors by inner product (spherical k-means).
pub fn train(
    sample: Vec<f32>,
    dims: usize,
    nlist: usize,
    metric: Metric,
    iterations: usize,
    threads: usize,
) -> Result<Centroids> {
    let mut sample = sample;
    let n = sample.len() / dims.max(1);
    if n == 0 || dims == 0 {
        return Err(ArchiveError::Invalid("no vectors to train on".into()));
    }
    let nlist = nlist.clamp(1, n);
    if metric == Metric::Cosine {
        for row in sample.chunks_exact_mut(dims) {
            normalize(row);
        }
    }
    let row = |i: usize| &sample[i * dims..(i + 1) * dims];
    let mut rng = Rng(0xD1B5_4A32_D192_ED03);

    // k-means++ with squared L2 (unit vectors make this monotone in cosine).
    let mut centers: Vec<f32> = Vec::with_capacity(nlist * dims);
    centers.extend_from_slice(row(rng.below(n as u64) as usize));
    let mut nearest = vec![f32::INFINITY; n];
    while centers.len() < nlist * dims {
        let last = centers.len() / dims - 1;
        let center = centers[last * dims..(last + 1) * dims].to_vec();
        let updated: Vec<Vec<f32>> = parallel(n, threads, |range| {
            range
                .map(|i| squared_distance(row(i), &center))
                .collect::<Vec<_>>()
        });
        let mut at = 0;
        for chunk in updated {
            for d in chunk {
                nearest[at] = nearest[at].min(d);
                at += 1;
            }
        }
        let total: f64 = nearest.iter().map(|&d| d as f64).sum();
        let pick = if total > 0.0 {
            let mut target = rng.unit() * total;
            let mut chosen = n - 1;
            for (i, &d) in nearest.iter().enumerate() {
                target -= d as f64;
                if target <= 0.0 {
                    chosen = i;
                    break;
                }
            }
            chosen
        } else {
            rng.below(n as u64) as usize
        };
        centers.extend_from_slice(row(pick));
    }

    let mut model = Centroids::new(metric, dims, centers);
    for _ in 0..iterations {
        let partials = parallel(n, threads, |range| {
            let mut sums = vec![0.0_f64; nlist * dims];
            let mut counts = vec![0_u64; nlist];
            for i in range {
                let x = row(i);
                let c = model.nearest_prepared(x) as usize;
                counts[c] += 1;
                for (sum, value) in sums[c * dims..(c + 1) * dims].iter_mut().zip(x) {
                    *sum += *value as f64;
                }
            }
            (sums, counts)
        });
        let mut sums = vec![0.0_f64; nlist * dims];
        let mut counts = vec![0_u64; nlist];
        for (partial_sums, partial_counts) in partials {
            for (a, b) in sums.iter_mut().zip(partial_sums) {
                *a += b;
            }
            for (a, b) in counts.iter_mut().zip(partial_counts) {
                *a += b;
            }
        }
        let mut next = model.data.clone();
        for c in 0..nlist {
            let target = &mut next[c * dims..(c + 1) * dims];
            if counts[c] == 0 {
                // An empty cell is reseeded from a random sample vector.
                target.copy_from_slice(row(rng.below(n as u64) as usize));
            } else {
                for (value, sum) in target.iter_mut().zip(&sums[c * dims..(c + 1) * dims]) {
                    *value = (*sum / counts[c] as f64) as f32;
                }
            }
            if metric == Metric::Cosine {
                normalize(target);
            }
        }
        model = Centroids::new(metric, dims, next);
    }
    Ok(model)
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FileEntry {
    /// Object key under the archive root.
    pub key: String,
    pub size: u64,
    /// Parquet file metadata (Thrift), without the trailing length and magic.
    pub footer: Vec<u8>,
}

/// One row group, wholly inside one cluster.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct GroupEntry {
    pub centroid: u32,
    pub file: u32,
    pub row_group: u32,
    pub rows: u32,
    /// Byte range of the row group's column chunks in the file.
    pub start: u64,
    pub len: u64,
}

pub struct Sidecar {
    pub column: String,
    pub dims: usize,
    pub total_rows: u64,
    pub snapshot_id: i64,
    pub files: Vec<FileEntry>,
    pub groups: Vec<GroupEntry>,
    pub centroids: Centroids,
    /// Per-group max distance from centroid to any vector, using
    /// `Metric::distance`. `bounds[i]` corresponds to `groups[i]`.
    /// `None` for old sidecars that predate the bounds extension.
    pub bounds: Option<Vec<f32>>,
    metadata: Vec<OnceLock<Arc<ParquetMetaData>>>,
    /// `cluster_starts[c]..cluster_starts[c + 1]` indexes `groups`.
    cluster_starts: Vec<u32>,
}

impl Sidecar {
    pub fn new(
        column: String,
        total_rows: u64,
        snapshot_id: i64,
        files: Vec<FileEntry>,
        groups: Vec<GroupEntry>,
        centroids: Centroids,
    ) -> Self {
        Self::with_bounds(
            column,
            total_rows,
            snapshot_id,
            files,
            groups,
            centroids,
            None,
        )
    }

    pub fn with_bounds(
        column: String,
        total_rows: u64,
        snapshot_id: i64,
        files: Vec<FileEntry>,
        groups: Vec<GroupEntry>,
        centroids: Centroids,
        bounds: Option<Vec<f32>>,
    ) -> Self {
        let (groups, bounds) = match bounds {
            Some(b) if b.len() == groups.len() => {
                let mut paired: Vec<(GroupEntry, f32)> = groups.into_iter().zip(b).collect();
                paired.retain(|(g, _)| g.centroid != UNCLUSTERED);
                paired.sort_by_key(|(g, _)| (g.centroid, g.file, g.row_group));
                let (groups, bounds): (Vec<_>, Vec<_>) = paired.into_iter().unzip();
                (groups, Some(bounds))
            }
            _ => {
                let mut groups = groups;
                groups.retain(|g| g.centroid != UNCLUSTERED);
                groups.sort_by_key(|g| (g.centroid, g.file, g.row_group));
                (groups, None)
            }
        };
        let mut cluster_starts = vec![0_u32; centroids.nlist + 1];
        for group in &groups {
            cluster_starts[group.centroid as usize + 1] += 1;
        }
        for c in 0..centroids.nlist {
            cluster_starts[c + 1] += cluster_starts[c];
        }
        Self {
            column,
            dims: centroids.dims,
            total_rows,
            snapshot_id,
            metadata: files.iter().map(|_| OnceLock::new()).collect(),
            files,
            groups,
            centroids,
            bounds,
            cluster_starts,
        }
    }

    pub fn groups_of(&self, centroid: u32) -> &[GroupEntry] {
        let r = self.groups_of_range(centroid);
        &self.groups[r]
    }

    /// The index range into `self.groups` (and `self.bounds`) for `centroid`.
    pub fn groups_of_range(&self, centroid: u32) -> std::ops::Range<usize> {
        let c = centroid as usize;
        self.cluster_starts[c] as usize..self.cluster_starts[c + 1] as usize
    }

    /// The decoded Parquet metadata of a data file, cached.
    pub fn metadata(&self, file: usize) -> Result<Arc<ParquetMetaData>> {
        let cell = &self.metadata[file];
        if let Some(metadata) = cell.get() {
            return Ok(Arc::clone(metadata));
        }
        let metadata = ParquetMetaDataReader::decode_metadata(&self.files[file].footer)
            .map_err(|error| ArchiveError::Corrupt(format!("centroid sidecar footer: {error}")))?;
        Ok(Arc::clone(cell.get_or_init(|| Arc::new(metadata))))
    }

    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(self.centroids.data.len() * 4 + 4096);
        out.extend_from_slice(MAGIC);
        out.extend_from_slice(&VERSION.to_le_bytes());
        out.push(self.centroids.metric.code());
        out.extend_from_slice(&(self.dims as u32).to_le_bytes());
        out.extend_from_slice(&(self.centroids.nlist as u32).to_le_bytes());
        out.extend_from_slice(&self.total_rows.to_le_bytes());
        out.extend_from_slice(&self.snapshot_id.to_le_bytes());
        out.extend_from_slice(&(self.column.len() as u16).to_le_bytes());
        out.extend_from_slice(self.column.as_bytes());
        out.extend_from_slice(&(self.files.len() as u32).to_le_bytes());
        for file in &self.files {
            out.extend_from_slice(&(file.key.len() as u16).to_le_bytes());
            out.extend_from_slice(file.key.as_bytes());
            out.extend_from_slice(&file.size.to_le_bytes());
            out.extend_from_slice(&(file.footer.len() as u32).to_le_bytes());
            out.extend_from_slice(&file.footer);
        }
        out.extend_from_slice(&(self.groups.len() as u32).to_le_bytes());
        for group in &self.groups {
            out.extend_from_slice(&group.centroid.to_le_bytes());
            out.extend_from_slice(&group.file.to_le_bytes());
            out.extend_from_slice(&group.row_group.to_le_bytes());
            out.extend_from_slice(&group.rows.to_le_bytes());
            out.extend_from_slice(&group.start.to_le_bytes());
            out.extend_from_slice(&group.len.to_le_bytes());
        }
        for value in &self.centroids.data {
            out.extend_from_slice(&value.to_le_bytes());
        }
        if let Some(bounds) = &self.bounds {
            let payload_end = out.len();
            out.extend_from_slice(BOUNDS_MAGIC);
            let mut bounds_bytes = Vec::with_capacity(bounds.len() * 4);
            for value in bounds {
                bounds_bytes.extend_from_slice(&value.to_le_bytes());
            }
            out.extend_from_slice(&bounds_bytes);
            use sha2::{Digest, Sha256};
            let mut hasher = Sha256::new();
            hasher.update(BOUNDS_MAGIC);
            hasher.update(&out[..payload_end]);
            hasher.update(&bounds_bytes);
            let digest = hasher.finalize();
            out.extend_from_slice(&digest);
        }
        out
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut cursor = Cursor { bytes, at: 0 };
        if cursor.take(8)? != MAGIC {
            return Err(corrupt("bad magic"));
        }
        let version = cursor.u32()?;
        if version != VERSION {
            return Err(corrupt(format!("unsupported version {version}")));
        }
        let metric = Metric::from_code(cursor.take(1)?[0]).ok_or_else(|| corrupt("bad metric"))?;
        let dims = cursor.u32()? as usize;
        let nlist = cursor.u32()? as usize;
        let total_rows = cursor.u64()?;
        let snapshot_id = cursor.u64()? as i64;
        let column_len = cursor.u16()? as usize;
        let column = String::from_utf8(cursor.take(column_len)?.to_vec())
            .map_err(|_| corrupt("column is not UTF-8"))?;
        let file_count = cursor.u32()? as usize;
        let mut files = Vec::with_capacity(file_count.min(1 << 16));
        for _ in 0..file_count {
            let key_len = cursor.u16()? as usize;
            let key = String::from_utf8(cursor.take(key_len)?.to_vec())
                .map_err(|_| corrupt("key is not UTF-8"))?;
            let size = cursor.u64()?;
            let footer_len = cursor.u32()? as usize;
            files.push(FileEntry {
                key,
                size,
                footer: cursor.take(footer_len)?.to_vec(),
            });
        }
        let group_count = cursor.u32()? as usize;
        let mut groups = Vec::with_capacity(group_count.min(1 << 24));
        for _ in 0..group_count {
            groups.push(GroupEntry {
                centroid: cursor.u32()?,
                file: cursor.u32()?,
                row_group: cursor.u32()?,
                rows: cursor.u32()?,
                start: cursor.u64()?,
                len: cursor.u64()?,
            });
        }
        let matrix = cursor.take(nlist * dims * 4)?;
        let data = matrix
            .as_chunks::<4>()
            .0
            .iter()
            .map(|b| f32::from_le_bytes(*b))
            .collect();
        if groups
            .iter()
            .any(|g| g.centroid as usize >= nlist || g.file as usize >= files.len())
        {
            return Err(corrupt("directory entry out of range"));
        }
        let payload_end = cursor.at;
        let bounds = if cursor.at + 8 <= cursor.bytes.len()
            && &cursor.bytes[cursor.at..cursor.at + 8] == BOUNDS_MAGIC
        {
            cursor.at += 8;
            let expected = group_count * 4;
            if cursor.at + expected > cursor.bytes.len() {
                return Err(corrupt("truncated bounds section"));
            }
            let bounds_bytes = cursor.take(expected)?;
            if cursor.at + 32 > cursor.bytes.len() {
                return Err(corrupt("truncated bounds digest"));
            }
            let stored_digest = cursor.take(32)?;
            use sha2::{Digest, Sha256};
            let mut hasher = Sha256::new();
            hasher.update(BOUNDS_MAGIC);
            hasher.update(&cursor.bytes[..payload_end]);
            hasher.update(bounds_bytes);
            let computed = hasher.finalize();
            if computed.as_slice() == stored_digest {
                Some(
                    bounds_bytes
                        .as_chunks::<4>()
                        .0
                        .iter()
                        .map(|b| f32::from_le_bytes(*b))
                        .collect(),
                )
            } else {
                None
            }
        } else {
            None
        };
        Ok(Self::with_bounds(
            column,
            total_rows,
            snapshot_id,
            files,
            groups,
            Centroids::new(metric, dims, data),
            bounds,
        ))
    }
}

fn corrupt(message: impl std::fmt::Display) -> ArchiveError {
    ArchiveError::Corrupt(format!("centroids.bin: {message}"))
}

struct Cursor<'a> {
    bytes: &'a [u8],
    at: usize,
}

impl<'a> Cursor<'a> {
    fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        let end = self
            .at
            .checked_add(n)
            .filter(|end| *end <= self.bytes.len())
            .ok_or_else(|| corrupt("truncated"))?;
        let out = &self.bytes[self.at..end];
        self.at = end;
        Ok(out)
    }

    fn u16(&mut self) -> Result<u16> {
        Ok(u16::from_le_bytes(self.take(2)?.try_into().unwrap()))
    }

    fn u32(&mut self) -> Result<u32> {
        Ok(u32::from_le_bytes(self.take(4)?.try_into().unwrap()))
    }

    fn u64(&mut self) -> Result<u64> {
        Ok(u64::from_le_bytes(self.take(8)?.try_into().unwrap()))
    }
}

/// The footer of a whole Parquet file (Thrift metadata only).
pub fn footer_of(file: &[u8]) -> Result<Vec<u8>> {
    let n = file.len();
    if n < 12 || &file[n - 4..] != b"PAR1" {
        return Err(ArchiveError::Corrupt("not a Parquet file".into()));
    }
    let len = u32::from_le_bytes(file[n - 8..n - 4].try_into().unwrap()) as usize;
    if len + 8 > n {
        return Err(ArchiveError::Corrupt("bad Parquet footer length".into()));
    }
    Ok(file[n - 8 - len..n - 8].to_vec())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn blob(count: usize, dims: usize, centers: &[Vec<f32>]) -> Vec<f32> {
        let mut rng = Rng(7);
        let mut out = Vec::new();
        for i in 0..count {
            let center = &centers[i % centers.len()];
            for value in center.iter().take(dims) {
                out.push(value + (rng.unit() as f32 - 0.5) * 0.05);
            }
        }
        out
    }

    #[test]
    fn k_means_recovers_separated_clusters_in_every_metric() {
        let centers = vec![
            vec![1.0, 0.0, 0.0, 0.0],
            vec![0.0, 1.0, 0.0, 0.0],
            vec![0.0, 0.0, 1.0, 0.0],
            vec![0.0, 0.0, 0.0, 1.0],
        ];
        let data = blob(400, 4, &centers);
        for metric in [Metric::Cosine, Metric::Euclidean, Metric::Dot] {
            let model = train(data.clone(), 4, 4, metric, 8, 2).unwrap();
            assert_eq!(model.nlist, 4);
            let mut ids: Vec<u32> = centers.iter().map(|c| model.assign(c)).collect();
            ids.sort_unstable();
            ids.dedup();
            assert_eq!(ids.len(), 4, "{metric:?} separates the four blobs");
            if metric == Metric::Cosine {
                for c in 0..4 {
                    let norm = dot(model.centroid(c), model.centroid(c));
                    assert!((norm - 1.0).abs() < 1e-4);
                }
            }
            // The probe order starts with the assigned centroid.
            for center in &centers {
                assert_eq!(model.probe(center, 2)[0], model.assign(center));
            }
        }
    }

    #[test]
    fn metrics_agree_with_the_wire_definitions() {
        let a = [1.0, 2.0, 3.0];
        let b = [3.0, 2.0, 1.0];
        assert!((Metric::Euclidean.distance(&a, &b) - 8.0).abs() < 1e-6);
        assert!((Metric::Dot.distance(&a, &b) + 10.0).abs() < 1e-6);
        assert!((Metric::Cosine.distance(&a, &b) - (1.0 - 10.0 / 14.0)).abs() < 1e-6);
        assert!((Metric::Cosine.distance(&a, &a)).abs() < 1e-6);
    }

    #[test]
    fn the_reservoir_is_bounded_and_the_defaults_follow_the_order() {
        let mut reservoir = Reservoir::new(2, 10);
        for i in 0..1000 {
            reservoir.push(&[i as f32, 0.0]);
            reservoir.push(&[0.0]); // wrong dimensions are ignored
        }
        assert_eq!(reservoir.len(), 10);
        assert_eq!(default_nlist(1_000_000), 1000);
        assert_eq!(default_nlist(10_000_000), 3162);
        assert_eq!(default_nlist(1), 1);
        assert_eq!(default_nlist(u64::MAX / 2), 4096);
        assert_eq!(sample_size(1024, 1_000_000), 32_768);
        assert_eq!(sample_size(4096, 10_000_000), 131_072);
        assert_eq!(sample_size(4, 50), 50);
    }

    #[test]
    fn the_sidecar_round_trips() {
        let centroids = Centroids::new(Metric::Euclidean, 2, vec![0.0, 0.0, 5.0, 5.0, 9.0, 9.0]);
        let groups = vec![
            GroupEntry {
                centroid: 2,
                file: 0,
                row_group: 1,
                rows: 4,
                start: 100,
                len: 50,
            },
            GroupEntry {
                centroid: 0,
                file: 0,
                row_group: 0,
                rows: 3,
                start: 4,
                len: 96,
            },
            GroupEntry {
                centroid: UNCLUSTERED,
                file: 0,
                row_group: 2,
                rows: 1,
                start: 150,
                len: 8,
            },
        ];
        let files = vec![FileEntry {
            key: "ns/inc/table/data/a.parquet".into(),
            size: 200,
            footer: vec![1, 2, 3],
        }];
        let sidecar = Sidecar::new("vector".into(), 8, 42, files, groups, centroids.clone());
        assert_eq!(sidecar.groups.len(), 2);
        assert!(sidecar.bounds.is_none());
        let decoded = Sidecar::decode(&sidecar.encode()).unwrap();
        assert_eq!(decoded.column, "vector");
        assert_eq!(decoded.snapshot_id, 42);
        assert_eq!(decoded.total_rows, 8);
        assert_eq!(decoded.centroids, centroids);
        assert_eq!(decoded.groups, sidecar.groups);
        assert_eq!(decoded.files, sidecar.files);
        assert!(decoded.bounds.is_none());
        assert_eq!(decoded.groups_of(0).len(), 1);
        assert_eq!(decoded.groups_of(1).len(), 0);
        assert_eq!(decoded.groups_of(2)[0].start, 100);
        let bytes = sidecar.encode();
        assert!(Sidecar::decode(&bytes[..bytes.len() - 1]).is_err());
        assert!(Sidecar::decode(b"nope").is_err());
    }

    #[test]
    fn sidecar_with_bounds_round_trips() {
        let centroids = Centroids::new(Metric::Euclidean, 2, vec![0.0, 0.0, 5.0, 5.0]);
        let groups = vec![
            GroupEntry {
                centroid: 0,
                file: 0,
                row_group: 0,
                rows: 3,
                start: 4,
                len: 96,
            },
            GroupEntry {
                centroid: 1,
                file: 0,
                row_group: 1,
                rows: 4,
                start: 100,
                len: 50,
            },
        ];
        let bounds = vec![1.5_f32, 2.5];
        let files = vec![FileEntry {
            key: "ns/inc/table/data/a.parquet".into(),
            size: 200,
            footer: vec![1, 2, 3],
        }];
        let sidecar = Sidecar::with_bounds(
            "vector".into(),
            7,
            43,
            files,
            groups,
            centroids.clone(),
            Some(bounds.clone()),
        );
        assert_eq!(sidecar.bounds.as_ref().unwrap(), &bounds);
        let decoded = Sidecar::decode(&sidecar.encode()).unwrap();
        assert_eq!(decoded.bounds.as_ref().unwrap(), &bounds);
        assert_eq!(decoded.groups, sidecar.groups);
    }

    #[test]
    fn dist_bounds_euclidean() {
        let b = DistBounds::compute(Metric::Euclidean, 100.0_f64, 25.0, 0.0, 0.0, 4);
        assert!(b.lower <= 25.0 && b.lower > 24.9, "lower: {}", b.lower);
        assert!(b.upper >= 225.0 && b.upper < 226.0, "upper: {}", b.upper);
    }

    #[test]
    fn dist_bounds_cosine() {
        let b = DistBounds::compute(Metric::Cosine, 0.5_f64, 0.1, 0.0, 0.0, 4);
        let expected_lo = (0.5_f64.sqrt() - 0.1_f64.sqrt()).max(0.0).powi(2);
        let expected_hi = (0.5_f64.sqrt() + 0.1_f64.sqrt()).powi(2);
        assert!(
            b.lower as f64 <= expected_lo + 1e-9,
            "lower: {} > {}",
            b.lower,
            expected_lo
        );
        assert!(
            b.upper as f64 >= expected_hi - 1e-9,
            "upper: {} < {}",
            b.upper,
            expected_hi
        );
    }

    #[test]
    fn dist_bounds_dot() {
        let d_qc = -10.0_f64;
        let max_r = 2.0_f32;
        let q_norm = 3.0_f64;
        let b = DistBounds::compute(Metric::Dot, d_qc, max_r, q_norm, 1.0, 4);
        let exact_lo = d_qc - 3.0 * 2.0;
        let exact_hi = d_qc + 3.0 * 2.0;
        assert!(
            (b.lower as f64) <= exact_lo + 1e-9,
            "lower {} > exact {}",
            b.lower,
            exact_lo
        );
        assert!(
            (b.upper as f64) >= exact_hi - 1e-9,
            "upper {} < exact {}",
            b.upper,
            exact_hi
        );
    }

    #[test]
    fn dist_bounds_non_finite_fallback() {
        let b = DistBounds::compute(Metric::Euclidean, f64::NAN, 1.0, 0.0, 0.0, 4);
        assert!(b.lower == f32::NEG_INFINITY);
        assert!(b.upper == f32::INFINITY);
        let b = DistBounds::compute(Metric::Dot, 1.0_f64, f32::INFINITY, 1.0, 0.0, 4);
        assert!(b.lower == f32::NEG_INFINITY);
        assert!(b.upper == f32::INFINITY);
    }

    #[test]
    fn f64_to_f32_up_never_rounds_down() {
        assert!(f64_to_f32_up(1e-45_f64) > 0.0_f32);
        assert_eq!(f64_to_f32_up(0.0), 0.0_f32);
        assert_eq!(f64_to_f32_up(1.0), 1.0_f32);
        let tiny = 1e-22_f64;
        let r = f64_to_f32_up(tiny);
        assert!(r as f64 >= tiny, "r={r} < {tiny}");
    }
}
