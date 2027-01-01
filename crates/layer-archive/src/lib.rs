//! The Layer index archive: a namespace as an open, Arrow-compatible table
//! in the customer's object storage.
//!
//! - [`schema`]: the typed namespace schema and its Arrow mapping (the
//!   contract), inference and evolution rules. No I/O.
//! - [`rows`]: rows to and from Arrow record batches, and the logical size.
//! - [`manifest`]: `_layer.json`, written by compare-and-swap.
//! - [`iceberg`], [`files`]: the Iceberg v2 / Parquet table.
//! - [`export`]: backfill a namespace from its engine into a snapshot.
//! - [`restore`]: rebuild a namespace in an empty engine from a snapshot.
//! - [`runs`]: per-run records with phase timings.
//!
//! Layout under `<archive-url>/<namespace>/`:
//!
//! ```text
//! _layer.json                              manifest (compare-and-swap)
//! _runs/<run-id>.json                      export and restore run records
//! <incarnation>/
//!   table/metadata/v1.metadata.json        Iceberg metadata, create-only
//!   table/metadata/version-hint.text       hint, not authoritative
//!   table/metadata/*.avro                  manifest lists and manifests
//!   table/data/<uuid>.parquet              data files
//! ```
pub mod bm25_sidecar;
pub mod centroids;
pub mod cold_bm25;
pub mod cold_query;
pub mod compact;
mod compact_spill;
pub mod engine;
pub mod export;
pub mod files;
pub mod fleet;
mod forward;
pub mod iceberg;
pub mod manifest;
pub mod range_cache;
pub mod restore;
pub mod rows;
pub mod runs;
pub mod schema;
mod spill_codec;
pub mod store;
mod value_counts;
pub mod wal;

pub use store::{ArchiveError, ArchiveStore};
