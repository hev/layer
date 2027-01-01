# Local compaction spill

Compaction's stable external sort is private to this crate. Run files are
scoped to one invocation and never uploaded or reopened across processes;
there is no persistent format migration or API/SDK change.

Each logical run is a directory of consecutive, independently checksummed zstd
level-1 frames, each covering at most 8 MiB of uncompressed record bytes. Inside
the frames,
records contain little-endian u64 ID and payload lengths followed by UTF-8 ID
and opaque payload bytes. Every merge pass finishes its compression frame and
flushes the underlying file before opening it. At most 16 input runs are open;
decoder windows are capped at 8 MiB. Consumed chunks are closed and removed
immediately, including while a multi-GiB logical run feeds the clustered sort.
This avoids retaining a whole large input run alongside its output. Exhausted
run directories are removed too. The
scoped temporary directory cleans partial runs on errors.

Mutation payloads use a private tagged binary encoding of mutation kind, row
stamps, embedding profile and recursive JSON values. Arrays of floats use byte-planed
little-endian f32 only when every value widens back to the exact original f64
bits. Other floats use f64, integers retain their signed/unsigned ranges, and
nested attributes retain JSON types. No lossy vector quantization is involved.
The clustered sort already carries raw f32 vectors; its full records now also
benefit from byte planes and run compression. Byte planes group byte 0 of every
float, then byte 1, byte 2 and byte 3, exposing repeated exponent bytes to zstd
without losing bits. BM25's opaque payloads are compressed too.

The stable in-run sort, chronological grouping of merge runs, and run-index
tie break are unchanged. Equal IDs replay in their original order, preserving
base/upsert/patch/delete semantics. Memory remains bounded by the configured
sort budget, one record per merge input, decoder windows and one current row. Chunking bounds retained consumed disk to at most one
8 MiB frame per active reader, independently of logical run size.
Corrupt record lengths above 256 MiB are rejected before allocating; oversized
rows fail rather than allocating from an arbitrary damaged length.

## Local receipt workload

`examples/spill_disk.rs` generates deterministic dense signed f32 vectors with
1024 dimensions (the same generator as `compact_rss`), 500 bytes of text per
row, and runs both mutation and clustered sorts with the default 32 MiB budget.
It validates every row's order/stamp and the final row count. Cluster IDs cycle
across 256 buckets to exercise the second sort; centroid training, network,
WAL storage, and Parquet output are deliberately excluded from these spill-only
measurements. Attributes are compressible text, not random encrypted bytes.

Build with `cargo build -p layer-archive --example spill_disk --release`.
Run `TMPDIR=<empty-directory> /usr/bin/time -v target/release/examples/spill_disk
1000000` and sample the sum of temporary files' `st_blocks * 512` every 100 ms.
Measure baseline with the identical driver in `baseline` mode, replacing its
`compact_spill` module with the version at commit
`a147e11e` (uncompressed runs, original retention). That mode uses the original
JSON mutation payloads. Both measurements include row generation and both merge
passes in elapsed time and process peak RSS. See the PR for Oven receipts.

This is an internal storage optimization. Public docs, OpenAPI, generated
clients and consumers require no changes; no public contract changes.
