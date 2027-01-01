# Archive BM25 analyzer

The analyzer uses the Luxir default full-text chain with the Unicode 15.1 word segmenter and normalizer, followed by Krovetz stemming. These sources are pinned to Luxir revision `89dbd3d40f56452e6ae6da6216f7dccc09e52541`. The stemmer uses the standard C++ unordered set in this build. The uni-algo headers are the subset used by the adapter, from uni-algo v1.2.0 with Luxir's word-only newline fix applied. The accompanying licenses cover those sources.

Keep this copy in sync when Layer changes the Luxir analyzer. An archive analyzer change requires a new sidecar version and snapshot compaction.

A gateway build with the archive crate requires a C++20 compiler. The analyzer runs in process during archive compaction and query execution.
