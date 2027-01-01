//! A byte-bounded cache of the data-file ranges cold ANN queries read.
//!
//! Data files are written once under a unique key and never rewritten, so a
//! `(key, range)` is immutable and safe to share across queries and
//! snapshots. Concurrent queries that want the same range wait on one fetch
//! (single-flight) instead of each pulling it from the object store: at
//! `nprobe=32` a cold query moves tens to hundreds of MiB, so overlapping
//! queries otherwise multiply the bandwidth and connection load.
use std::collections::HashMap;
use std::future::Future;
use std::sync::{Arc, Mutex, OnceLock};

use bytes::Bytes;
use tokio::sync::OnceCell;

type Key = (String, u64, u64);

struct Slot {
    cell: Arc<OnceCell<Bytes>>,
    /// Bytes accounted once the fetch lands; 0 while in flight.
    size: usize,
    /// Recency tick; higher is newer.
    used: u64,
}

#[derive(Default)]
struct State {
    slots: HashMap<Key, Slot>,
    bytes: usize,
    tick: u64,
}

pub struct RangeCache {
    capacity: usize,
    state: Mutex<State>,
    hits: std::sync::atomic::AtomicU64,
    misses: std::sync::atomic::AtomicU64,
}

impl RangeCache {
    pub fn new(capacity: usize) -> Self {
        Self {
            capacity,
            state: Mutex::new(State::default()),
            hits: Default::default(),
            misses: Default::default(),
        }
    }

    /// The process-wide cache, sized by `LAYER_ARCHIVE_COLD_RANGE_CACHE_MB`
    /// (default 256; `0` turns it off).
    pub fn global() -> &'static RangeCache {
        static CACHE: OnceLock<RangeCache> = OnceLock::new();
        CACHE.get_or_init(|| {
            let megabytes = std::env::var("LAYER_ARCHIVE_COLD_RANGE_CACHE_MB")
                .ok()
                .and_then(|value| value.parse::<usize>().ok())
                .unwrap_or(256);
            RangeCache::new(megabytes * 1024 * 1024)
        })
    }

    /// `(hits, misses)` so far.
    pub fn counters(&self) -> (u64, u64) {
        use std::sync::atomic::Ordering::Relaxed;
        (self.hits.load(Relaxed), self.misses.load(Relaxed))
    }

    /// The range's bytes, from the cache or from `fetch`, which runs once
    /// however many callers ask at the same time.
    pub async fn get<E, F, Fut>(
        &self,
        key: &str,
        start: u64,
        end: u64,
        fetch: F,
    ) -> Result<Bytes, E>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<Bytes, E>>,
    {
        use std::sync::atomic::Ordering::Relaxed;
        // A range bigger than the whole cache is never kept.
        if self.capacity == 0 || (end - start) as usize > self.capacity {
            self.misses.fetch_add(1, Relaxed);
            return fetch().await;
        }
        let key: Key = (key.to_string(), start, end);
        let cell = {
            let mut state = self.state.lock().unwrap();
            state.tick += 1;
            let tick = state.tick;
            let slot = state.slots.entry(key.clone()).or_insert_with(|| Slot {
                cell: Arc::new(OnceCell::new()),
                size: 0,
                used: tick,
            });
            slot.used = tick;
            Arc::clone(&slot.cell)
        };
        let mut fetched = false;
        let result = cell
            .get_or_try_init(|| {
                fetched = true;
                fetch()
            })
            .await
            .cloned();
        if fetched {
            self.misses.fetch_add(1, Relaxed);
        } else {
            self.hits.fetch_add(1, Relaxed);
        }
        let mut state = self.state.lock().unwrap();
        match &result {
            Ok(bytes) if fetched => {
                if let Some(slot) = state.slots.get_mut(&key) {
                    slot.size = bytes.len();
                    state.bytes += bytes.len();
                }
                while state.bytes > self.capacity {
                    // Evict the least recently used landed entry.
                    let Some(oldest) = state
                        .slots
                        .iter()
                        .filter(|(_, slot)| slot.size > 0)
                        .min_by_key(|(_, slot)| slot.used)
                        .map(|(key, _)| key.clone())
                    else {
                        break;
                    };
                    if let Some(slot) = state.slots.remove(&oldest) {
                        state.bytes -= slot.size;
                    }
                }
            }
            // Do not keep a slot whose fetch failed; the next caller retries.
            Err(_) if state.slots.get(&key).is_some_and(|slot| slot.size == 0) => {
                state.slots.remove(&key);
            }
            _ => {}
        }
        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[tokio::test]
    async fn concurrent_callers_share_one_fetch_and_later_ones_hit() {
        let cache = Arc::new(RangeCache::new(1 << 20));
        let fetches = Arc::new(AtomicUsize::new(0));
        let mut tasks = Vec::new();
        for _ in 0..8 {
            let (cache, fetches) = (cache.clone(), fetches.clone());
            tasks.push(tokio::spawn(async move {
                cache
                    .get::<(), _, _>("f", 0, 4, || async move {
                        fetches.fetch_add(1, Ordering::SeqCst);
                        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
                        Ok(Bytes::from_static(b"abcd"))
                    })
                    .await
            }));
        }
        for task in tasks {
            assert_eq!(task.await.unwrap().unwrap(), Bytes::from_static(b"abcd"));
        }
        assert_eq!(fetches.load(Ordering::SeqCst), 1);
        assert_eq!(cache.counters(), (7, 1));
    }

    #[tokio::test]
    async fn the_least_recently_used_range_is_evicted_and_errors_are_not_kept() {
        let cache = RangeCache::new(8);
        for (n, key) in ["a", "b", "c"].into_iter().enumerate() {
            let bytes = Bytes::from(vec![n as u8; 4]);
            cache
                .get::<(), _, _>(key, 0, 4, || async { Ok(bytes) })
                .await
                .unwrap();
        }
        // "a" was evicted: asking again fetches again.
        let refetched = AtomicUsize::new(0);
        cache
            .get::<(), _, _>("a", 0, 4, || async {
                refetched.fetch_add(1, Ordering::SeqCst);
                Ok(Bytes::from(vec![9; 4]))
            })
            .await
            .unwrap();
        assert_eq!(refetched.load(Ordering::SeqCst), 1);
        let failed: Result<Bytes, &str> = cache.get("z", 0, 4, || async { Err("boom") }).await;
        assert!(failed.is_err());
        let ok = cache
            .get::<&str, _, _>("z", 0, 4, || async { Ok(Bytes::from_static(b"zzzz")) })
            .await
            .unwrap();
        assert_eq!(ok, Bytes::from_static(b"zzzz"));
    }
}
