//! Randomized exactness checks for the cold two-phase BM25 search: every
//! result must equal a brute-force scan of the same posting lists, bit for bit.
use super::*;
use crate::bm25_sidecar::{
    fwd_key, test_term_object, test_term_object_dense, DenseRows, DENSE_CHUNK,
};
use crate::forward::{
    encode_record, fixture, object_key, CommonBuilder, CommonTable, ForwardIndex,
};

type Posting = (u32, u32, u16);

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut x = self.0;
        x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        x ^ (x >> 31)
    }

    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }

    fn chance(&mut self, p: f64) -> bool {
        (self.next() >> 11) as f64 / (1u64 << 53) as f64 <= p
    }
}

async fn write_v4(
    store: &ArchiveStore,
    word: &str,
    postings: &[Posting],
    avg: f64,
) -> (String, Term) {
    let (object, term) = test_term_object(word, postings.iter().copied(), avg);
    let key = format!("parity/postings/{word}");
    store.put(&key, object).await.unwrap();
    (key, term)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn randomized_cold_search_matches_brute_force_bit_for_bit() {
    let mut rng = Rng(0xA17_1337);
    let mut covered_waves = [0usize; 9];
    let mut skipped_blocks = 0usize;
    let mut table_runs = 0usize;
    let mut inline_runs = 0usize;
    let trials = if cfg!(debug_assertions) { 8 } else { 32 };
    for trial in 0..trials {
        let objects = Arc::new(Store::default());
        let store = ArchiveStore::new(objects.clone(), "s3://local/parity");
        // Mid-frequency terms need several million rows to exceed the inline limit.
        let mid = trial % 4 == 1 && !cfg!(debug_assertions);
        let rows = if mid {
            4_200_000
        } else {
            900_000 + rng.below(300_000) as u32
        };
        let mut lengths: Vec<u16> = (0..rows)
            .map(|_| {
                if trial % 7 == 3 {
                    90
                } else {
                    8 + rng.below(220) as u16
                }
            })
            .collect();
        // One document repeats every term beyond what a table byte holds.
        let heavy = rng.below(u64::from(rows)) as u32;
        lengths[heavy as usize] = 400;
        let avg = lengths.iter().map(|&l| f64::from(l)).sum::<f64>() / f64::from(rows);
        let terms = if mid { 4 } else { 1 + rng.below(7) as usize };
        let mut lists: Vec<Vec<Posting>> = Vec::new();
        let hot: Vec<u32> = (0..30).map(|_| rng.below(u64::from(rows)) as u32).collect();
        for t in 0..terms {
            // Stopwords, mid-frequency words, rare words and tiny lists.
            let p = if mid {
                [0.6, 0.24, 0.2, 0.03][t]
            } else {
                [0.7, 0.5, 0.35, 0.08, 0.02, 0.003, 0.0001][rng.below(7) as usize]
            };
            let constant = trial % 7 == 3;
            let mut list: Vec<Posting> = Vec::new();
            for doc in 0..rows {
                if !(rng.chance(p) || (t % 2 == 0 && hot.contains(&doc))) {
                    continue;
                }
                let len = lengths[doc as usize];
                let tf = if doc == heavy {
                    300
                } else if constant {
                    1
                } else {
                    let mut tf = 1;
                    while rng.chance(0.3 + p * 0.3) && tf < u32::from(len) {
                        tf += 1;
                    }
                    tf
                };
                list.push((doc, tf, len));
            }
            if list.is_empty() {
                list.push((rng.below(u64::from(rows)) as u32, 1, 10));
                let doc = list[0].0;
                list[0].2 = lengths[doc as usize];
            }
            lists.push(list);
        }
        let mut lookups = Vec::new();
        for (i, list) in lists.iter().enumerate() {
            lookups.push(write_v4(&store, &format!("t{i}"), list, avg).await);
        }
        // The densest lists form the forward table, as the compactor writes it.
        let mut order: Vec<usize> = (0..terms).collect();
        order.sort_by_key(|&i| std::cmp::Reverse(lists[i].len()));
        let dense: Vec<usize> = order.into_iter().take(1 + trial % 3).collect();
        let words: Vec<String> = dense.iter().map(|i| format!("t{i}")).collect();
        let mut big = Vec::new();
        for (ordinal, &i) in dense.iter().enumerate() {
            big.extend(
                lists[i]
                    .iter()
                    .filter(|p| p.1 >= 255)
                    .map(|p| (p.0, ordinal as u8, p.1)),
            );
        }
        big.sort_unstable();
        for (chunk, start) in (0..rows as usize).step_by(DENSE_CHUNK).enumerate() {
            let end = (start + DENSE_CHUNK).min(rows as usize);
            let mut bytes = Vec::new();
            for doc in start..end {
                for &i in &dense {
                    let at = lists[i].partition_point(|p| p.0 < doc as u32);
                    let tf = lists[i]
                        .get(at)
                        .filter(|p| p.0 == doc as u32)
                        .map_or(0, |p| p.1);
                    bytes.push(tf.min(255) as u8);
                }
            }
            store
                .put(&fwd_key("parity", 0, chunk), bytes)
                .await
                .unwrap();
        }
        let forward = two_phase::Forward {
            root: "parity",
            field: 0,
            words: &words,
            big: &big,
        };
        // The same terms with the inline dense rows the compactor writes.
        let columns: Vec<Vec<u8>> = dense
            .iter()
            .map(|&i| {
                let mut column = vec![0u8; rows as usize];
                for p in &lists[i] {
                    column[p.0 as usize] = p.1.min(255) as u8;
                }
                column
            })
            .collect();
        let inline = DenseRows {
            columns: columns.iter().map(Vec::as_slice).collect(),
            big: &big,
        };
        let mut inline_lookups = Vec::new();
        for (i, list) in lists.iter().enumerate() {
            let word = format!("t{i}");
            let (object, term) =
                test_term_object_dense(&word, list.iter().copied(), avg, Some(&inline));
            let key = format!("parity/inline/postings/{word}");
            store.put(&key, object).await.unwrap();
            inline_runs += usize::from(term.ext > 0);
            inline_lookups.push((key, term));
        }
        for k in [1, 3, 10, 50] {
            let expected = brute_postings(
                rows,
                avg,
                &lists.iter().map(Vec::as_slice).collect::<Vec<_>>(),
            );
            objects.posting_ranges.store(0, Relaxed);
            objects.posting_bytes.store(0, Relaxed);
            let (hits, _, ranges, waves) =
                two_phase::search_waves(&store, lookups.clone(), rows, avg, k, false, None)
                    .await
                    .unwrap();
            let counted = objects.posting_ranges.load(Relaxed);
            let counted_bytes = objects.posting_bytes.load(Relaxed);
            let (with_table, _, _, table_waves) = two_phase::search_waves(
                &store,
                lookups.clone(),
                rows,
                avg,
                k,
                false,
                Some(&forward),
            )
            .await
            .unwrap();
            assert!(
                with_table == expected[..k.min(expected.len())],
                "forward table: trial {trial} k {k} terms {terms}"
            );
            // Extra waves read deeper tier levels, whole terms, the block index of a
            // dense term, and verify further candidates against a higher threshold.
            assert!(table_waves <= 8);
            table_runs += 1;
            let (with_rows, _, rows_ranges, rows_waves) = two_phase::search_waves(
                &store,
                inline_lookups.clone(),
                rows,
                avg,
                k,
                false,
                Some(&forward),
            )
            .await
            .unwrap();
            assert!(
                with_rows == expected[..k.min(expected.len())],
                "inline rows: trial {trial} k {k} terms {terms}"
            );
            assert!(
                rows_ranges <= 64 && rows_waves <= 8,
                "inline rows: {rows_ranges} ranges, {rows_waves} waves, trial {trial} k {k} terms {terms}"
            );
            // Without a forward table the rows are skipped, not trusted.
            let (without_table, _, _, _) =
                two_phase::search_waves(&store, inline_lookups.clone(), rows, avg, k, false, None)
                    .await
                    .unwrap();
            assert!(
                without_table == expected[..k.min(expected.len())],
                "inline rows without a table: trial {trial} k {k} terms {terms}"
            );
            assert!(
                hits == expected[..k.min(expected.len())],
                "trial {trial} k {k} terms {terms}"
            );
            assert_eq!(ranges, counted);
            assert!(waves <= 8);
            covered_waves[waves] += 1;
            let full: usize = lookups
                .iter()
                .map(|(_, t)| (t.end - t.start) as usize)
                .sum();
            skipped_blocks += usize::from(counted_bytes < full);
        }
    }
    eprintln!("forward-table runs {table_runs}, terms with inline rows {inline_runs}");
    assert!(inline_runs > 0, "inline rows not exercised");
    eprintln!(
        "waves histogram {covered_waves:?}, searches below the full list size {skipped_blocks}"
    );
    assert!(
        cfg!(debug_assertions) || covered_waves[3..].iter().sum::<usize>() > 0,
        "verification wave not exercised"
    );
    assert!(covered_waves[2] > 0);
}

/// The Wave 14 failure: a multi-chunk dense forward table with many scattered
/// candidates used to spend over 64 Range GETs. The ceiling is hard now, and
/// the answer stays bit for bit the brute-force one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dense_forward_table_across_chunks_stays_within_the_range_ceiling() {
    let mut rng = Rng(0x14B_C0DE);
    let rows = 3 * DENSE_CHUNK as u32 + 123_457;
    let objects = Arc::new(Store::default());
    let store = ArchiveStore::new(objects.clone(), "s3://local/parity");
    let lengths: Vec<u16> = (0..rows).map(|_| 8 + rng.below(220) as u16).collect();
    let avg = lengths.iter().map(|&l| f64::from(l)).sum::<f64>() / f64::from(rows);
    // Four dense terms and four rarer ones; the rare ones share a few
    // documents with the dense ones, scattered over every chunk.
    let shares = [0.6, 0.45, 0.3, 0.2, 0.02, 0.004, 0.001, 0.0002];
    let hot: Vec<u32> = (0..400)
        .map(|_| rng.below(u64::from(rows)) as u32)
        .collect();
    let mut lists: Vec<Vec<Posting>> = Vec::new();
    for (t, &p) in shares.iter().enumerate() {
        let mut list = Vec::new();
        for doc in 0..rows {
            let wanted = rng.chance(p) || (t >= 3 && hot.contains(&doc) && rng.chance(0.5));
            if !wanted {
                continue;
            }
            let len = lengths[doc as usize];
            let mut tf = 1;
            while rng.chance(0.25 + p * 0.3) && tf < u32::from(len) {
                tf += 1;
            }
            list.push((doc, tf, len));
        }
        lists.push(list);
    }
    let mut lookups = Vec::new();
    for (i, list) in lists.iter().enumerate() {
        lookups.push(write_v4(&store, &format!("t{i}"), list, avg).await);
    }
    let dense = 4;
    let words: Vec<String> = (0..dense).map(|i| format!("t{i}")).collect();
    for (chunk, start) in (0..rows as usize).step_by(DENSE_CHUNK).enumerate() {
        let end = (start + DENSE_CHUNK).min(rows as usize);
        let mut bytes = vec![0u8; (end - start) * dense];
        for (ordinal, list) in lists.iter().take(dense).enumerate() {
            let from = list.partition_point(|p| (p.0 as usize) < start);
            for &(doc, tf, _) in list[from..].iter().take_while(|p| (p.0 as usize) < end) {
                bytes[(doc as usize - start) * dense + ordinal] = tf.min(255) as u8;
            }
        }
        store
            .put(&fwd_key("parity", 0, chunk), bytes)
            .await
            .unwrap();
    }
    let forward = two_phase::Forward {
        root: "parity",
        field: 0,
        words: &words,
        big: &[],
    };
    let mut worst = 0;
    for k in [10, 200] {
        let expected = brute_postings(
            rows,
            avg,
            &lists.iter().map(Vec::as_slice).collect::<Vec<_>>(),
        );
        // Every subset of query terms that mixes dense and rare ones.
        for mask in [0xFFu32, 0x0F | 0x10, 0x80 | 0x0F, 0x55] {
            let picked: Vec<usize> = (0..shares.len()).filter(|i| mask >> i & 1 == 1).collect();
            let subset: Vec<_> = picked.iter().map(|&i| lookups[i].clone()).collect();
            let subset_lists: Vec<&[Posting]> =
                picked.iter().map(|&i| lists[i].as_slice()).collect();
            let expected = if mask == 0xFF {
                expected.clone()
            } else {
                brute_postings(rows, avg, &subset_lists)
            };
            let (hits, _, ranges, _) =
                two_phase::search_waves(&store, subset, rows, avg, k, false, Some(&forward))
                    .await
                    .unwrap();
            assert!(ranges <= 64, "k {k} mask {mask:#x}: {ranges} Range GETs");
            assert!(
                hits == expected[..k.min(expected.len())],
                "k {k} mask {mask:#x}"
            );
            worst = worst.max(ranges);
        }
    }
    eprintln!("worst Range GETs {worst}");
}

/// The forward index of posting lists: every document with the terms it
/// contains, split over several objects. Term `i` has the id `i + 3`; ids 0 to
/// 2 stand for terms that no query asks for.
async fn write_forward(
    store: &ArchiveStore,
    lists: &[Vec<Posting>],
    lengths: &[u16],
    per_object: usize,
) -> ForwardIndex {
    let rows = lengths.len();
    let mut by_doc: Vec<Vec<(u32, u32)>> = vec![Vec::new(); rows];
    for (id, list) in lists.iter().enumerate() {
        for &(doc, tf, _) in list {
            by_doc[doc as usize].push((id as u32 + 3, tf));
        }
    }
    let mut parts = Vec::new();
    let mut record = Vec::new();
    for (number, first) in (0..rows).step_by(per_object).enumerate() {
        let mut object = fixture::ObjectBuilder::default();
        for doc in first..(first + per_object).min(rows) {
            let mut entries = vec![(doc as u32 % 3, 1 + doc as u32 % 2)];
            entries.extend_from_slice(&by_doc[doc]);
            record.clear();
            encode_record(lengths[doc], &entries, &mut record);
            object.push(&record);
        }
        let (bytes, starts) = object.finish();
        parts.push((bytes.len(), starts));
        store
            .put(&object_key("parity", 0, number), bytes)
            .await
            .unwrap();
    }
    let (meta, table) = fixture::index(&parts, lists.len() as u32 + 8);
    ForwardIndex::parse(&meta, rows as u32, &table).unwrap()
}

/// The table of common terms for the `count` densest of `lists`; term `i` has
/// the forward id `i + 3`.
fn common_table(lists: &[Vec<Posting>], rows: u32, count: usize) -> Arc<CommonTable> {
    let mut order: Vec<usize> = (0..lists.len()).collect();
    order.sort_by_key(|&i| std::cmp::Reverse(lists[i].len()));
    order.truncate(count);
    let mut builder = CommonBuilder::new(order.iter().map(|&i| i as u32 + 3).collect(), rows);
    for (ordinal, &i) in order.iter().enumerate() {
        for &(doc, tf, _) in &lists[i] {
            builder.set(ordinal, doc, tf);
        }
    }
    let (meta, bytes) = builder.finish();
    Arc::new(
        CommonTable::parse(
            &meta,
            rows,
            lists.len() as u32 + 8,
            bytes::Bytes::from(bytes),
        )
        .unwrap(),
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn forward_search_matches_brute_force_bit_for_bit() {
    let mut rng = Rng(0x6_F02D);
    let trials = if cfg!(debug_assertions) { 12 } else { 48 };
    let (mut verified_runs, mut tier_runs, mut level_runs, mut whole_runs) = (0, 0, 0, 0);
    let mut common_runs = 0;
    for trial in 0..trials {
        let objects = Arc::new(Store::default());
        let store = ArchiveStore::new(objects.clone(), "s3://local/parity");
        let rows = 40_000 + rng.below(60_000) as u32;
        let constant = trial % 7 == 3;
        let mut lengths: Vec<u16> = (0..rows)
            .map(|_| {
                if constant {
                    90
                } else {
                    8 + rng.below(220) as u16
                }
            })
            .collect();
        // One document repeats every term beyond what a byte holds.
        let heavy = rng.below(u64::from(rows)) as u32;
        lengths[heavy as usize] = 400;
        let avg = lengths.iter().map(|&l| f64::from(l)).sum::<f64>() / f64::from(rows);
        let terms = 1 + rng.below(9) as usize;
        let hot: Vec<u32> = (0..40).map(|_| rng.below(u64::from(rows)) as u32).collect();
        let mut lists: Vec<Vec<Posting>> = Vec::new();
        for t in 0..terms {
            let p = [0.7, 0.5, 0.35, 0.08, 0.02, 0.003, 0.0001][rng.below(7) as usize];
            let mut list: Vec<Posting> = Vec::new();
            for doc in 0..rows {
                if !(rng.chance(p) || (t % 2 == 0 && hot.contains(&doc))) {
                    continue;
                }
                let len = lengths[doc as usize];
                let tf = if doc == heavy {
                    300
                } else if constant {
                    1
                } else {
                    let mut tf = 1;
                    while rng.chance(0.3 + p * 0.3) && tf < u32::from(len) {
                        tf += 1;
                    }
                    tf
                };
                list.push((doc, tf, len));
            }
            if list.is_empty() {
                let doc = rng.below(u64::from(rows)) as u32;
                list.push((doc, 1, lengths[doc as usize]));
            }
            lists.push(list);
        }
        let mut lookups = Vec::new();
        for (i, list) in lists.iter().enumerate() {
            let (key, mut term) = write_v4(&store, &format!("t{i}"), list, avg).await;
            term.fwd = i as u32 + 3;
            tier_runs += usize::from(!term.tier.is_empty());
            lookups.push((key, term));
        }
        let per_object = [160, 1_600, 50_000][trial % 3];
        let index = write_forward(&store, &lists, &lengths, per_object).await;
        let all: Vec<&[Posting]> = lists.iter().map(Vec::as_slice).collect();
        // Every other trial also has the table of its densest terms.
        let table = (trial % 2 == 1).then(|| common_table(&lists, rows, 1 + trial % 4));
        for k in [1, 3, 10, 50] {
            let expected = brute_postings(rows, avg, &all);
            let found = two_phase::search_forward(
                &store,
                lookups.clone(),
                rows,
                avg,
                k,
                false,
                &two_phase::Full {
                    root: "parity",
                    field: 0,
                    index: &index,
                    common: table.clone(),
                },
            )
            .await
            .unwrap();
            assert!(
                found.hits == expected[..k.min(expected.len())],
                "trial {trial} k {k} terms {terms} table {}",
                table.is_some()
            );
            verified_runs += usize::from(found.waves > 1);
            level_runs += usize::from(found.waves > 2);
            whole_runs += usize::from(found.ranges > terms);
            common_runs += usize::from(table.is_some());
        }
    }
    eprintln!(
        "forward runs: {verified_runs} past the first wave, {level_runs} past the second, {whole_runs} with extra ranges, {tier_runs} tiered terms"
    );
    assert!(
        verified_runs > 0 && tier_runs > 0,
        "verification not exercised"
    );
    assert!(common_runs > 0, "table of common terms not exercised");
}

/// A small fixture of three terms over 60,000 documents, with its forward index.
async fn small_forward_fixture() -> (
    Arc<Store>,
    ArchiveStore,
    Vec<(String, Term)>,
    ForwardIndex,
    Vec<Vec<Posting>>,
    f64,
) {
    let objects = Arc::new(Store::default());
    let store = ArchiveStore::new(objects.clone(), "s3://local/parity");
    let rows = 60_000u32;
    let lengths: Vec<u16> = (0..rows).map(|d| 20 + (d * 7 % 90) as u16).collect();
    let avg = lengths.iter().map(|&l| f64::from(l)).sum::<f64>() / f64::from(rows);
    let lists: Vec<Vec<Posting>> = [2u32, 5, 900]
        .iter()
        .map(|&every| {
            (0..rows)
                .filter(|d| d % every == 0)
                .map(|d| (d, 1 + d % 4, lengths[d as usize]))
                .collect()
        })
        .collect();
    let mut lookups = Vec::new();
    for (i, list) in lists.iter().enumerate() {
        let (key, mut term) = write_v4(&store, &format!("t{i}"), list, avg).await;
        term.fwd = i as u32 + 3;
        lookups.push((key, term));
    }
    let index = write_forward(&store, &lists, &lengths, 10_000).await;
    (objects, store, lookups, index, lists, avg)
}

#[tokio::test]
async fn forward_search_of_nothing_reads_nothing() {
    let (_, store, lookups, index, _, avg) = small_forward_fixture().await;
    let full = two_phase::Full {
        root: "parity",
        field: 0,
        index: &index,
        common: None,
    };
    let none = two_phase::search_forward(&store, Vec::new(), 60_000, avg, 10, false, &full)
        .await
        .unwrap();
    assert!(none.hits.is_empty() && none.ranges == 0);
    let zero = two_phase::search_forward(&store, lookups, 60_000, avg, 0, false, &full)
        .await
        .unwrap();
    assert!(zero.hits.is_empty() && zero.ranges == 0);
}

#[tokio::test]
async fn forward_search_rejects_corrupt_forward_data() {
    let (_, store, lookups, index, lists, avg) = small_forward_fixture().await;
    let all: Vec<&[Posting]> = lists.iter().map(Vec::as_slice).collect();
    let expected = brute_postings(60_000, avg, &all);
    let full = two_phase::Full {
        root: "parity",
        field: 0,
        index: &index,
        common: None,
    };
    // The cold path agrees with brute force over the intact index.
    let found = two_phase::search_forward(&store, lookups.clone(), 60_000, avg, 10, false, &full)
        .await
        .unwrap();
    assert!(found.hits == expected[..10]);
    // A term id the index does not have.
    let mut wrong = lookups.clone();
    wrong[0].1.fwd = 10_000;
    assert!(
        two_phase::search_forward(&store, wrong, 60_000, avg, 10, false, &full)
            .await
            .is_err()
    );
    // Two terms sharing an id cannot be told apart.
    let mut same = lookups.clone();
    same[1].1.fwd = same[0].1.fwd;
    assert!(
        two_phase::search_forward(&store, same, 60_000, avg, 10, false, &full)
            .await
            .is_err()
    );
}

/// Real compaction through the spill, dictionary, header and forward codecs.
/// IDs have equal width so the generated ordinal is the snapshot tie order.
#[tokio::test]
async fn randomized_v7_block_max_matches_full_postings_bit_for_bit() {
    const ROWS: u32 = crate::bm25_sidecar::MIN_BLOCK_ROWS + 17;
    const FIRST: u32 = 1_000_000;
    let objects = Arc::new(Store::default());
    let store = ArchiveStore::new(objects.clone(), "s3://local/bmw");
    let mut rng = Rng(0xb10c_0007);
    let mut lists = vec![Vec::<Posting>::new(); 8];
    let mut docs = Vec::new();
    let mut total = 0u64;
    for doc in 0..ROWS {
        // Variable density, overlapping and disjoint maxima, ties, and one
        // hit in the last partial forward block. The leading group ties on
        // "a". Some shorter documents have ambiguous TFs, some saturate the
        // length counter, and most have a unique TF for each impact code.
        let (len, repeated) = if doc < 128 {
            (12u16, 0)
        } else if doc == ROWS - 1 {
            (u16::MAX, 300)
        } else if doc % 311 == 0 {
            (400, 300)
        } else if doc % 997 == 0 {
            (224, 89)
        } else {
            (13 + rng.below(35) as u16, 0)
        };
        total += u64::from(len);
        let counts = [
            1,
            rng.below(4) as u32,
            rng.below(2) as u32,
            u32::from(rng.chance(0.95)),
            repeated + u32::from(rng.chance(0.06)),
            u32::from(doc % 101 == 0),
            u32::from(doc == ROWS - 1),
            0,
        ];
        let mut text = String::new();
        for (at, tf) in counts.into_iter().enumerate() {
            if tf > 0 {
                lists[at].push((doc, tf, len));
                let letter = char::from(b'a' + at as u8);
                text.push_str(&format!("{letter} ").repeat(tf as usize));
            }
        }
        text.push_str(&"z ".repeat(usize::from(len) - text.len() / 2));
        docs.push(json!({"id": FIRST + doc, "text": text}));
    }
    let average = total as f64 / f64::from(ROWS);
    docs.last_mut().unwrap()["title"] = json!("a");
    crate::wal::append(
        &store,
        "ns",
        &json!({
            "schema": {"id":"u64", "text":{"type":"string","full_text_search":true},
                       "title":{"type":"string","full_text_search":true},
                       "unused":{"type":"string","full_text_search":true}},
            "upsert_rows":docs,
        }),
    )
    .await
    .unwrap();
    crate::compact::compact_with_options(
        &store,
        "ns",
        &crate::compact::CompactOptions {
            spill_budget: 512 * 1024,
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let manifest = crate::manifest::read(&store, "ns")
        .await
        .unwrap()
        .unwrap()
        .manifest;
    let mut sidecar = load_with(&store, &manifest, false).await.unwrap().unwrap();
    assert_eq!(sidecar.directory.version, 7);
    assert_eq!(sidecar.directory.fields[0].average, average);
    let dict = DictView::new(
        sidecar.dict.as_ref().unwrap(),
        sidecar.directory.fields[0].dict.as_ref().unwrap(),
        7,
    )
    .unwrap();
    let mut headers = Vec::new();
    for i in 0..dict.len() {
        let (_, pack, term) = dict.get(i).unwrap();
        assert!(term.tier.is_empty() && term.skip_bytes == 0);
        headers.push((0, pack, term));
    }

    // Identical scores everywhere should require only the leading blocks.
    let tied = run(&store, &manifest, &sidecar, "a", 10).await;
    assert_eq!(tied.postings_waves, 2);
    // One header range, then one contiguous run of competitive blocks.
    assert_eq!(tied.postings_ranges, 2);
    assert!(tied.docs_scored <= 10 * crate::forward::BLOCK_DOCS);
    assert!(tied
        .rows
        .iter()
        .map(|r| r["id"].as_u64().unwrap())
        .eq((FIRST..FIRST + 10).map(u64::from)));
    let last = run(&store, &manifest, &sidecar, "g h", 10000).await;
    assert_eq!(last.rows.len(), 1);
    assert_eq!(last.rows[0]["id"], FIRST + ROWS - 1);
    assert_eq!(last.docs_scored, 1);
    let missing = run(&store, &manifest, &sidecar, "h", 10).await;
    assert!(missing.rows.is_empty() && missing.postings_ranges == 0);

    let trials = if cfg!(debug_assertions) { 12 } else { 64 };
    for trial in 0..trials {
        if trial == trials / 3 {
            sidecar = load_with(&store, &manifest, true).await.unwrap().unwrap();
            let local = run(&store, &manifest, &sidecar, "a", 10).await;
            assert_eq!(local.rows, tied.rows);
            assert_eq!(local.postings_ranges, 1);
            assert_eq!(local.postings_waves, 1);
            let ambiguous = run(&store, &manifest, &sidecar, "g", 10).await;
            assert_eq!(ambiguous.rows, last.rows);
            assert_eq!(ambiguous.postings_waves, 2);
            let request = json!({"rank_by": ["title", "BM25", "a"], "top_k": 10});
            let title = query(
                &store,
                &manifest,
                &sidecar,
                &Query::parse(&request).unwrap(),
            )
            .await
            .unwrap()
            .unwrap();
            assert_eq!(title.rows.len(), 1);
            assert_eq!(title.rows[0]["id"], FIRST + ROWS - 1);
            let empty = json!({"rank_by": ["unused", "BM25", "a"], "top_k": 10});
            let absent = query(&store, &manifest, &sidecar, &Query::parse(&empty).unwrap())
                .await
                .unwrap()
                .unwrap();
            assert!(absent.rows.is_empty());
            assert_eq!(absent.postings_ranges, 0);
        }
        if trial == trials * 2 / 3 {
            // Exercise fully resident headers on a small fixture too.
            sidecar.resident =
                two_phase::bmw::preload(&store, &sidecar.key, &sidecar.directory, headers.clone())
                    .await
                    .unwrap();
            let resident = run(&store, &manifest, &sidecar, "a", 10).await;
            assert_eq!(resident.rows, tied.rows);
            assert_eq!(resident.postings_ranges, 0);
            assert_eq!(resident.postings_waves, 0);
        }
        let mask = 1 + rng.below(255) as u8;
        let mut words = Vec::new();
        let mut selected = Vec::new();
        for (at, list) in lists.iter().enumerate() {
            if mask & (1 << at) != 0 {
                words.push(char::from(b'a' + at as u8).to_string());
                selected.push(list.as_slice());
            }
        }
        // Query order and repetition must not affect lexical accumulation.
        words.push(words[0].clone());
        words.reverse();
        let text = words.join(" ");
        let expected = brute_postings(ROWS, average, &selected);
        let k = [1, 3, 10, 17, 65, 129][trial % 6];
        let answer = run(&store, &manifest, &sidecar, &text, k).await;
        assert_eq!(answer.rows.len(), k.min(expected.len()));
        for (row, hit) in answer.rows.iter().zip(expected) {
            assert_eq!(row["id"], FIRST + hit.doc, "trial {trial}, {text}");
            assert_eq!(
                row["$dist"].as_f64().unwrap().to_bits(),
                hit.score.to_bits()
            );
        }
    }

    // A delete and a patch after compaction remove the leading two ties.
    // The snapshot heap needs enough candidates to backfill both positions.
    crate::wal::append(
        &store,
        "ns",
        &json!({
            "deletes": [FIRST], "patch_rows": [{"id": FIRST + 1, "text": "z"}]
        }),
    )
    .await
    .unwrap();
    let updated = crate::manifest::read(&store, "ns")
        .await
        .unwrap()
        .unwrap()
        .manifest;
    let merged = run(&store, &updated, &sidecar, "a", 10).await;
    assert!(merged
        .rows
        .iter()
        .map(|r| r["id"].as_u64().unwrap())
        .eq((FIRST + 2..FIRST + 12).map(u64::from)));

    // A low ceiling can hide a winner. Reject damage before issuing a
    // forward read, even if the damaged group would have been skipped.
    sidecar.resident = Default::default();
    let (_, pack, term) = &headers[0];
    let path = pack_key(&sidecar.key, 0, *pack);
    let mut data = store.require(&path).await.unwrap();
    data[term.start as usize + 1] ^= 1;
    store.put(&path, data).await.unwrap();
    let request = json!({"rank_by":["text", "BM25", "a"], "top_k":10, "disable_cache":true});
    let before = objects.forward_ranges.load(Relaxed);
    assert!(matches!(
        query(
            &store,
            &manifest,
            &sidecar,
            &Query::parse(&request).unwrap()
        )
        .await,
        Err(crate::ArchiveError::Corrupt(_))
    ));
    assert_eq!(objects.forward_ranges.load(Relaxed), before);
}
