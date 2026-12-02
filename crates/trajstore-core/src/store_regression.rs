use super::*;
use std::collections::BTreeMap;

#[test]
fn merged_lookup_upgrade_rebuilds_authority_and_supports_appends() -> Result<()> {
    for mechanism in [Mechanism::Sequence, Mechanism::Flat] {
        let temp = tempfile::tempdir()?;
        let root = temp.path().join("s");
        let mut s = Store::create(
            &root,
            Options {
                mechanism,
                ..Options::default()
            },
        )?;
        for start in [0, 128, 256] {
            s.append_batch((start..start + 128).map(|i| {
                Ok(call(
                    "upgrade",
                    "r",
                    i + 1,
                    i,
                    true,
                    &format!("shared-needle-{i}"),
                ))
            }))?;
        }
        let queries: Vec<_> = [
            SearchPlan::ContentFirst,
            SearchPlan::ScopeFirst,
            SearchPlan::ContentPlacements,
            SearchPlan::Auto,
        ]
        .into_iter()
        .map(|plan| {
            s.search(
                "shared-needle",
                &Scope::default(),
                &SearchOptions {
                    plan,
                    ..SearchOptions::default()
                },
            )
            .map(|r| serde_json::to_value(r.hits).unwrap())
        })
        .collect::<Result<_>>()?;
        let log = fs::read(root.join("commit.log"))?;
        let before: Vec<_> = s
            .catalog
            .files()?
            .map(|f| f.map(|f| (f.path(&root), f.sha256)))
            .collect::<Result<_>>()?;
        // Downgrade only the derived schema marker: upgrade must ignore all
        // derived row encodings and reconstruct from the immutable commit chain.
        s.catalog
            .disk
            .update(|tx| tx.put(lookup_codec::SCHEMA_KEY, lookup_codec::LEGACY_SCHEMAS[1]))?;
        drop(s);
        let mut s = Store::open(&root, OpenMode::Append)?;
        assert_eq!(
            s.catalog.disk.get(lookup_codec::SCHEMA_KEY)?.unwrap(),
            lookup_codec::SCHEMA
        );
        assert_eq!(s.verify()?.calls_verified, 384);
        for (i, plan) in [
            SearchPlan::ContentFirst,
            SearchPlan::ScopeFirst,
            SearchPlan::ContentPlacements,
            SearchPlan::Auto,
        ]
        .into_iter()
        .enumerate()
        {
            assert_eq!(
                serde_json::to_value(
                    s.search(
                        "shared-needle",
                        &Scope::default(),
                        &SearchOptions {
                            plan,
                            ..SearchOptions::default()
                        }
                    )?
                    .hits
                )
                .unwrap(),
                queries[i]
            );
        }
        assert_eq!(fs::read(root.join("commit.log"))?, log);
        for (p, digest) in before {
            assert_eq!(format::hash_file(&p)?, digest);
        }
        s.append_batch([Ok(call(
            "upgrade",
            "r",
            385,
            384,
            true,
            "new shared-needle",
        ))])?;
        assert_eq!(s.verify()?.calls_verified, 385);
        s.repack_index()?;
        let mut s = Store::open(&root, OpenMode::Read)?;
        assert_eq!(s.verify()?.calls_verified, 385);
    }
    Ok(())
}

fn call(source: &str, rid: &str, cid: u64, seq: u64, valid: bool, input: &str) -> CanonicalCall {
    CanonicalCall::from_json(
        &serde_json::to_vec(&serde_json::json!({
            "source": source, "trajectory_key": rid, "call_key": cid.to_string(),
            "source_sequence": seq, "external_cid": cid, "valid": valid,
            "input": [input, input], "output": null, "metadata": {},
        }))
        .unwrap(),
    )
    .unwrap()
}

#[test]
fn indexed_scope_matches_reference_for_duplicate_unordered_and_extreme_sequences() {
    for mechanism in [Mechanism::Sequence, Mechanism::Flat] {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("s");
        let mut store = Store::create(
            &path,
            Options {
                mechanism,
                ..Options::default()
            },
        )
        .unwrap();
        for (source, rid, cid, seq, valid) in [
            ("a", "r", 90, 5, true),
            ("a", "r", 20, 0, true),
            ("a", "r", 30, 5, false),
            ("b", "r", 80, 5, true),
            ("a", "s", 10, u64::MAX, true),
            ("b", "s", 40, 6, true),
        ] {
            store
                .append_batch([Ok(call(source, rid, cid, seq, valid, "match"))])
                .unwrap();
        }
        for reopened in [false, true] {
            if reopened {
                drop(store);
                store = Store::open(&path, OpenMode::Read).unwrap();
            }
            for source in [None, Some("a"), Some("b"), Some("absent")] {
                for rid in [None, Some("r"), Some("s"), Some("absent")] {
                    for (min, max) in [
                        (None, None),
                        (Some(0), Some(0)),
                        (Some(5), Some(5)),
                        (Some(6), None),
                        (Some(u64::MAX), Some(u64::MAX)),
                        (None, Some(4)),
                    ] {
                        for valid_only in [false, true] {
                            let scope = Scope {
                                source: source.map(String::from),
                                trajectory_key: rid.map(String::from),
                                min_sequence: min,
                                max_sequence: max,
                                valid_only,
                            };
                            let expected = store
                                .call_ids()
                                .filter(|id| scope.contains(&store.metadata(*id).unwrap()))
                                .collect::<BTreeSet<_>>();
                            let actual = store
                                .scoped_calls(&scope)
                                .unwrap()
                                .map(|c| c.unwrap().meta.call_id)
                                .collect::<BTreeSet<_>>();
                            assert_eq!(actual, expected, "{scope:?}, reopened={reopened}");
                        }
                    }
                }
            }
        }
    }
}

#[test]
fn append_reads_only_new_directory_pages_and_reopen_preserves_all_state() {
    for mechanism in [Mechanism::Sequence, Mechanism::Flat] {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("s");
        let mut store = Store::create(
            &path,
            Options {
                mechanism,
                ..Options::default()
            },
        )
        .unwrap();
        for cid in 1..=12 {
            let before = store.catalog.replayed_generations;
            let row = call(
                "a",
                if cid % 3 == 0 { "s" } else { "r" },
                cid,
                12 - cid,
                true,
                "shared",
            );
            store.append_batch([Ok(row.clone())]).unwrap();
            assert_eq!(store.catalog.replayed_generations, before + 1);
            let before_duplicate = store.catalog.replayed_generations;
            assert_eq!(store.append_batch([Ok(row)]).unwrap().inserted_calls, 0);
            assert_eq!(store.catalog.replayed_generations, before_duplicate);
            assert_eq!(
                store
                    .search("shared", &Scope::default(), &SearchOptions::default())
                    .unwrap()
                    .hits
                    .len(),
                cid as usize * 2
            );
        }
        let expected = store.inspect().unwrap();
        let entries = store
            .catalog
            .view()
            .range(b"A", b"z")
            .unwrap()
            .collect::<Result<Vec<_>>>()
            .unwrap();
        let verified = serde_json::to_value(store.verify().unwrap()).unwrap();
        drop(store);
        let mut reopened = Store::open(&path, OpenMode::Append).unwrap();
        let actual = reopened.inspect().unwrap();
        assert_eq!(
            actual.catalog_accounted_bytes,
            expected.catalog_accounted_bytes
        );
        assert_eq!(actual.index_accounted_bytes, expected.index_accounted_bytes);
        assert_eq!(reopened.catalog.replayed_generations, 0);
        assert!(reopened.readers.is_empty());
        assert_eq!(
            reopened
                .catalog
                .view()
                .range(b"A", b"z")
                .unwrap()
                .collect::<Result<Vec<_>>>()
                .unwrap(),
            entries
        );
        assert_eq!(
            serde_json::to_value(reopened.verify().unwrap()).unwrap(),
            verified
        );
        reopened
            .append_batch([Ok(call("a", "r", 13, 5, true, "shared"))])
            .unwrap();
        assert_eq!(reopened.verify().unwrap().calls_verified, 13);
    }
}

#[test]
fn validated_node_cache_is_shared_bounded_and_cleared_for_verification() {
    let temp = tempfile::tempdir().unwrap();
    let mut store = Store::create(temp.path().join("s"), Options::default()).unwrap();
    store
        .append_batch([Ok(call("a", "r", 1, 0, true, "shared"))])
        .unwrap();
    store.clear_page_cache();
    let id = store.call(CallId(1)).unwrap().roots[0];
    let first = store.node(id).unwrap();
    let decoded = store.read_counters.node_decodes;
    let second = store.node(id).unwrap();
    assert!(Arc::ptr_eq(&first, &second));
    assert_eq!(store.read_counters.node_decodes, decoded);
    store
        .append_batch([Ok(call("a", "r", 2, 1, true, "shared"))])
        .unwrap();
    assert!(Arc::ptr_eq(&first, &store.node(id).unwrap()));
    store.clear_page_cache();
    assert_eq!(store.cache.bytes, 0);
    assert!(!Arc::ptr_eq(&first, &store.node(id).unwrap()));
    assert!(store.read_counters.node_decodes > decoded);
    // A previously validated object must not mask a new catalog inconsistency
    // during explicit verification (the disk-corruption tests cover file damage).
    let mut meta = store.node_meta(id).unwrap();
    meta.digest[0] ^= 1;
    store
        .catalog
        .disk
        .update(|tx| tx.put(&key(b'N', &[id]), &lookup_codec::encode_node(&meta)))
        .unwrap();
    assert!(matches!(store.verify(), Err(Error::CorruptStore(_))));
}

#[test]
fn cache_eviction_and_oversized_bypass_keep_exact_results() {
    for budget in [0, 1024, 32 * 1024] {
        let temp = tempfile::tempdir().unwrap();
        let mut store = Store::create(
            temp.path().join("s"),
            Options {
                page_bytes: 1024,
                page_cache_bytes: budget,
                ..Options::default()
            },
        )
        .unwrap();
        let inputs = ["a".repeat(300), "b".repeat(300), "c".repeat(64 * 1024)];
        for (i, input) in inputs.iter().enumerate() {
            store
                .append_batch([Ok(call("a", "r", i as u64 + 1, i as u64, true, input))])
                .unwrap();
        }
        for _ in 0..2 {
            for id in 1..=store.manifest.max_node {
                store.node(id).unwrap();
                assert!(store.cache.bytes <= budget);
            }
            for (i, input) in inputs.iter().enumerate() {
                assert_eq!(
                    store
                        .restore_bytes(CallId(i as u64 + 1), Field::Input)
                        .unwrap(),
                    serde_json::to_vec(&[input, input]).unwrap()
                );
            }
        }
        store.verify().unwrap();
    }
}

#[test]
fn missing_sidecar_rebuilds_from_committed_deltas_and_foreign_sidecar_is_rejected() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("s");
    let mut store = Store::create(&path, Options::default()).unwrap();
    for i in 1..=4 {
        store
            .append_batch([Ok(call("s", "r", i, i, true, "banana"))])
            .unwrap();
    }
    let expected = store
        .search("ana", &Scope::default(), &SearchOptions::default())
        .unwrap()
        .hits;
    drop(store);
    fs::remove_file(path.join(lookup_codec::FILE_NAME)).unwrap();
    let mut reopened = Store::open(&path, OpenMode::Read).unwrap();
    assert_eq!(reopened.catalog.replayed_generations, 5);
    assert!(reopened.readers.is_empty());
    assert_eq!(
        reopened
            .search("ana", &Scope::default(), &SearchOptions::default())
            .unwrap()
            .hits,
        expected
    );
    reopened.verify().unwrap();
    drop(reopened);
    let other = temp.path().join("other");
    drop(Store::create(&other, Options::default()).unwrap());
    fs::copy(
        other.join(lookup_codec::FILE_NAME),
        path.join(lookup_codec::FILE_NAME),
    )
    .unwrap();
    assert!(matches!(
        Store::open(&path, OpenMode::Read),
        Err(Error::CorruptStore(_))
    ));
}

#[test]
fn compact_lookup_rebuild_ignores_and_preserves_legacy_sidecar() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("store");
    let mut store = Store::create(&path, Options::default()).unwrap();
    store
        .append_batch([Ok(call("s", "r", 1, 0, true, "banana"))])
        .unwrap();
    let expected = store.restore_bytes(CallId(1), Field::Input).unwrap();
    drop(store);
    // The old file is deliberately not a v2 database. New readers must never
    // interpret it or replace it; authority is the immutable committed files.
    let legacy = b"legacy-sidecar-is-owned-by-the-previous-version";
    fs::write(path.join("lookup.redb"), legacy).unwrap();
    fs::rename(
        path.join(lookup_codec::FILE_NAME),
        temp.path().join("held-v2"),
    )
    .unwrap();
    let mut store = Store::open(&path, OpenMode::Append).unwrap();
    assert_eq!(
        store.restore_bytes(CallId(1), Field::Input).unwrap(),
        expected
    );
    assert_eq!(store.verify().unwrap().calls_verified, 1);
    store
        .append_batch([Ok(call("s", "r", 2, 1, true, "unseen literal"))])
        .unwrap();
    assert_eq!(store.verify().unwrap().calls_verified, 2);
    assert_eq!(fs::read(path.join("lookup.redb")).unwrap(), legacy);
}

#[test]
fn compact_lookup_rejects_unknown_or_missing_schema_without_reinterpreting_values() {
    for missing in [false, true] {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("store");
        let mut store = Store::create(&path, Options::default()).unwrap();
        store
            .append_batch([Ok(call("s", "r", 1, 0, true, "banana"))])
            .unwrap();
        store
            .catalog
            .disk
            .update(|tx| {
                if missing {
                    tx.remove(lookup_codec::SCHEMA_KEY)
                } else {
                    tx.put(lookup_codec::SCHEMA_KEY, b"TSLOOKUP-unknown-version")
                }
            })
            .unwrap();
        let authority = fs::read(path.join("commit.log")).unwrap();
        drop(store);
        assert!(matches!(
            Store::open(&path, OpenMode::Read),
            Err(Error::CorruptStore(_))
        ));
        assert_eq!(fs::read(path.join("commit.log")).unwrap(), authority);
    }
}

#[test]
fn spilled_result_sort_keeps_every_occurrence_in_both_query_plans() {
    let temp = tempfile::tempdir().unwrap();
    let mut store = Store::create(temp.path().join("s"), Options::default()).unwrap();
    let text = "a".repeat(100_000);
    store
        .append_batch([Ok(call("s", "r", 1, 0, true, &text))])
        .unwrap();
    let query:WorkloadQuery=serde_json::from_value(serde_json::json!({"template":"T03","mode":"input_string_leaves","source":"s","needle":"a"})).unwrap();
    let mut expected = Sha256::new();
    for path in ["/0", "/1"] {
        for offset in 0..100_000 {
            expected.update(
                serde_json::to_vec(&serde_json::json!({"cid":1,"offset":offset,"path":path}))
                    .unwrap(),
            );
            expected.update(b"\n");
        }
    }
    let expected: [u8; 32] = expected.finalize().into();
    for plan in [
        SearchPlan::ScopeFirst,
        SearchPlan::ContentFirst,
        SearchPlan::ContentPlacements,
        SearchPlan::Auto,
    ] {
        let mut sink = HashSink(Sha256::new());
        let stats = store
            .query_workload(
                &query,
                &SearchOptions {
                    plan,
                    ..SearchOptions::default()
                },
                &mut sink,
            )
            .unwrap();
        assert_eq!(stats.rows, 200_000);
        assert_eq!(<[u8; 32]>::from(sink.0.finalize()), expected);
    }
}

#[test]
fn verify_detects_missing_derived_root_even_when_canonical_files_are_intact() {
    let temp = tempfile::tempdir().unwrap();
    let mut store = Store::create(temp.path().join("s"), Options::default()).unwrap();
    store
        .append_batch([Ok(call("s", "r", 1, 0, true, "needle"))])
        .unwrap();
    let root = store.call(CallId(1)).unwrap().roots[0];
    store
        .catalog
        .disk
        .update(|tx| tx.remove(&key(b'R', &[root, 1])))
        .unwrap();
    assert!(matches!(store.verify(), Err(Error::CorruptStore(_))));
}

/// Placement rows as stored: `(string node, pointer) -> call IDs`.
fn stored_placements(store: &Store) -> BTreeMap<(u64, String), BTreeSet<u64>> {
    let mut out = BTreeMap::new();
    for row in store.catalog.view().prefix(b"V").unwrap() {
        let (k, v) = row.unwrap();
        let node = number(&k[1..]).unwrap();
        for (pointer, runs) in placements::decode_row(&v).unwrap() {
            let calls = placements::expand(&runs).into_iter().collect();
            assert!(out.insert((node, pointer), calls).is_none());
        }
    }
    out
}

/// Independent reference from canonical bodies: every string reachable from a
/// call's input root without crossing a base64 `data` field, with the pointer
/// search reports. Uses neither P, B nor the placement code.
fn reference_placements(store: &mut Store) -> BTreeMap<(u64, String), BTreeSet<u64>> {
    fn base64(store: &mut Store, id: u64) -> bool {
        matches!(store.node(id).unwrap().body, Body::String(ref s) if s == "base64")
    }
    fn sequence(store: &mut Store, id: u64, out: &mut Vec<u64>) {
        let node = store.node(id).unwrap();
        match &node.body {
            Body::Leaf(items) => out.extend(items),
            Body::Inner { children, .. } => {
                for (child, _) in children {
                    sequence(store, *child, out);
                }
            }
            _ => panic!("expected a sequence node"),
        }
    }
    fn walk(
        store: &mut Store,
        id: u64,
        path: String,
        call: u64,
        out: &mut BTreeMap<(u64, String), BTreeSet<u64>>,
    ) {
        let node = store.node(id).unwrap();
        match &node.body {
            Body::String(_) => {
                out.entry((id, path)).or_default().insert(call);
            }
            Body::Object(fields) => {
                let hidden = fields
                    .iter()
                    .any(|(k, child)| k == "type" && base64(store, *child));
                for (k, child) in fields {
                    if hidden && k == "data" {
                        continue;
                    }
                    let step = k.replace('~', "~0").replace('/', "~1");
                    walk(store, *child, format!("{path}/{step}"), call, out);
                }
            }
            Body::Flat(items) => {
                for (i, child) in items.iter().enumerate() {
                    walk(store, *child, format!("{path}/{i}"), call, out);
                }
            }
            Body::Array { root, len } => {
                let mut items = Vec::new();
                sequence(store, *root, &mut items);
                assert_eq!(items.len() as u64, *len);
                for (i, child) in items.into_iter().enumerate() {
                    walk(store, child, format!("{path}/{i}"), call, out);
                }
            }
            Body::Null | Body::Bool(_) | Body::Number(_) => {}
            Body::Leaf(_) | Body::Inner { .. } => panic!("sequence used as a value"),
        }
    }
    let mut out = BTreeMap::new();
    for id in store.call_ids().collect::<Vec<_>>() {
        let root = store.call(id).unwrap().roots[0];
        walk(store, root, String::new(), id.0, &mut out);
    }
    out
}

fn placement_kv(path: &Path) -> BTreeMap<Vec<u8>, Vec<u8>> {
    Store::open(path, OpenMode::Read)
        .unwrap()
        .catalog
        .view()
        .prefix(b"V")
        .unwrap()
        .map(|r| r.unwrap())
        .collect()
}

/// The placement table must equal the positions search derives from canonical
/// bodies, across in-trajectory sharing, repeated strings at several paths,
/// escaped keys, hidden base64 data, both layouts, appended generations that
/// extend existing rows, reopen, full rebuild and repack.
#[test]
fn placements_equal_reference_positions_through_append_rebuild_and_repack() {
    let make = |source: &str, rid: &str, cid: u64, seq: u64, input: serde_json::Value| {
        CanonicalCall::from_json(
            &serde_json::to_vec(&serde_json::json!({
                "source": source, "trajectory_key": rid, "call_key": cid.to_string(),
                "source_sequence": seq, "external_cid": cid, "valid": true,
                "input": input, "output": {"echo": "only-in-output"},
                "metadata": {"m": "only-in-metadata"},
            }))
            .unwrap(),
        )
        .unwrap()
    };
    let shared = serde_json::json!({"messages": [{"content": "shared"}, {"content": "shared"}]});
    let varied = serde_json::json!({
        "a/b": "x", "a~b": "x", "": "x",
        "blob": {"type": "base64", "data": "hidden", "media_type": "x"},
        "not": {"type": "text", "data": "shown"},
        "list": ["x", {"k": "x"}, [["deep"]]],
        "n": [1, null, true],
    });
    // 70 messages give a DAG array with an Inner level and Leaf offsets > 0.
    let long: Vec<_> = (0..70)
        .map(|i| serde_json::json!({"content": format!("m{}", i % 5)}))
        .collect();
    for mechanism in [Mechanism::Sequence, Mechanism::Flat] {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("s");
        let mut store = Store::create(
            &path,
            Options {
                mechanism,
                ..Options::default()
            },
        )
        .unwrap();
        store
            .append_batch([
                Ok(make("s", "r", 1, 0, shared.clone())),
                Ok(make("s", "r", 2, 1, varied.clone())),
                Ok(make(
                    "s",
                    "q",
                    3,
                    0,
                    serde_json::json!({ "messages": long }),
                )),
            ])
            .unwrap();
        let first = stored_placements(&store);
        assert_eq!(first, reference_placements(&mut store));
        assert!(!first.is_empty());
        // Appended calls reuse earlier string nodes, so existing rows grow.
        store
            .append_batch([
                Ok(make("s", "r", 4, 2, shared.clone())),
                Ok(make("s", "r", 5, 3, varied.clone())),
                Ok(make("t", "r", 6, 0, serde_json::json!(["x", "x"]))),
            ])
            .unwrap();
        let second = stored_placements(&store);
        assert_eq!(second, reference_placements(&mut store));
        let grown = second
            .iter()
            .filter(|(k, v)| first.get(*k).is_some_and(|old| old.len() < v.len()))
            .count();
        assert!(grown > 0, "an appended call must extend an existing row");
        assert_eq!(store.catalog.totals.placement_pairs, second.len() as u64);
        // verify_derived rebuilds every row from authority and compares bytes.
        store.verify().unwrap();
        drop(store);
        let before = placement_kv(&path);
        Store::open(&path, OpenMode::Append)
            .unwrap()
            .repack_index()
            .unwrap();
        assert_eq!(placement_kv(&path), before);
        // A deleted sidecar is rebuilt from the commit chain to the same rows.
        fs::remove_file(path.join(lookup_codec::FILE_NAME)).unwrap();
        assert_eq!(placement_kv(&path), before);
    }
}

#[test]
fn verify_detects_a_damaged_placement_row() {
    let temp = tempfile::tempdir().unwrap();
    let mut store = Store::create(temp.path().join("s"), Options::default()).unwrap();
    store
        .append_batch([
            Ok(call("s", "r", 1, 0, true, "needle")),
            Ok(call("s", "r", 2, 1, true, "needle")),
        ])
        .unwrap();
    let (k, v) = store
        .catalog
        .view()
        .prefix(b"V")
        .unwrap()
        .next()
        .unwrap()
        .unwrap();
    // Drop call 2 from the row: still a valid encoding, but not the truth.
    let mut rows = placements::decode_row(&v).unwrap();
    rows[0].1 = vec![(1, 2)];
    let damaged = placements::encode_row(&rows).unwrap();
    assert_ne!(damaged, v);
    store
        .catalog
        .disk
        .update(|tx| tx.put(&k, &damaged))
        .unwrap();
    assert!(matches!(store.verify(), Err(Error::CorruptStore(_))));
}
