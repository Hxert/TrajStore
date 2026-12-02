use sha2::{Digest, Sha256};
use trajstore_core::*;

fn query(template: &str, mode: &str, extra: serde_json::Value) -> WorkloadQuery {
    let mut value = serde_json::json!({"template":template,"mode":mode,"source":"test"});
    value
        .as_object_mut()
        .unwrap()
        .extend(extra.as_object().unwrap().clone());
    serde_json::from_value(value).unwrap()
}
fn execute(store: &mut Store, query: &WorkloadQuery) -> (Vec<u8>, WorkloadStats) {
    let mut bytes = Vec::new();
    let stats = store
        .query_workload(query, &SearchOptions::default(), &mut bytes)
        .unwrap();
    assert_eq!(stats.bytes, bytes.len() as u64);
    assert_eq!(
        stats.rows,
        bytes.iter().filter(|&&b| b == b'\n').count() as u64
    );
    (bytes, stats)
}
fn rows(bytes: &[u8]) -> Vec<serde_json::Value> {
    bytes
        .split(|&b| b == b'\n')
        .filter(|s| !s.is_empty())
        .map(|s| serde_json::from_slice(s).unwrap())
        .collect()
}
#[test]
fn frozen_workload_checks_external_order_repeats_exact_units_and_full_output() {
    for mechanism in [Mechanism::Flat, Mechanism::Sequence] {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("store");
        let mut store = Store::create(
            &path,
            Options {
                mechanism,
                ..Options::default()
            },
        )
        .unwrap();
        let a = br#"{"source":"test","trajectory_key":"a","call_key":"a1","source_sequence":1,"valid":true,"external_cid":30,"input":[{"text":"error"},{"text":"error"}],"output":1E+999,"metadata":{"large":123456789012345678901}}"#;
        let b = br#"{"source":"test","trajectory_key":"b","call_key":"b1","source_sequence":0,"valid":true,"external_cid":10,"input":{"messages":[{"text":"error"}],"flag":false},"output":null,"metadata":{}}"#;
        let c = br#"{"source":"test","trajectory_key":"a","call_key":"a2","source_sequence":2,"valid":false,"external_cid":20,"input":[],"output":null,"metadata":{}}"#;
        store
            .append_batch([a.as_slice(), b, c].map(CanonicalCall::from_json))
            .unwrap();
        drop(store);
        let mut store = Store::open(path, OpenMode::Read).unwrap();
        let (metadata, _) = execute(&mut store, &query("T01", "metadata", serde_json::json!({})));
        assert_eq!(
            rows(&metadata)
                .iter()
                .map(|r| r["cid"].as_u64().unwrap())
                .collect::<Vec<_>>(),
            [10, 20, 30]
        );
        let (full, _) = execute(
            &mut store,
            &query(
                "T01",
                "recorded_calls_complete",
                serde_json::json!({"rid":"a","min_seq":1,"max_seq":1}),
            ),
        );
        assert_eq!(
            String::from_utf8(full).unwrap(),
            "{\"call\":{\"call_key\":\"a1\",\"cid\":30,\"input_bytes\":35,\"kind\":\"list\",\"rid\":\"a\",\"seq\":1,\"source\":\"test\",\"stamp\":null,\"valid\":true},\"input\":[{\"text\":\"error\"},{\"text\":\"error\"}],\"output\":1E+999,\"source_fields\":{\"large\":123456789012345678901}}\n"
        );
        let (counts, _) = execute(
            &mut store,
            &query(
                "T10",
                "per_trajectory_observed_call_counts",
                serde_json::json!({}),
            ),
        );
        assert_eq!(
            rows(&counts)[0],
            serde_json::json!({"rid":"a","calls":2,"valid_inputs":1,"input_bytes":37})
        );
        let (parts, _) = execute(
            &mut store,
            &query("T11", "input_part_reuse", serde_json::json!({})),
        );
        let h = format!("{:x}", Sha256::digest(br#"{"text":"error"}"#));
        let groups = rows(&parts);
        assert_eq!(groups.len(), 2);
        assert!(groups.contains(
            &serde_json::json!({"digest":h,"nbytes":16,"occurrences":3,"trajectories":2})
        ));
        let (search, _) = execute(
            &mut store,
            &query(
                "T03",
                "input_string_leaves",
                serde_json::json!({"needle":"error"}),
            ),
        );
        assert_eq!(
            String::from_utf8(search).unwrap(),
            "{\"cid\":10,\"offset\":0,\"path\":\"/messages/0/text\"}\n{\"cid\":30,\"offset\":0,\"path\":\"/0/text\"}\n{\"cid\":30,\"offset\":0,\"path\":\"/1/text\"}\n"
        );
        let (tail, _) = execute(
            &mut store,
            &query("T06", "tail", serde_json::json!({"cid":10,"k":0})),
        );
        assert_eq!(tail, b"[]\n");
        let (selected, _) = execute(
            &mut store,
            &query(
                "T02",
                "metadata",
                serde_json::json!({"min_seq":1,"max_seq":2,"valid_only":true}),
            ),
        );
        assert_eq!(rows(&selected).len(), 1);
        assert_eq!(rows(&selected)[0]["cid"], 30);
    }
}

#[test]
fn legacy_index_budget_roundtrips_but_does_not_limit_append_reopen_or_search() {
    let encoded = serde_json::to_value(Options::default()).unwrap();
    assert!(encoded.get("index_budget_bytes").is_none());
    for mechanism in [Mechanism::Flat, Mechanism::Sequence] {
        for old_limit in [0, 1, 2 * 1024 * 1024 * 1024_usize] {
            let mut legacy = serde_json::to_value(Options {
                mechanism,
                ..Options::default()
            })
            .unwrap();
            legacy["index_budget_bytes"] = serde_json::json!(old_limit);
            legacy["catalog_budget_bytes"] = serde_json::json!(old_limit);
            legacy["batch_budget_bytes"] = serde_json::json!(old_limit);
            let options: Options = serde_json::from_value(legacy.clone()).unwrap();
            // FORMAT integrity hashes use these exact serialized options.
            assert_eq!(serde_json::to_value(&options).unwrap(), legacy);
            let temp = tempfile::tempdir().unwrap();
            let path = temp.path().join("store");
            let mut store = Store::create(&path, options).unwrap();
            let a = br#"{"source":"test","trajectory_key":"a","call_key":"a1","source_sequence":1,"valid":true,"external_cid":101,"input":{"messages":[{"text":"needle"},{"text":"needle"}]},"output":null,"metadata":{}}"#;
            let b = br#"{"source":"test","trajectory_key":"a","call_key":"a2","source_sequence":2,"valid":true,"external_cid":303,"input":{"messages":[{"text":"needle"},{"text":"needle"},{"text":"needle"}]},"output":null,"metadata":{}}"#;
            store.append_batch([CanonicalCall::from_json(a)]).unwrap();
            drop(store);
            let mut store = Store::open(&path, OpenMode::Append).unwrap();
            store.append_batch([CanonicalCall::from_json(b)]).unwrap();
            drop(store);
            let mut store = Store::open(&path, OpenMode::Read).unwrap();
            let (result, _) = execute(
                &mut store,
                &query(
                    "T03",
                    "input_string_leaves",
                    serde_json::json!({"needle":"needle"}),
                ),
            );
            let expected = [(101, 2), (303, 3)]
                .into_iter()
                .flat_map(|(cid, count)| {
                    (0..count).map(move |i| {
                        serde_json::json!({
                            "cid":cid, "path":format!("/messages/{i}/text"), "offset":0,
                        })
                    })
                })
                .collect::<Vec<_>>();
            assert_eq!(rows(&result), expected);
        }
    }
}

#[test]
fn cid_and_scoped_search_keep_filters_errors_and_external_order_after_append_and_reopen() {
    for mechanism in [Mechanism::Flat, Mechanism::Sequence] {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("store");
        let mut store = Store::create(
            &path,
            Options {
                mechanism,
                ..Options::default()
            },
        )
        .unwrap();
        for (source, rid, cid, seq, valid) in [
            ("test", "a", Some(30), 5, true),
            ("test", "a", Some(20), 0, true),
            ("test", "a", Some(10), 5, false),
            ("other", "a", Some(40), 5, true),
            ("test", "b", Some(50), u64::MAX, true),
            ("test", "no_cid", None, 0, true),
        ] {
            let row = serde_json::json!({"source":source, "trajectory_key":rid,
                "call_key":format!("{source}-{rid}-{cid:?}"), "source_sequence":seq,
                "external_cid":cid, "valid":valid, "input":["needle"],
                "output":null, "metadata":{}});
            store
                .append_batch([CanonicalCall::from_json(&serde_json::to_vec(&row).unwrap())])
                .unwrap();
        }
        for reopened in [false, true] {
            if reopened {
                drop(store);
                store = Store::open(&path, OpenMode::Read).unwrap();
            }
            let (result, _) = execute(
                &mut store,
                &query(
                    "T06",
                    "full",
                    serde_json::json!({"cid":30,"rid":"a","min_seq":5,"max_seq":5}),
                ),
            );
            assert_eq!(result, b"[\"needle\"]\n");
            for extra in [
                serde_json::json!({"cid":999}),
                serde_json::json!({"cid":30,"rid":"b"}),
                serde_json::json!({"cid":30,"source":"other"}),
                serde_json::json!({"cid":10,"valid_only":true}),
                serde_json::json!({"cid":20,"min_seq":5}),
            ] {
                assert!(
                    execute(&mut store, &query("T02", "metadata", extra.clone()))
                        .0
                        .is_empty()
                );
                assert!(matches!(
                    store.query_workload(
                        &query("T06", "full", extra),
                        &SearchOptions::default(),
                        &mut Vec::new()
                    ),
                    Err(Error::NotFound(_))
                ));
            }
            let (result, _) = execute(
                &mut store,
                &query(
                    "T02",
                    "metadata",
                    serde_json::json!({"rid":"b","min_seq":u64::MAX,"max_seq":u64::MAX}),
                ),
            );
            assert_eq!(rows(&result)[0]["cid"], 50);
            for plan in [
                SearchPlan::ScopeFirst,
                SearchPlan::ContentFirst,
                SearchPlan::ContentPlacements,
                SearchPlan::Auto,
            ] {
                let mut result = Vec::new();
                let options = SearchOptions {
                    plan,
                    ..SearchOptions::default()
                };
                let stats = store.query_workload(&query("T08", "session_input_string_leaves",
                    serde_json::json!({"rid":"a","min_seq":5,"max_seq":5,"needle":"needle"})),
                    &options, &mut result).unwrap();
                assert_eq!(stats.rows, 2);
                assert_eq!(
                    rows(&result)
                        .iter()
                        .map(|r| r["cid"].as_u64().unwrap())
                        .collect::<Vec<_>>(),
                    [10, 30]
                );
                let hits = store
                    .search(
                        "needle",
                        &Scope {
                            trajectory_key: Some("a".into()),
                            min_sequence: Some(5),
                            max_sequence: Some(5),
                            valid_only: true,
                            ..Scope::default()
                        },
                        &SearchOptions {
                            order: SearchOrder::ExternalCid,
                            ..options
                        },
                    )
                    .unwrap()
                    .hits;
                assert_eq!(
                    hits.iter()
                        .map(|h| h.external_cid.unwrap())
                        .collect::<Vec<_>>(),
                    [30, 40]
                );
            }
            for (template, mode, extra) in [
                (
                    "T02",
                    "metadata",
                    serde_json::json!({"cid":30,"min_seq":6,"max_seq":5}),
                ),
                (
                    "T03",
                    "input_string_leaves",
                    serde_json::json!({"cid":30,"needle":"needle"}),
                ),
                ("T02", "metadata", serde_json::json!({"rid":"no_cid"})),
                (
                    "T03",
                    "input_string_leaves",
                    serde_json::json!({"rid":"no_cid","needle":"needle"}),
                ),
            ] {
                assert!(matches!(
                    store.query_workload(
                        &query(template, mode, extra),
                        &SearchOptions::default(),
                        &mut Vec::new()
                    ),
                    Err(Error::InvalidQuery(_))
                ));
            }
        }
    }
}
