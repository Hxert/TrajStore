use serde_json::{Value, json};
use std::{
    fs,
    io::{Seek, SeekFrom, Write},
};
use trajstore_core::{
    CallId, CanonicalCall, Error, Mechanism, OpenMode, Options, Scope, SearchHit, SearchLimits,
    SearchOptions, SearchOrder, SearchPlan, Store,
};

fn record(i: usize, input: Value) -> CanonicalCall {
    CanonicalCall {
        source: "A".into(),
        trajectory_key: "one".into(),
        call_key: format!("c{i}"),
        source_sequence: i as u64,
        timestamp: None,
        valid: true,
        external_cid: Some(10000 - i as u64),
        input_json: serde_json::to_vec(&input).unwrap(),
        output_json: br#"{"value":"output-only-marker banana"}"#.to_vec(),
        metadata_json: br#"{"value":"metadata-only-marker banana"}"#.to_vec(),
    }
}

// Independent logical JSON walk. It does not consult any engine nodes or indexes.
fn leaves(value: &Value, path: String, literal: &str, out: &mut Vec<(String, u64)>) {
    match value {
        Value::String(text) => {
            let text: Vec<char> = text.chars().collect();
            let needle: Vec<char> = literal.chars().collect();
            for (at, window) in text.windows(needle.len()).enumerate() {
                if window == needle {
                    out.push((path.clone(), at as u64));
                }
            }
        }
        Value::Array(items) => {
            for (i, item) in items.iter().enumerate() {
                leaves(item, format!("{path}/{i}"), literal, out);
            }
        }
        Value::Object(fields) => {
            for (key, item) in fields {
                if key == "data" && fields.get("type") == Some(&json!("base64")) {
                    continue;
                }
                let key = key.replace('~', "~0").replace('/', "~1");
                leaves(item, format!("{path}/{key}"), literal, out);
            }
        }
        _ => {}
    }
}
fn oracle(
    rows: &[CanonicalCall],
    literal: &str,
    scope: &Scope,
    order: SearchOrder,
) -> Vec<SearchHit> {
    let mut hits = Vec::new();
    for (i, c) in rows.iter().enumerate() {
        if scope.source.as_ref().is_some_and(|x| x != &c.source)
            || scope
                .trajectory_key
                .as_ref()
                .is_some_and(|x| x != &c.trajectory_key)
            || scope.min_sequence.is_some_and(|x| c.source_sequence < x)
            || scope.max_sequence.is_some_and(|x| c.source_sequence > x)
            || scope.valid_only && !c.valid
        {
            continue;
        }
        let mut local = Vec::new();
        leaves(
            &serde_json::from_slice::<Value>(&c.input_json).unwrap(),
            String::new(),
            literal,
            &mut local,
        );
        hits.extend(
            local
                .into_iter()
                .map(|(json_pointer, codepoint_offset)| SearchHit {
                    call_id: CallId(i as u64 + 1),
                    external_cid: c.external_cid,
                    json_pointer,
                    codepoint_offset,
                }),
        );
    }
    hits.sort_by_key(|h| {
        (
            if order == SearchOrder::CallId {
                h.call_id.0
            } else {
                h.external_cid.unwrap()
            },
            h.json_pointer.clone(),
            h.codepoint_offset,
        )
    });
    hits
}
fn configured(layout: Mechanism) -> Options {
    Options {
        mechanism: layout,
        page_bytes: 512,
        page_cache_bytes: 2048,
        ..Options::default()
    }
}

#[test]
fn empty_trigram_intersection_skips_traversal_without_losing_later_matches() {
    for layout in [Mechanism::Sequence, Mechanism::Flat] {
        let dir = tempfile::tempdir().unwrap();
        let mut store = Store::create(dir.path().join("s"), configured(layout)).unwrap();
        let mut rows = vec![record(0, json!(["abc", "bcd"]))];
        store.append_batch(rows.iter().cloned().map(Ok)).unwrap();

        // Both postings exist, but belong to different strings: checking only
        // for a missing trigram cannot prove this intersection is empty.
        for literal in ["abc", "bcd"] {
            assert_eq!(
                store
                    .search(literal, &Scope::default(), &SearchOptions::default())
                    .unwrap()
                    .hits
                    .len(),
                1
            );
        }
        for literal in ["abcd", "zzzy"] {
            let result = store
                .search(literal, &Scope::default(), &SearchOptions::default())
                .unwrap();
            assert!(result.hits.is_empty());
            assert_eq!(result.stats.forward_nodes_visited, 0);
            assert_eq!(result.stats.unique_strings_verified, 0);
            if literal == "abcd" {
                assert!(result.stats.trigram_seed_postings > 0);
            }
        }

        // A candidate is not an exact match. Continue with the existing search
        // when the intersection becomes nonempty, including after an append.
        for (i, text) in [(1, "abcXbcd"), (2, "abcd")] {
            let row = record(i, json!([text]));
            store.append_batch([Ok(row.clone())]).unwrap();
            rows.push(row);
            let result = store
                .search("abcd", &Scope::default(), &SearchOptions::default())
                .unwrap();
            assert_eq!(
                result.hits,
                oracle(&rows, "abcd", &Scope::default(), SearchOrder::CallId)
            );
            assert!(result.stats.forward_nodes_visited > 0);
            assert!(result.stats.unique_strings_verified > 0);
        }
    }
}

#[test]
fn content_derived_trigrams_preserve_unseen_literals_scopes_and_append() {
    let values = [
        json!([
            "abcXbcd",
            "abc",
            "bcd",
            "aaaaa",
            "中😀文 e\u{301} é ABC abc\nxyz"
        ]),
        json!({"hidden": {"type":"base64", "data":"visible needle"}, "x":"visible needle"}),
        json!(["unrelated data", "abcXbcd", "repeated repeated", "中😀文"]),
        json!(["abcd", "visible needle", "append-only novel"]),
    ];
    let mut rows: Vec<_> = values
        .into_iter()
        .enumerate()
        .map(|(i, v)| record(i, v))
        .collect();
    rows[2].trajectory_key = "two".into();
    rows[2].valid = false;
    let mut literals = vec![
        "ab".to_string(),
        "中".into(),
        "é".into(),
        "aaaa".into(),
        "abcd".into(),
        "absent-query-never-recorded".into(),
        "output-only-marker".into(),
        "metadata-only-marker".into(),
        "append-only novel".into(),
    ];
    // Generate queries only after constructing the corpus. No keyword list is supplied to indexing.
    let chars: Vec<_> = "中😀文 e\u{301} é ABC abc\nxyz visible needle"
        .chars()
        .collect();
    for length in [3, 4, 7] {
        literals.extend(chars.windows(length).map(|s| s.iter().collect::<String>()));
    }
    for layout in [Mechanism::Sequence, Mechanism::Flat] {
        for enabled in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("store");
            let mut options = configured(layout);
            options.text_index = enabled;
            let mut store = Store::create(&path, options).unwrap();
            for row in &rows {
                store.append_batch([Ok(row.clone())]).unwrap();
            }
            let count = store.inspect().unwrap().text_index_strings;
            store.append_batch([Ok(rows[0].clone())]).unwrap();
            assert_eq!(count, store.inspect().unwrap().text_index_strings);
            store.verify().unwrap();
            drop(store);
            let mut store = Store::open(&path, OpenMode::Read).unwrap();
            for literal in &literals {
                for scope in [
                    Scope::default(),
                    Scope {
                        source: Some("A".into()),
                        trajectory_key: Some("one".into()),
                        min_sequence: Some(1),
                        max_sequence: Some(3),
                        valid_only: true,
                    },
                ] {
                    for plan in [
                        SearchPlan::ScopeFirst,
                        SearchPlan::ContentFirst,
                        SearchPlan::ContentPlacements,
                        SearchPlan::Auto,
                    ] {
                        let options = SearchOptions {
                            plan,
                            ..SearchOptions::default()
                        };
                        let result = store.search(literal, &scope, &options).unwrap();
                        assert_eq!(
                            result.hits,
                            oracle(&rows, literal, &scope, SearchOrder::CallId),
                            "enabled={enabled} literal={literal:?} plan={plan:?}"
                        );
                        assert_eq!(
                            result.stats.text_index_used,
                            enabled && literal.chars().count() >= 3
                        );
                    }
                }
            }
            // Both trigrams exist in a false-positive string; exact matching must reject it.
            let result = store
                .search(
                    "abcd",
                    &Scope::default(),
                    &SearchOptions {
                        plan: SearchPlan::ContentFirst,
                        ..SearchOptions::default()
                    },
                )
                .unwrap();
            assert_eq!(result.hits.len(), 1);
            if enabled {
                assert!(result.stats.text_candidates > result.hits.len());
                assert!(result.stats.unique_strings_verified < count);
                assert!(store.inspect().unwrap().text_index_file_bytes > 0);
            }
        }
    }
}

#[test]
fn text_index_missing_or_damaged_committed_file_is_an_error() {
    for missing in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("store");
        let mut store = Store::create(&path, Options::default()).unwrap();
        store
            .append_batch([Ok(record(0, json!(["searchable content"])))])
            .unwrap();
        drop(store);
        let file = fs::read_dir(path.join("text_indexes"))
            .unwrap()
            .next()
            .unwrap()
            .unwrap()
            .path();
        if missing {
            fs::remove_file(file).unwrap();
        } else {
            fs::OpenOptions::new()
                .write(true)
                .open(file)
                .unwrap()
                .set_len(70)
                .unwrap();
        }
        assert!(Store::open(&path, OpenMode::Read).is_err());
    }
}

#[test]
fn exact_paths_unicode_overlap_visibility_and_input_only() {
    let root = json!({
        "messages": [
            {"content":"中😀banana e\u{301} é\n\u{0}", "role":"user"},
            {"content":"中😀banana e\u{301} é\n\u{0}", "role":"user"}
        ],
        "": {"a/b~c": ["banana", ["😀banana", "ab", "cd"]]},
        "binary": {"type":"base64", "data":{"nested":"banana 😀"}, "mirror":{"nested":"banana 😀"}},
        "visible": {"type":"BASE64", "data":"banana"},
        "typed": {"type":["base64"], "data":"banana"},
        "key-only-marker": 123
    });
    let rows = vec![
        record(0, root.clone()),
        // The same value is both an input root and a nested subtree.
        record(1, json!({"embedded":root, "items": vec!["banana"; 13]})),
        record(2, json!(["ab", "cd"])),
    ];
    for layout in [Mechanism::Flat, Mechanism::Sequence] {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("store");
        let mut store = Store::create(&path, configured(layout)).unwrap();
        for row in &rows {
            store.append_batch([Ok(row.clone())]).unwrap();
        }
        store.verify().unwrap();
        drop(store);
        let mut store = Store::open(&path, OpenMode::Read).unwrap();
        for literal in [
            "ana",
            "😀",
            "e\u{301}",
            "é",
            "\n",
            "\u{0}",
            "base64",
            "key-only-marker",
            "output-only-marker",
            "metadata-only-marker",
            "bc",
            "ABSENT",
        ] {
            for order in [SearchOrder::CallId, SearchOrder::ExternalCid] {
                let expected = oracle(&rows, literal, &Scope::default(), order);
                for plan in [
                    SearchPlan::ScopeFirst,
                    SearchPlan::ContentFirst,
                    SearchPlan::ContentPlacements,
                    SearchPlan::Auto,
                ] {
                    let result = store
                        .search(
                            literal,
                            &Scope::default(),
                            &SearchOptions {
                                plan,
                                order,
                                ..SearchOptions::default()
                            },
                        )
                        .unwrap();
                    assert_eq!(result.hits, expected, "{layout:?} {literal:?} {plan:?}");
                    assert_eq!(result.stats.fallback_count, 0);
                    assert_eq!(result.stats.result_items, expected.len());
                }
            }
        }
        let result = store
            .search("ana", &Scope::default(), &SearchOptions::default())
            .unwrap();
        assert!(result.stats.unique_strings_verified < result.hits.len() as u64);
    }
}

#[test]
fn sequence_offsets_after_edits_nested_arrays_and_scope_filters() {
    let original: Vec<Value> = (0..225)
        .map(|i| json!({"text":format!("hit 中 {i}"), "again":["hit","hit"]}))
        .collect();
    let mut inserted = original.clone();
    inserted.insert(3, json!({"text":"insert hit"}));
    let deleted: Vec<_> = inserted
        .iter()
        .enumerate()
        .filter(|(i, _)| i % 5 != 0)
        .map(|(_, x)| x.clone())
        .collect();
    let mut reordered = deleted.clone();
    reordered.reverse();
    let repeated = original[20..110]
        .iter()
        .cycle()
        .take(180)
        .cloned()
        .collect();
    let variants = [
        original.clone(),
        inserted,
        deleted,
        reordered,
        original[..30].to_vec(),
        repeated,
    ];
    let mut rows: Vec<_> = variants
        .into_iter()
        .enumerate()
        .map(|(i, messages)| record(i, json!({"messages":messages})))
        .collect();
    rows[1].valid = false;
    rows[2].trajectory_key = "two".into();
    rows[3].source = "B".into();
    let scopes = [
        Scope::default(),
        Scope {
            source: Some("A".into()),
            trajectory_key: Some("one".into()),
            min_sequence: Some(1),
            max_sequence: Some(4),
            valid_only: true,
        },
        Scope {
            min_sequence: Some(2),
            max_sequence: Some(2),
            ..Scope::default()
        },
        Scope {
            trajectory_key: Some("unknown".into()),
            ..Scope::default()
        },
        Scope {
            source: Some("B".into()),
            ..Scope::default()
        },
    ];
    for layout in [Mechanism::Flat, Mechanism::Sequence] {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("s");
        let mut store = Store::create(&path, configured(layout)).unwrap();
        for row in &rows {
            store.append_batch([Ok(row.clone())]).unwrap();
        }
        drop(store);
        let mut store = Store::open(path, OpenMode::Read).unwrap();
        for scope in &scopes {
            let expected = oracle(&rows, "hit", scope, SearchOrder::ExternalCid);
            for plan in [
                SearchPlan::ScopeFirst,
                SearchPlan::ContentFirst,
                SearchPlan::ContentPlacements,
                SearchPlan::Auto,
            ] {
                let result = store
                    .search(
                        "hit",
                        scope,
                        &SearchOptions {
                            plan,
                            order: SearchOrder::ExternalCid,
                            ..SearchOptions::default()
                        },
                    )
                    .unwrap();
                assert_eq!(result.hits, expected, "{layout:?} {plan:?} {scope:?}");
            }
        }
    }
}

#[test]
fn fallback_discards_partial_results_and_reports_work() {
    let temp = tempfile::tempdir().unwrap();
    let mut store = Store::create(temp.path().join("s"), Options::default()).unwrap();
    let rows: Vec<_> = (0..8)
        .map(|i| record(i, json!({"items":vec!["banana";30]})))
        .collect();
    store.append_batch(rows.iter().cloned().map(Ok)).unwrap();
    let expected = oracle(&rows, "ana", &Scope::default(), SearchOrder::CallId);
    let result = store
        .search(
            "ana",
            &Scope::default(),
            &SearchOptions {
                plan: SearchPlan::ContentFirst,
                limits: SearchLimits {
                    placements: Some(10),
                    ..SearchLimits::default()
                },
                ..SearchOptions::default()
            },
        )
        .unwrap();
    assert_eq!(result.hits, expected);
    assert_eq!(result.stats.fallback_count, 1);
    assert_eq!(result.stats.executed_plan, SearchPlan::ScopeFirst);
    assert!(result.stats.reverse_edges_visited > 0);
    assert_eq!(result.stats.placement_candidates, 10);
    assert!(result.stats.unique_strings_verified > 0);
    // The placement plan honors the same caller threshold. It reads one row
    // per matching string ("banana" here), so a limit of 0 trips before the
    // first row and it falls back the same way, walking no reverse edge.
    let result = store
        .search(
            "ana",
            &Scope::default(),
            &SearchOptions {
                plan: SearchPlan::ContentPlacements,
                limits: SearchLimits {
                    placements: Some(0),
                    ..SearchLimits::default()
                },
                ..SearchOptions::default()
            },
        )
        .unwrap();
    assert_eq!(result.hits, expected);
    assert_eq!(result.stats.fallback_count, 1);
    assert_eq!(result.stats.executed_plan, SearchPlan::ScopeFirst);
    assert_eq!(result.stats.reverse_edges_visited, 0);
    assert_eq!(result.stats.placement_candidates, 0);
    // Unlimited, it reads placement rows and never touches reverse edges.
    let result = store
        .search(
            "ana",
            &Scope::default(),
            &SearchOptions {
                plan: SearchPlan::ContentPlacements,
                ..SearchOptions::default()
            },
        )
        .unwrap();
    assert_eq!(result.hits, expected);
    assert_eq!(result.stats.fallback_count, 0);
    assert_eq!(result.stats.executed_plan, SearchPlan::ContentPlacements);
    assert_eq!(result.stats.reverse_edges_visited, 0);
    // Three strings contain "ana": the input's "banana" and the output- and
    // metadata-only markers. All three are looked up; only the input string
    // has a placement row, holding one pointer for each of the 8 calls.
    assert_eq!(result.stats.placement_candidates, 3);
    assert_eq!(result.stats.placement_entries, 30);
    assert_eq!(result.stats.placement_calls, 30 * 8);
}

#[test]
fn rejected_queries_do_not_poison_instance_or_silently_truncate() {
    let temp = tempfile::tempdir().unwrap();
    let mut store = Store::create(temp.path().join("s"), Options::default()).unwrap();
    assert!(
        store
            .search("x", &Scope::default(), &SearchOptions::default())
            .unwrap()
            .hits
            .is_empty()
    );
    let mut row = record(0, json!(["xx"]));
    row.external_cid = None;
    store.append_batch([Ok(row)]).unwrap();
    assert!(matches!(
        store.search("", &Scope::default(), &SearchOptions::default()),
        Err(Error::InvalidQuery(_))
    ));
    assert!(matches!(
        store.search(
            "x",
            &Scope {
                min_sequence: Some(2),
                max_sequence: Some(1),
                ..Scope::default()
            },
            &SearchOptions::default()
        ),
        Err(Error::InvalidQuery(_))
    ));
    assert!(matches!(
        store.search(
            "absent-trigram",
            &Scope::default(),
            &SearchOptions {
                order: SearchOrder::ExternalCid,
                ..SearchOptions::default()
            }
        ),
        Err(Error::InvalidQuery(_))
    ));
    assert_eq!(
        store
            .search(
                "x",
                &Scope::default(),
                &SearchOptions {
                    limits: SearchLimits {
                        workspace_bytes: 1,
                        ..SearchLimits::default()
                    },
                    ..SearchOptions::default()
                }
            )
            .unwrap()
            .hits
            .len(),
        2
    );
    assert_eq!(
        store
            .search("x", &Scope::default(), &SearchOptions::default())
            .unwrap()
            .hits
            .len(),
        2
    );
}

#[test]
fn incremental_roots_idempotency_and_atomic_index_visibility() {
    let temp = tempfile::tempdir().unwrap();
    let mut store = Store::create(temp.path().join("s"), Options::default()).unwrap();
    let first = record(0, json!(["same"]));
    store.append_batch([Ok(first.clone())]).unwrap();
    let before = store.inspect().unwrap();
    let indexed = store.build_index().unwrap();
    assert!(indexed.already_indexed);
    assert_eq!(indexed.generation, before.generation);
    assert_eq!(indexed.new_file_bytes, 0);
    store.append_batch([Ok(first.clone())]).unwrap();
    assert_eq!(
        store.inspect().unwrap().index_file_bytes,
        before.index_file_bytes
    );
    let second = record(1, json!(["same"]));
    store.append_batch([Ok(second)]).unwrap();
    assert_eq!(store.inspect().unwrap().nodes, before.nodes);
    assert_eq!(store.inspect().unwrap().reverse_edges, before.reverse_edges);
    assert_eq!(
        store
            .search("same", &Scope::default(), &SearchOptions::default())
            .unwrap()
            .hits
            .len(),
        2
    );
    let generation = store.generation();
    assert!(
        store
            .append_batch([
                Ok(record(2, json!(["unpublished"]))),
                Ok(record(0, json!(["conflict"])))
            ])
            .is_err()
    );
    assert_eq!(store.generation(), generation);
    assert!(
        store
            .search("unpublished", &Scope::default(), &SearchOptions::default())
            .unwrap()
            .hits
            .is_empty()
    );
    let verified = store.verify().unwrap();
    assert_eq!(verified.indexed_nodes_verified, before.nodes);
}

#[test]
fn missing_or_corrupt_committed_position_index_is_fatal() {
    for missing in [true, false] {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("s");
        let mut store = Store::create(&path, Options::default()).unwrap();
        store.append_batch([Ok(record(0, json!(["hit"])))]).unwrap();
        drop(store);
        let file = fs::read_dir(path.join("indexes"))
            .unwrap()
            .next()
            .unwrap()
            .unwrap()
            .path();
        if missing {
            fs::remove_file(file).unwrap();
        } else {
            let mut file = fs::OpenOptions::new().write(true).open(file).unwrap();
            file.seek(SeekFrom::Start(150)).unwrap();
            file.write_all(&[0xff, 0xff, 0xff, 0xff]).unwrap();
        }
        assert!(Store::open(path, OpenMode::Read).is_err());
    }
}

#[test]
fn index_write_failure_never_publishes_new_data() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("s");
    let mut store = Store::create(&path, Options::default()).unwrap();
    store.append_batch([Ok(record(0, json!(["old"])))]).unwrap();
    fs::rename(path.join("indexes"), path.join("saved-indexes")).unwrap();
    fs::write(path.join("indexes"), b"blocked").unwrap();
    assert!(store.append_batch([Ok(record(1, json!(["new"])))]).is_err());
    assert!(matches!(
        store.search("old", &Scope::default(), &SearchOptions::default()),
        Err(Error::WriterFailed)
    ));
    fs::remove_file(path.join("indexes")).unwrap();
    fs::rename(path.join("saved-indexes"), path.join("indexes")).unwrap();
    drop(store);
    let mut store = Store::open(path, OpenMode::Append).unwrap();
    assert_eq!(store.verify().unwrap().calls_verified, 1);
    assert!(
        store
            .search("new", &Scope::default(), &SearchOptions::default())
            .unwrap()
            .hits
            .is_empty()
    );
    store.append_batch([Ok(record(1, json!(["new"])))]).unwrap();
    assert_eq!(
        store
            .search("new", &Scope::default(), &SearchOptions::default())
            .unwrap()
            .hits
            .len(),
        1
    );
}

/// Auto picks a plan from selected calls and the content plan's candidate
/// count, records both, and returns exactly what either explicit plan returns.
#[test]
fn auto_planner_follows_frozen_rule_and_matches_explicit_plans() {
    let temp = tempfile::tempdir().unwrap();
    let mut store = Store::create(temp.path().join("s"), Options::default()).unwrap();
    // "common" sits in one distinct string per call, so its rarest trigram has
    // about as many postings as there are calls. The small trajectory has a
    // single call, which is the only scope here narrow enough that
    // `calls * 200` falls below that posting count.
    let mut rows = Vec::new();
    for i in 0..300 {
        rows.push(record(i, json!([format!("common word {i}"), "rare-alpha"])));
    }
    let mut small = Vec::new();
    for i in 300..301 {
        let mut r = record(i, json!([format!("common word {i}")]));
        r.trajectory_key = "small".into();
        small.push(r);
    }
    store
        .append_batch(rows.iter().chain(&small).cloned().map(Ok))
        .unwrap();
    rows.extend(small);
    let small_scope = Scope {
        trajectory_key: Some("small".into()),
        ..Scope::default()
    };
    let cases = [
        // One candidate string against every call: content.
        (
            "rare-alpha",
            Scope::default(),
            SearchPlan::ContentPlacements,
        ),
        // 1 call against ~301 candidate strings: scope.
        ("common", small_scope.clone(), SearchPlan::ScopeFirst),
        // Every call against ~301 candidate strings: content.
        ("common", Scope::default(), SearchPlan::ContentPlacements),
        // Absent trigram: 0 candidates, so never scope, however small the scope.
        ("zqzqzq", small_scope.clone(), SearchPlan::ContentPlacements),
        // No trigrams: every node is a candidate, so one call loses to it.
        ("co", small_scope, SearchPlan::ScopeFirst),
        ("co", Scope::default(), SearchPlan::ContentPlacements),
    ];
    for (literal, scope, chosen) in cases {
        let auto = store
            .search(
                literal,
                &scope,
                &SearchOptions {
                    plan: SearchPlan::Auto,
                    ..SearchOptions::default()
                },
            )
            .unwrap();
        assert_eq!(auto.stats.requested_plan, SearchPlan::Auto);
        assert_eq!(auto.stats.executed_plan, chosen, "{literal:?} {scope:?}");
        assert_eq!(
            auto.hits,
            oracle(&rows, literal, &scope, SearchOrder::CallId),
            "{literal:?} {scope:?}"
        );
        let selected = auto.stats.selected_calls as u64;
        assert_eq!(
            chosen == SearchPlan::ScopeFirst,
            selected * 200 < auto.stats.planner_candidates,
            "{literal:?}: {selected} calls vs {} candidates",
            auto.stats.planner_candidates
        );
        if literal == "co" {
            assert_eq!(
                auto.stats.planner_candidates,
                store.inspect().unwrap().nodes as u64
            );
        }
        if literal == "zqzqzq" {
            assert_eq!(auto.stats.planner_candidates, 0);
            assert!(auto.hits.is_empty());
        }
    }
    // Explicit plans never report a planner estimate.
    let explicit = store
        .search("common", &Scope::default(), &SearchOptions::default())
        .unwrap();
    assert_eq!(explicit.stats.planner_candidates, 0);
    assert_eq!(explicit.stats.executed_plan, SearchPlan::ScopeFirst);
}
