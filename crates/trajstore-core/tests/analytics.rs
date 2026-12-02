use serde_json::{Value, json};
use trajstore_core::*;

fn call(
    cid: u64,
    source: &str,
    rid: &str,
    model: &str,
    tools: &[&str],
    turns: usize,
    valid: bool,
) -> CanonicalCall {
    CanonicalCall::from_json(&serde_json::to_vec(&json!({
        "source":source,"trajectory_key":rid,"call_key":format!("c{cid}"),"source_sequence":cid,
        "external_cid":cid,"valid":valid,
        "input":{"model":model,"messages":(0..turns).map(|_|json!({"role":"user","content":"hi"})).collect::<Vec<_>>(),
                 "tools":[{"name":"defined_only"}]},
        "output":{"response_data":{"content":tools.iter().map(|t|json!({"type":"tool_use","name":t})).collect::<Vec<_>>()}},
        "metadata":{"status":429}
    })).unwrap()).unwrap()
}
fn query(store: &mut Store, template: &str, extra: Value) -> (Vec<Value>, WorkloadStats) {
    let mut q = json!({"template":template,"mode":"","source":"s"});
    q.as_object_mut()
        .unwrap()
        .extend(extra.as_object().unwrap().clone());
    let mut output = Vec::new();
    let stats = store
        .query_workload(
            &serde_json::from_value(q).unwrap(),
            &SearchOptions::default(),
            &mut output,
        )
        .unwrap();
    let rows: Vec<Value> = output
        .split(|b| *b == b'\n')
        .filter(|s| !s.is_empty())
        .map(|s| serde_json::from_slice(s).unwrap())
        .collect();
    assert_eq!(stats.rows, rows.len() as u64);
    assert_eq!(stats.bytes, output.len() as u64);
    (rows, stats)
}

#[test]
fn analytic_answers_survive_both_layouts_reopen_backfill_and_append() {
    for mechanism in [Mechanism::Flat, Mechanism::Sequence] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("store");
        let mut s = Store::create(
            &path,
            Options {
                mechanism,
                ..Options::default()
            },
        )
        .unwrap();
        s.append_batch([Ok(call(
            1,
            "s",
            "a",
            "m1",
            &["Read", "Write", "Read"],
            2,
            true,
        ))])
        .unwrap();
        assert!(!s.inspect().unwrap().analytical_indexes_ready);
        assert_eq!(
            query(&mut s, "T12", json!({"tool_name":"Read","threshold":2})).0,
            vec![json!({"rid":"a","tool_count":2})]
        );
        assert_eq!(
            query(&mut s, "T12", json!({"tool_name":"Write","threshold":1}))
                .0
                .len(),
            1
        );
        assert!(
            query(
                &mut s,
                "T12",
                json!({"tool_name":"defined_only","threshold":1})
            )
            .0
            .is_empty()
        );
        assert_eq!(
            query(&mut s, "T18", json!({"min_tools":2})).0,
            vec![json!({"rid":"a","unique_tools":2})]
        );
        assert_eq!(
            query(&mut s, "T17", json!({"tool_a":"Read","tool_b":"Read"}))
                .0
                .len(),
            1
        );
        assert_eq!(
            query(&mut s, "T14", json!({"min_turns":2})).0,
            vec![json!({"rid":"a","turn_count":2})]
        );
        let expected = vec![json!({"rid":"a","cid":1,"seq":1,"status":"429"})];
        assert_eq!(
            query(&mut s, "T15", json!({"status_list":["429","429"]})).0,
            expected
        );
        assert_eq!(
            query(&mut s, "T22", json!({"status_codes":["429"]})).0,
            expected
        );
        assert!(s.inspect().unwrap().analytical_index_accounted_bytes > 0);
        drop(s);
        let mut s = Store::open(&path, OpenMode::Append).unwrap();
        assert_eq!(query(&mut s, "T16", json!({"model_name":"m1"})).0.len(), 1);
        s.append_batch([Ok(call(2, "s", "b", "m1", &["Other"], 1, true))])
            .unwrap();
        assert!(!s.inspect().unwrap().analytical_indexes_ready);
        assert_eq!(query(&mut s, "T16", json!({"model_name":"m1"})).0.len(), 2);
        s.backfill_analytical_indexes().unwrap();
        assert_eq!(query(&mut s, "T16", json!({"model_name":"m1"})).0.len(), 2);
        assert_eq!(s.inspect().unwrap().analytical_index_calls, 2);
    }
}

#[test]
fn analytics_apply_scope_count_context_once_and_sort_ties_deterministically() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = Store::create(dir.path().join("s"), Options::default()).unwrap();
    s.append_batch([
        Ok(call(1, "s", "a", "m1", &["Read"], 2, true)),
        Ok(call(2, "s", "a", "m2", &["Write"], 3, true)),
        Ok(call(3, "other", "a", "m3", &["Read"], 9, true)),
        Ok(call(4, "s", "b", "m1", &[], 1, false)),
    ])
    .unwrap();
    assert_eq!(
        query(&mut s, "T13", json!({})).0,
        vec![json!({"rid":"a","model_sequence":"m1@1,m2@2"})]
    );
    assert_eq!(query(&mut s, "T20", json!({})).0, vec![json!({"rid":"a"})]);
    assert_eq!(
        query(&mut s, "T21", json!({"min_turns":3})).0,
        vec![json!({"rid":"a","dialogue_turns":3})]
    );
    assert!(query(&mut s, "T21", json!({"min_turns":4})).0.is_empty());
    assert!(query(&mut s, "T13", json!({"cid":1})).0.is_empty());
    assert!(
        query(
            &mut s,
            "T12",
            json!({"tool_name":"Read","threshold":1,"min_seq":2})
        )
        .0
        .is_empty()
    );
    assert_eq!(
        query(&mut s, "T16", json!({"model_name":"m1","valid_only":true})).0,
        vec![json!({"rid":"a"})]
    );
    assert!(
        query(
            &mut s,
            "T22",
            json!({"status_codes":["429"],"rid":"missing"})
        )
        .0
        .is_empty()
    );
    assert_eq!(
        query(&mut s, "T12", json!({"tool_name":"absent","threshold":0}))
            .0
            .len(),
        2
    );
    assert_eq!(query(&mut s, "T18", json!({"min_tools":0})).0.len(), 2);
    let top = query(&mut s, "T19", json!({"limit":1})).0;
    assert_eq!(top[0]["total_calls"], 2);
    assert_eq!(top[0]["tool_calls"], 2);
    assert_eq!(top[0]["dialogue_turns"], 3);
}

#[test]
fn direct_and_openai_outputs_use_same_tool_semantics_and_metadata_model_fallback() {
    for mechanism in [Mechanism::Flat, Mechanism::Sequence] {
        let dir = tempfile::tempdir().unwrap();
        let mut s = Store::create(
            dir.path().join("s"),
            Options {
                mechanism,
                ..Options::default()
            },
        )
        .unwrap();
        let mut c = call(1, "s", "a", "", &[], 0, true);
        c.output_json=br#"{"choices":[{"message":{"tool_calls":[{"function":{"name":"Read"}},{"function":{"name":"Read"}}]}}]}"#.to_vec();
        c.metadata_json = br#"{"model":"fallback","status":"timeout"}"#.to_vec();
        s.append_batch([Ok(c)]).unwrap();
        assert_eq!(
            query(&mut s, "T12", json!({"tool_name":"Read","threshold":2})).0[0]["tool_count"],
            2
        );
        assert_eq!(
            query(&mut s, "T16", json!({"model_name":"fallback"}))
                .0
                .len(),
            1
        );
        assert_eq!(
            query(&mut s, "T22", json!({"status_codes":["timeout"]}))
                .0
                .len(),
            1
        );
        let mut c = call(2, "s", "b", "m1", &[], 0, true);
        c.output_json = br#"{"content":[{"type":"tool_use","name":"Read"}]}"#.to_vec();
        c.metadata_json = br#"{"export_fields":{"status":"429","model":"export-model"}}"#.to_vec();
        s.append_batch([Ok(c)]).unwrap();
        assert_eq!(
            query(&mut s, "T22", json!({"status_codes":["429"]}))
                .0
                .len(),
            1
        );
        assert_eq!(query(&mut s, "T16", json!({"model_name":"m1"})).0.len(), 1);
        assert!(
            query(&mut s, "T16", json!({"model_name":"export-model"}))
                .0
                .is_empty()
        );
        assert_eq!(
            query(&mut s, "T12", json!({"tool_name":"Read","threshold":1}))
                .0
                .len(),
            2
        );
    }
}
