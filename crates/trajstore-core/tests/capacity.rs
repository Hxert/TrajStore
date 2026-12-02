use trajstore_core::*;

fn call(i: u64, input: Vec<u8>) -> CanonicalCall {
    CanonicalCall {
        source: "capacity".into(),
        trajectory_key: "session".into(),
        call_key: format!("call-{i}"),
        source_sequence: i,
        timestamp: None,
        valid: true,
        external_cid: Some(i + 1),
        input_json: input,
        output_json: b"null".to_vec(),
        metadata_json: b"{}".to_vec(),
    }
}

#[test]
fn one_atomic_batch_exceeds_ten_thousand_calls() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("store");
    let mut store = Store::create(&path, Options::default()).unwrap();
    let receipt = store
        .append_batch((0..10_001).map(|i| Ok(call(i, b"[]".to_vec()))))
        .unwrap();
    assert_eq!(receipt.inserted_calls, 10_001);
    drop(store);
    let mut store = Store::open(&path, OpenMode::Read).unwrap();
    assert_eq!(store.verify().unwrap().calls_verified, 10_001);
}

#[test]
fn more_than_five_hundred_twelve_committed_files_reopen_and_search() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("store");
    let mut store = Store::create(&path, Options::default()).unwrap();
    for i in 0..130 {
        store
            .append_batch([Ok(call(i, format!("[\"needle-{i}\"]").into_bytes()))])
            .unwrap();
    }
    assert!(store.inspect().unwrap().committed_data_files > 512);
    drop(store);
    let mut store = Store::open(&path, OpenMode::Read).unwrap();
    assert_eq!(
        store
            .search("needle-", &Scope::default(), &SearchOptions::default())
            .unwrap()
            .hits
            .len(),
        130
    );
    assert_eq!(store.verify().unwrap().calls_verified, 130);
}

#[test]
fn arrays_exceed_one_million_values_and_node_items() {
    let mut input = Vec::with_capacity(5_000_010);
    input.push(b'[');
    for i in 0..1_000_001 {
        if i != 0 {
            input.push(b',');
        }
        input.extend_from_slice(b"null");
    }
    input.push(b']');
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("store");
    let mut store = Store::create(
        &path,
        Options {
            mechanism: Mechanism::Flat,
            ..Options::default()
        },
    )
    .unwrap();
    store.append_batch([Ok(call(0, input.clone()))]).unwrap();
    drop(store);
    let mut store = Store::open(&path, OpenMode::Read).unwrap();
    assert_eq!(store.restore_bytes(CallId(1), Field::Input).unwrap(), input);
    assert_eq!(store.verify().unwrap().calls_verified, 1);
}

#[test]
fn deep_values_and_long_identifiers_literals_preserve_exact_results() {
    // A larger OS thread stack is a system resource, not a data-depth policy.
    std::thread::Builder::new().stack_size(32 * 1024 * 1024).spawn(|| {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("store");
        let input = format!("{}\"needle\"{}", "[".repeat(1100), "]".repeat(1100));
        let envelope = format!(r#"{{"source":"capacity","trajectory_key":"session","call_key":"deep","source_sequence":0,"valid":true,"external_cid":1,"input":{input},"output":null,"metadata":{{}}}}"#);
        let deep = CanonicalCall::from_json(envelope.as_bytes()).unwrap();
        let mut store = Store::create(&path, Options { mechanism: Mechanism::Flat, ..Options::default() }).unwrap();
        store.append_batch([Ok(deep)]).unwrap();
        let needle = "x".repeat(70_000);
        let value = serde_json::to_vec(&vec![&needle]).unwrap();
        let mut long = call(1, value.clone());
        long.call_key = "k".repeat(5000); long.timestamp = Some("t".repeat(5000));
        store.append_batch([Ok(long)]).unwrap();
        drop(store);
        let mut store = Store::open(&path, OpenMode::Read).unwrap();
        assert_eq!(store.restore_bytes(CallId(1), Field::Input).unwrap(), input.as_bytes());
        assert_eq!(store.restore_bytes(CallId(2), Field::Input).unwrap(), value);
        for plan in [SearchPlan::ScopeFirst, SearchPlan::ContentFirst, SearchPlan::ContentPlacements, SearchPlan::Auto] {
            let options = SearchOptions { plan, ..SearchOptions::default() };
            let result = store.search("needle", &Scope::default(), &options).unwrap();
            assert_eq!(result.hits.len(), 1);
            assert_eq!(result.hits[0].json_pointer, "/0".repeat(1100));
            assert_eq!(store.search(&needle, &Scope::default(), &options).unwrap().hits.len(), 1);
        }
    }).unwrap().join().unwrap();
}
