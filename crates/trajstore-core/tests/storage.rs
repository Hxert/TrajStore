use std::{fs, io::Write};
use trajstore_core::{CallId, CanonicalCall, Error, Field, Mechanism, OpenMode, Options, Store};

fn call(key: &str, input: &[u8]) -> CanonicalCall {
    CanonicalCall {
        source: "fixture".into(),
        trajectory_key: "task".into(),
        call_key: key.into(),
        source_sequence: 0,
        timestamp: None,
        valid: true,
        external_cid: None,
        input_json: input.to_vec(),
        output_json: b"null".to_vec(),
        metadata_json: b"{}".to_vec(),
    }
}
fn options(mechanism: Mechanism) -> Options {
    Options {
        mechanism,
        page_bytes: 512,
        page_cache_bytes: 4096,
        ..Options::default()
    }
}

#[test]
fn exact_restore_reopen_and_relocate() {
    for mechanism in [Mechanism::Flat, Mechanism::Sequence] {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("store");
        let mut store = Store::create(&path, options(mechanism)).unwrap();
        let input = r#"{"z":null,"messages":[{"role":"user","content":"中文😀\n"},{"role":"user","content":"中文😀\n"}],"large":123456789012345678901234567890,"decimal":0.10000000000000000001,"negative":-0.00,"exponent":1E+999,"$serde_json::private::Number":"ordinary field"}"#;
        let expected = r#"{"$serde_json::private::Number":"ordinary field","decimal":0.10000000000000000001,"exponent":1E+999,"large":123456789012345678901234567890,"messages":[{"content":"中文😀\n","role":"user"},{"content":"中文😀\n","role":"user"}],"negative":-0.00,"z":null}"#;
        let mut row = call("one", input.as_bytes());
        row.external_cid = Some(10);
        row.output_json = b"[false,true,null,1.2300]".to_vec();
        row.metadata_json = br#"{"missing_is_not_null":null,"nested":[[1],[],[1]]}"#.to_vec();
        let receipt = store.append_batch([Ok(row.clone())]).unwrap();
        assert_eq!(receipt.call_ids, [CallId(1)]);
        assert_eq!(receipt.generation, 2);
        assert_eq!(
            store.restore_bytes(CallId(1), Field::Input).unwrap(),
            expected.as_bytes()
        );
        assert_eq!(store.lookup_external_cid(10).unwrap(), CallId(1));
        assert_eq!(
            store.lookup_source_key("fixture", "one").unwrap(),
            CallId(1)
        );
        assert!(matches!(
            Store::open(&path, OpenMode::Read),
            Err(Error::StoreBusy)
        ));
        assert!(matches!(
            Store::create(&path, Options::default()),
            Err(Error::Conflict(_))
        ));
        drop(store);
        let moved = temp.path().join("relocated 独立目录");
        fs::rename(path, &moved).unwrap();
        let mut store = Store::open(&moved, OpenMode::Read).unwrap();
        assert_eq!(
            store.restore_bytes(CallId(1), Field::Input).unwrap(),
            expected.as_bytes()
        );
        assert_eq!(
            store.restore_bytes(CallId(1), Field::Output).unwrap(),
            row.output_json
        );
        assert_eq!(
            store.restore_bytes(CallId(1), Field::Metadata).unwrap(),
            row.metadata_json
        );
        assert_eq!(store.verify().unwrap().calls_verified, 1);
        assert!(store.append_batch([Ok(row)]).is_err());
    }
}

#[test]
fn idempotency_keeps_occurrences_and_checks_complete_record() {
    let temp = tempfile::tempdir().unwrap();
    let mut store = Store::create(temp.path().join("s"), Options::default()).unwrap();
    let one = call("one", b"[1,1,2]");
    let first = store.append_batch([Ok(one.clone())]).unwrap();
    let nodes = store.inspect().unwrap().nodes;
    let retry = store
        .append_batch([Ok(one.clone()), Ok(one.clone())])
        .unwrap();
    assert_eq!(retry.call_ids, [CallId(1), CallId(1)]);
    assert_eq!(retry.inserted_calls, 0);
    assert_eq!(retry.already_present_calls, 2);
    assert_eq!(retry.generation, first.generation);
    let mut two = one.clone();
    two.call_key = "two".into();
    store.append_batch([Ok(two)]).unwrap();
    assert_eq!(store.inspect().unwrap().calls, 2);
    assert_eq!(store.inspect().unwrap().nodes, nodes);
    for change in 0..6 {
        let mut different = one.clone();
        match change {
            0 => different.input_json = b"[1,2]".to_vec(),
            1 => different.output_json = b"false".to_vec(),
            2 => different.metadata_json = br#"{"extra":true}"#.to_vec(),
            3 => different.valid = false,
            4 => different.timestamp = Some("different".into()),
            _ => different.trajectory_key = "other-task".into(),
        }
        assert!(matches!(
            store.append_batch([Ok(different)]),
            Err(Error::Conflict(_))
        ));
    }
    assert_eq!(store.verify().unwrap().calls_verified, 2);
}

#[test]
fn invalid_batch_is_atomic_and_external_ids_are_unique() {
    let temp = tempfile::tempdir().unwrap();
    let mut store = Store::create(temp.path().join("s"), Options::default()).unwrap();
    let mut one = call("one", b"[]");
    one.external_cid = Some(12);
    store.append_batch([Ok(one)]).unwrap();
    let before = store.inspect().unwrap();
    let error = Error::InvalidInput("bad later record".into());
    assert!(
        store
            .append_batch([Ok(call("two", b"[true]")), Err(error)])
            .is_err()
    );
    let after = store.inspect().unwrap();
    assert_eq!(after.generation, before.generation);
    assert_eq!(after.logical_file_bytes, before.logical_file_bytes);
    assert_eq!(after.calls, 1);
    let mut conflict = call("another", b"[]");
    conflict.external_cid = Some(12);
    assert!(matches!(
        store.append_batch([Ok(conflict)]),
        Err(Error::Conflict(_))
    ));
    let receipt = store.append_batch([Ok(call("two", b"[true]"))]).unwrap();
    assert_eq!(receipt.call_ids, [CallId(2)]);
}

#[test]
fn sequence_edits_ranges_duplicates_and_nested_arrays() {
    for mechanism in [Mechanism::Sequence, Mechanism::Flat] {
        let temp = tempfile::tempdir().unwrap();
        let mut store = Store::create(temp.path().join("s"), options(mechanism)).unwrap();
        let original: Vec<_> = (0..180)
            .map(|i| serde_json::json!({"n": i, "nested": [i, [i]], "text":"same"}))
            .collect();
        let mut variants = vec![original.clone()];
        let mut inserted = original.clone();
        inserted.splice(0..0, vec![serde_json::json!("front"); 70]);
        variants.push(inserted);
        let mut deleted = original.clone();
        deleted.drain(10..40);
        variants.push(deleted);
        let mut reversed = original.clone();
        reversed.reverse();
        variants.push(reversed);
        variants.push(original[..35].to_vec());
        variants.push(vec![original[2].clone(); 170]);
        variants.push(Vec::new());
        let mut envelopes = Vec::new();
        for (i, v) in variants.iter().enumerate() {
            envelopes.push(Ok(call(&format!("v{i}"), &serde_json::to_vec(v).unwrap())));
        }
        store.append_batch(envelopes).unwrap();
        assert_eq!(store.verify().unwrap().calls_verified, variants.len());
        drop(store);
        let mut store = Store::open(temp.path().join("s"), OpenMode::Read).unwrap();
        for (i, v) in variants.iter().enumerate() {
            let id = CallId(i as u64 + 1);
            assert_eq!(
                store.restore_bytes(id, Field::Input).unwrap(),
                serde_json::to_vec(v).unwrap()
            );
            for (start, count) in [(0, 0), (0, 3), (31, 90), (63, 65), (170, 20), (300, 1)] {
                let mut actual = Vec::new();
                store.messages(id, start, count, &mut actual).unwrap();
                let start = (start as usize).min(v.len());
                let end = (start + count as usize).min(v.len());
                assert_eq!(actual, serde_json::to_vec(&v[start..end]).unwrap());
            }
            for count in [0, 1, 65, 300] {
                let mut actual = Vec::new();
                store.tail(id, count, &mut actual).unwrap();
                assert_eq!(
                    actual,
                    serde_json::to_vec(&v[v.len().saturating_sub(count as usize)..]).unwrap()
                );
            }
        }
    }
}

#[test]
fn sharing_domains_are_trajectory_local() {
    let temp = tempfile::tempdir().unwrap();
    let mut store = Store::create(temp.path().join("s"), Options::default()).unwrap();
    let one = call("a", br#"["shared",{"k":"shared"}]"#);
    store.append_batch([Ok(one.clone())]).unwrap();
    let count = store.inspect().unwrap().nodes;
    let mut two = one;
    two.call_key = "b".into();
    two.trajectory_key = "another-task".into();
    store.append_batch([Ok(two)]).unwrap();
    assert_eq!(store.inspect().unwrap().nodes, count * 2);
    assert_eq!(store.verify().unwrap().calls_verified, 2);
}

#[test]
fn dedicated_large_pages_ignore_legacy_component_quotas() {
    let temp = tempfile::tempdir().unwrap();
    let mut store = Store::create(temp.path().join("large"), options(Mechanism::Sequence)).unwrap();
    let input = serde_json::to_vec(&vec!["x".repeat(100_000)]).unwrap();
    store.append_batch([Ok(call("large", &input))]).unwrap();
    assert_eq!(store.restore_bytes(CallId(1), Field::Input).unwrap(), input);
    assert_eq!(store.verify().unwrap().calls_verified, 1);
    let mut store = Store::create(
        temp.path().join("limited"),
        Options {
            legacy_batch_budget_bytes: Some(4096),
            legacy_catalog_budget_bytes: Some(1),
            ..Options::default()
        },
    )
    .unwrap();
    store.append_batch([Ok(call("big", &input))]).unwrap();
    assert_eq!(store.restore_bytes(CallId(1), Field::Input).unwrap(), input);
    assert_eq!(store.verify().unwrap().calls_verified, 1);
}

#[test]
fn trailing_partial_commit_is_ignored_then_truncated_before_append() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("s");
    let mut store = Store::create(&path, Options::default()).unwrap();
    store.append_batch([Ok(call("one", b"[]"))]).unwrap();
    drop(store);
    let log = path.join("commit.log");
    let complete = fs::metadata(&log).unwrap().len();
    fs::OpenOptions::new()
        .append(true)
        .open(&log)
        .unwrap()
        .write_all(&[7; 63])
        .unwrap();
    let mut read = Store::open(&path, OpenMode::Read).unwrap();
    assert_eq!(read.verify().unwrap().calls_verified, 1);
    drop(read);
    assert_eq!(fs::metadata(&log).unwrap().len(), complete + 63);
    let mut write = Store::open(&path, OpenMode::Append).unwrap();
    assert_eq!(fs::metadata(&log).unwrap().len(), complete);
    write.append_batch([Ok(call("two", b"[]"))]).unwrap();
    drop(write);
    assert_eq!(
        Store::open(&path, OpenMode::Read)
            .unwrap()
            .verify()
            .unwrap()
            .calls_verified,
        2
    );
}

#[test]
fn complete_corrupt_commit_is_never_silently_rolled_back() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("s");
    let mut store = Store::create(&path, Options::default()).unwrap();
    store.append_batch([Ok(call("one", b"[]"))]).unwrap();
    drop(store);
    let log = path.join("commit.log");
    let mut bytes = fs::read(&log).unwrap();
    bytes[128 + 16] ^= 1;
    fs::write(&log, bytes).unwrap();
    assert!(matches!(
        Store::open(&path, OpenMode::Read),
        Err(Error::CorruptStore(_))
    ));
}

#[test]
fn missing_and_corrupt_committed_payloads_fail() {
    for missing in [false, true] {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("s");
        let mut store = Store::create(&path, Options::default()).unwrap();
        store
            .append_batch([Ok(call("one", br#"["value"]"#))])
            .unwrap();
        drop(store);
        let file = fs::read_dir(path.join("segments"))
            .unwrap()
            .next()
            .unwrap()
            .unwrap()
            .path();
        if missing {
            fs::remove_file(file).unwrap();
            assert!(matches!(
                Store::open(&path, OpenMode::Read),
                Err(Error::CorruptStore(_))
            ));
        } else {
            let mut bytes = fs::read(&file).unwrap();
            bytes[144] ^= 1;
            fs::write(file, bytes).unwrap();
            let mut store = Store::open(&path, OpenMode::Read).unwrap();
            assert!(matches!(store.verify(), Err(Error::CorruptStore(_))));
        }
    }
}

#[test]
fn io_failure_poisoning_requires_reopen_and_preserves_prior_commit() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("s");
    let mut store = Store::create(&path, Options::default()).unwrap();
    store.append_batch([Ok(call("one", b"[]"))]).unwrap();
    let catalog = path.join("catalogs");
    let saved = path.join("saved-catalogs");
    fs::rename(&catalog, &saved).unwrap();
    fs::write(&catalog, b"not a directory").unwrap();
    assert!(matches!(
        store.append_batch([Ok(call("two", br#"["new"]"#))]),
        Err(Error::Io(_))
    ));
    assert!(matches!(
        store.append_batch([Ok(call("two", b"[]"))]),
        Err(Error::WriterFailed)
    ));
    fs::remove_file(&catalog).unwrap();
    fs::rename(&saved, &catalog).unwrap();
    drop(store);
    let mut store = Store::open(&path, OpenMode::Append).unwrap();
    assert_eq!(store.verify().unwrap().calls_verified, 1);
    store
        .append_batch([Ok(call("two", br#"["new"]"#))])
        .unwrap();
    assert_eq!(store.verify().unwrap().calls_verified, 2);
}
