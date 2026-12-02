use std::{collections::BTreeMap, fs, os::unix::fs::PermissionsExt, path::Path};
use trajstore_core::{
    CallId, CanonicalCall, Field, Mechanism, OpenMode, Options, Scope, SearchOptions, SearchPlan,
    Store,
};

fn call(id: usize) -> CanonicalCall {
    CanonicalCall::from_json(serde_json::to_string(&serde_json::json!({
        "source":"repack-test", "trajectory_key":"session", "call_key":format!("call-{id}"),
        "source_sequence":id, "valid":true,"external_cid":id+1,
        "input":{"messages":[{"content":format!("中文😀 literal {id}")},{"content":"same literal"},{"content":"same literal"}]},
        "output":[1,null,false],"metadata":{"id":id}
    })).unwrap().as_bytes()).unwrap()
}

fn canonical_files(root: &Path) -> BTreeMap<String, Vec<u8>> {
    fn walk(root: &Path, p: &Path, out: &mut BTreeMap<String, Vec<u8>>) {
        for item in fs::read_dir(p).unwrap() {
            let path = item.unwrap().path();
            if path.is_dir() {
                walk(root, &path, out);
            } else if path.file_name().unwrap() != "lookup-v2.redb" {
                out.insert(
                    path.strip_prefix(root).unwrap().to_str().unwrap().into(),
                    fs::read(path).unwrap(),
                );
            }
        }
    }
    let mut out = BTreeMap::new();
    walk(root, root, &mut out);
    out
}

#[test]
fn repack_preserves_canonical_files_occurrences_and_future_appends() {
    for mechanism in [Mechanism::Sequence, Mechanism::Flat] {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("store");
        let mut store = Store::create(
            &root,
            Options {
                mechanism,
                ..Options::default()
            },
        )
        .unwrap();
        for batch in 0..3 {
            store
                .append_batch((batch * 24..(batch + 1) * 24).map(|i| Ok(call(i))))
                .unwrap();
        }
        let before = canonical_files(&root);
        let generation = store.generation();
        let expected: Vec<_> = (1..=72)
            .map(|i| store.restore_bytes(CallId(i), Field::Input).unwrap())
            .collect();
        let searches: Vec<_> = [
            SearchPlan::ScopeFirst,
            SearchPlan::ContentFirst,
            SearchPlan::ContentPlacements,
            SearchPlan::Auto,
        ]
        .iter()
        .map(|plan| {
            serde_json::to_value(
                store
                    .search(
                        "literal",
                        &Scope::default(),
                        &SearchOptions {
                            plan: *plan,
                            ..SearchOptions::default()
                        },
                    )
                    .unwrap()
                    .hits,
            )
            .unwrap()
        })
        .collect();
        fs::set_permissions(
            root.join("lookup-v2.redb"),
            fs::Permissions::from_mode(0o600),
        )
        .unwrap();
        let receipt = store.repack_index().unwrap();
        assert!(receipt.entries_verified > 72);
        assert_eq!(receipt.kv_sha256.len(), 64);
        assert!(receipt.after_bytes <= receipt.before_bytes);
        assert_eq!(receipt.generation, generation);
        assert_eq!(
            fs::metadata(root.join("lookup-v2.redb"))
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o600
        );
        assert_eq!(canonical_files(&root), before);
        let mut store = Store::open(&root, OpenMode::Append).unwrap();
        assert_eq!(store.generation(), generation);
        for i in 1..=72 {
            assert_eq!(
                store.restore_bytes(CallId(i), Field::Input).unwrap(),
                expected[i as usize - 1]
            );
        }
        for (j, plan) in [
            SearchPlan::ScopeFirst,
            SearchPlan::ContentFirst,
            SearchPlan::ContentPlacements,
            SearchPlan::Auto,
        ]
        .into_iter()
        .enumerate()
        {
            assert_eq!(
                serde_json::to_value(
                    store
                        .search(
                            "literal",
                            &Scope::default(),
                            &SearchOptions {
                                plan,
                                ..SearchOptions::default()
                            }
                        )
                        .unwrap()
                        .hits
                )
                .unwrap(),
                searches[j]
            );
        }
        assert_eq!(store.verify().unwrap().calls_verified, 72);
        assert_eq!(store.append_batch([Ok(call(3))]).unwrap().inserted_calls, 0);
        assert_eq!(
            store.append_batch([Ok(call(72))]).unwrap().call_ids,
            [CallId(73)]
        );
        assert_eq!(store.verify().unwrap().calls_verified, 73);
        let once = store.repack_index().unwrap();
        let twice = Store::open(&root, OpenMode::Append)
            .unwrap()
            .repack_index()
            .unwrap();
        assert_eq!(once.kv_sha256, twice.kv_sha256);
        assert_eq!(once.entries_verified, twice.entries_verified);
        assert!(twice.after_bytes <= twice.before_bytes);
        assert_eq!(
            Store::open(&root, OpenMode::Read)
                .unwrap()
                .verify()
                .unwrap()
                .calls_verified,
            73
        );
    }
}

#[test]
fn repack_requires_write_access_and_supports_empty_stores() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("store");
    drop(Store::create(&root, Options::default()).unwrap());
    assert!(
        Store::open(&root, OpenMode::Read)
            .unwrap()
            .repack_index()
            .is_err()
    );
    let receipt = Store::open(&root, OpenMode::Append)
        .unwrap()
        .repack_index()
        .unwrap();
    assert_eq!(receipt.generation, 1);
    assert!(receipt.after_bytes <= receipt.before_bytes);
    assert_eq!(
        Store::open(&root, OpenMode::Read)
            .unwrap()
            .verify()
            .unwrap()
            .calls_verified,
        0
    );
}
