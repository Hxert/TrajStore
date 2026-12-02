use serde_json::json;
use trajstore_core::*;

#[test]
fn runtime_budget_preserves_answers_and_persistent_default() {
    for mechanism in [Mechanism::Flat, Mechanism::Sequence] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("store");
        let mut store = Store::create(
            &path,
            Options {
                mechanism,
                ..Options::default()
            },
        )
        .unwrap();
        let input = json!({"messages":[{"role":"user","content":"needle ".repeat(1000)}]});
        let call = CanonicalCall::from_json(
            &serde_json::to_vec(&json!({
                "source":"s","trajectory_key":"a","call_key":"c1","source_sequence":1,
                "external_cid":1,"valid":true,"input":input,"output":{},"metadata":{}
            }))
            .unwrap(),
        )
        .unwrap();
        store.append_batch([Ok(call)]).unwrap();
        drop(store);
        let format = std::fs::read(path.join("FORMAT")).unwrap();
        let mut store = Store::open(&path, OpenMode::Read).unwrap();
        let expected = store.restore_bytes(CallId(1), Field::Input).unwrap();
        for budget in [0, 128 * 1024, 2 * 1024 * 1024, 0] {
            store.set_page_cache_budget_bytes(budget).unwrap();
            let before = store.inspect().unwrap();
            assert_eq!(before.cached_page_bytes + before.cached_node_bytes, 0);
            for _ in 0..2 {
                assert_eq!(
                    store.restore_bytes(CallId(1), Field::Input).unwrap(),
                    expected
                );
                let report = store.inspect().unwrap();
                assert_eq!(report.page_cache_budget_bytes, budget);
                assert!(report.cached_page_bytes + report.cached_node_bytes <= budget);
            }
        }
        drop(store);
        assert_eq!(std::fs::read(path.join("FORMAT")).unwrap(), format);
        let reopened = Store::open(&path, OpenMode::Read).unwrap();
        assert_eq!(
            reopened.inspect().unwrap().page_cache_budget_bytes,
            Options::default().page_cache_bytes
        );
        drop(reopened);
        for budget in [8 * 1024 * 1024, 128 * 1024 * 1024] {
            let mut reader =
                Store::open_with_index_cache_budget(&path, OpenMode::Read, budget).unwrap();
            assert_eq!(
                reader.inspect().unwrap().paged_index_cache_budget_bytes,
                budget
            );
            assert_eq!(
                reader.restore_bytes(CallId(1), Field::Input).unwrap(),
                expected
            );
        }
        assert_eq!(std::fs::read(path.join("FORMAT")).unwrap(), format);
    }
}
