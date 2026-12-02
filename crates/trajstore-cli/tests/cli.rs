use serde_json::Value;
use std::{
    fs,
    io::Write,
    path::Path,
    process::{Command, Output, Stdio},
};

fn command() -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_trajstore"));
    command.env("PATH", "/no-interpreters-or-external-programs");
    command
}

#[cfg(feature = "fault-injection")]
#[test]
fn lookup_upgrade_crashes_keep_old_or_new_complete_index() {
    for point in [
        "lookup_upgrade_after_build",
        "lookup_upgrade_before_publish",
        "lookup_upgrade_after_publish",
        "lookup_upgrade_after_directory_sync",
    ] {
        let temp = tempfile::tempdir().unwrap();
        let (store, input) = prepare(temp.path());
        let expected = run(&["export", "--store", &store]);
        assert!(expected.status.success());
        let log = fs::read(Path::new(&store).join("commit.log")).unwrap();
        {
            let db = redb::Database::create(Path::new(&store).join("lookup-v2.redb")).unwrap();
            let tx = db.begin_write().unwrap();
            {
                let mut t = tx
                    .open_table(redb::TableDefinition::<&[u8], &[u8]>::new("entries"))
                    .unwrap();
                t.insert(b"!".as_slice(), b"TSLOOKUP\x02NPB\x01".as_slice())
                    .unwrap();
            }
            tx.commit().unwrap();
        }
        let failed = command()
            .env("TRAJSTORE_FAILPOINT", point)
            .args(["inspect", "--store", &store])
            .output()
            .unwrap();
        assert_eq!(
            failed.status.code(),
            Some(86),
            "{point}: {}",
            String::from_utf8_lossy(&failed.stderr)
        );
        assert_eq!(success(&["verify", "--store", &store])["calls_verified"], 1);
        assert_eq!(run(&["export", "--store", &store]).stdout, expected.stdout);
        assert_eq!(fs::read(Path::new(&store).join("commit.log")).unwrap(), log);
        fs::write(&input, row("after-upgrade") + "\n").unwrap();
        assert_eq!(
            success(&["import", "--store", &store, "--input", &input])["inserted_calls"],
            1
        );
        assert_eq!(success(&["verify", "--store", &store])["calls_verified"], 2);
    }
}

#[cfg(feature = "fault-injection")]
#[test]
fn merged_lookup_commit_crashes_replay_exactly_once() {
    for point in ["lookup_blocks_before_commit", "lookup_blocks_after_commit"] {
        let temp = tempfile::tempdir().unwrap();
        let (store, input) = prepare(temp.path());
        fs::write(&input, row("committed-once") + "\n").unwrap();
        let out = command()
            .env("TRAJSTORE_FAILPOINT", point)
            .args(["import", "--store", &store, "--input", &input])
            .output()
            .unwrap();
        assert_eq!(
            out.status.code(),
            Some(86),
            "{point}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        assert_eq!(success(&["verify", "--store", &store])["calls_verified"], 2);
        assert_eq!(
            success(&["import", "--store", &store, "--input", &input])["inserted_calls"],
            0
        );
        fs::write(&input, row("after-recovery") + "\n").unwrap();
        assert_eq!(
            success(&["import", "--store", &store, "--input", &input,])["inserted_calls"],
            1
        );
        assert_eq!(success(&["verify", "--store", &store])["calls_verified"], 3);
    }
}

#[test]
fn import_repack_runs_once_after_all_commits_and_is_explicit() {
    let temp = tempfile::tempdir().unwrap();
    let (store, input) = prepare(temp.path());
    fs::write(
        &input,
        (0..5)
            .map(|i| row(&format!("extra-{i}")) + "\n")
            .collect::<String>(),
    )
    .unwrap();
    let out = run(&[
        "import",
        "--store",
        &store,
        "--input",
        &input,
        "--batch-records",
        "2",
        "--repack-index",
    ]);
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let receipts: Vec<Value> = String::from_utf8(out.stdout)
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert_eq!(receipts.len(), 4);
    assert!(receipts[..3].iter().all(|r| r.get("call_ids").is_some()));
    assert_eq!(receipts[3]["operation"], "repack_index");
    assert_eq!(receipts[2]["generation"], receipts[3]["generation"]);
    assert_eq!(success(&["verify", "--store", &store])["calls_verified"], 6);
    let repeated = success(&["repack-index", "--store", &store]);
    assert_eq!(repeated["kv_sha256"], receipts[3]["kv_sha256"]);
    assert_eq!(
        repeated["entries_verified"],
        receipts[3]["entries_verified"]
    );
}

#[cfg(feature = "fault-injection")]
#[test]
fn index_repack_crash_boundaries_preserve_the_committed_store() {
    for point in [
        "index_repack_after_copy_commit",
        "index_repack_after_verify",
        "index_repack_before_publish",
        "index_repack_after_publish",
        "index_repack_after_directory_sync",
    ] {
        let temp = tempfile::tempdir().unwrap();
        let (store, input) = prepare(temp.path());
        fs::write(
            &input,
            (0..80)
                .map(|i| row(&format!("extra-{i}")) + "\n")
                .collect::<String>(),
        )
        .unwrap();
        assert!(
            run(&[
                "import",
                "--store",
                &store,
                "--input",
                &input,
                "--batch-records",
                "20"
            ])
            .status
            .success()
        );
        let before = success(&["inspect", "--store", &store]);
        let export = run(&["export", "--store", &store]);
        assert!(export.status.success());
        let log = fs::read(Path::new(&store).join("commit.log")).unwrap();
        let out = command()
            .env("TRAJSTORE_FAILPOINT", point)
            .args(["repack-index", "--store", &store])
            .output()
            .unwrap();
        assert_eq!(
            out.status.code(),
            Some(86),
            "{point}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        assert!(out.stdout.is_empty());
        assert_eq!(
            success(&["verify", "--store", &store])["calls_verified"],
            81,
            "{point}"
        );
        let after = success(&["inspect", "--store", &store]);
        assert_eq!(before["generation"], after["generation"]);
        assert_eq!(fs::read(Path::new(&store).join("commit.log")).unwrap(), log);
        let again = run(&["export", "--store", &store]);
        assert!(again.status.success());
        assert_eq!(again.stdout, export.stdout, "{point}");
        success(&["repack-index", "--store", &store]);
        fs::write(&input, row("after-repack") + "\n").unwrap();
        assert_eq!(
            success(&["import", "--store", &store, "--input", &input])["inserted_calls"],
            1
        );
        assert_eq!(
            success(&["verify", "--store", &store])["calls_verified"],
            82
        );
    }
}

#[test]
fn benchmark_protocol_streams_large_rows_and_recovers_after_invalid_request() {
    use std::io::{BufRead, BufReader, Cursor, Read};
    let temp = tempfile::tempdir().unwrap();
    let store = temp.path().join("bench").to_str().unwrap().to_owned();
    let input = temp.path().join("input").to_str().unwrap().to_owned();
    fs::write(&input, format!("{{\"source\":\"test\",\"trajectory_key\":\"a\",\"call_key\":\"one\",\"source_sequence\":0,\"valid\":true,\"external_cid\":1,\"input\":[\"{}\"],\"output\":null,\"metadata\":{{}}}}\n", "中😀".repeat(30000))).unwrap();
    success(&["create", "--store", &store]);
    let result = run(&[
        "import",
        "--store",
        &store,
        "--input",
        &input,
        "--batch-records",
        "1",
    ]);
    assert!(result.status.success());
    let mut child = command()
        .args(["benchmark-worker", "--store", &store])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let request = b"{\"template\":\"T06\",\"mode\":\"full\",\"source\":\"test\",\"cid\":1}\n";
    {
        let mut stdin = child.stdin.take().unwrap();
        stdin.write_all(request).unwrap();
        stdin.write_all(b"{\"invalid\":true}\n").unwrap();
        stdin.write_all(request).unwrap();
    }
    let output = child.wait_with_output().unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let mut reader = BufReader::new(Cursor::new(output.stdout));
    let mut ready = String::new();
    reader.read_line(&mut ready).unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(&ready).unwrap()["ready"],
        true
    );
    for ok in [true, false, true] {
        let mut bytes = Vec::new();
        loop {
            let mut size = [0; 4];
            reader.read_exact(&mut size).unwrap();
            let n = u32::from_le_bytes(size) as usize;
            if n == 0 {
                break;
            }
            assert!(n <= 65536);
            let mut chunk = vec![0; n];
            reader.read_exact(&mut chunk).unwrap();
            bytes.extend(chunk);
        }
        let mut size = [0; 4];
        reader.read_exact(&mut size).unwrap();
        let mut status = vec![0; u32::from_le_bytes(size) as usize];
        reader.read_exact(&mut status).unwrap();
        let status: Value = serde_json::from_slice(&status).unwrap();
        assert_eq!(status["ok"], ok);
        if ok {
            assert_eq!(
                bytes,
                format!("[\"{}\"]\n", "中😀".repeat(30000)).as_bytes()
            );
            assert_eq!(status["stats"]["bytes"], bytes.len());
            assert_eq!(status["stats"]["rows"], 1);
        } else {
            assert!(bytes.is_empty());
        }
    }
    let mut rest = Vec::new();
    reader.read_to_end(&mut rest).unwrap();
    assert!(rest.is_empty());
}
fn run(args: &[&str]) -> Output {
    command().args(args).output().unwrap()
}
fn success(args: &[&str]) -> Value {
    let out = run(args);
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    serde_json::from_slice(&out.stdout).unwrap()
}
fn row(key: &str) -> String {
    format!(
        r#"{{"source":"native","trajectory_key":"t","call_key":"{key}","source_sequence":0,"timestamp":null,"valid":true,"external_cid":null,"input":{{"messages":[{{"role":"user","content":"中😀"}}],"decimal":0.10000000000000000001}},"output":1E+999,"metadata":{{"integer":123456789012345678901234567890}}}}"#
    )
}
fn prepare(dir: &Path) -> (String, String) {
    let store = dir.join("store with spaces").to_str().unwrap().to_owned();
    let input = dir.join("input.jsonl").to_str().unwrap().to_owned();
    fs::write(&input, row("one") + "\n").unwrap();
    success(&["create", "--store", &store]);
    success(&["import", "--store", &store, "--input", &input]);
    (store, input)
}

#[test]
fn standalone_roundtrip_without_source_or_interpreter_path() {
    let temp = tempfile::tempdir().unwrap();
    let (store, input) = prepare(temp.path());
    fs::remove_file(input).unwrap();
    let restored = run(&[
        "restore",
        "--store",
        &store,
        "--call-id",
        "1",
        "--field",
        "output",
    ]);
    assert!(restored.status.success());
    assert_eq!(restored.stdout, b"1E+999");
    let report = success(&["verify", "--store", &store]);
    assert_eq!(report["calls_verified"], 1);
    for plan in ["scope_first", "content_first"] {
        let result = success(&[
            "search",
            "--store",
            &store,
            "--literal",
            "😀",
            "--plan",
            plan,
        ]);
        assert_eq!(
            result["hits"],
            serde_json::json!([{
                "call_id":1, "external_cid":null, "json_pointer":"/messages/0/content", "codepoint_offset":1
            }])
        );
        assert_eq!(result["stats"]["fallback_count"], 0);
    }
    let exported = run(&["export", "--store", &store]);
    assert!(exported.status.success());
    let data = String::from_utf8(exported.stdout).unwrap();
    assert!(data.contains("\"decimal\":0.10000000000000000001"));
    assert!(data.contains("\"output\":1E+999"));
    assert!(data.contains("123456789012345678901234567890"));
    let second = temp.path().join("second").to_str().unwrap().to_owned();
    let input = temp
        .path()
        .join("export.jsonl")
        .to_str()
        .unwrap()
        .to_owned();
    fs::write(&input, data).unwrap();
    success(&["create", "--store", &second]);
    success(&["import", "--store", &second, "--input", &input]);
    assert_eq!(
        success(&["verify", "--store", &second])["calls_verified"],
        1
    );
}

#[test]
fn malformed_final_input_does_not_publish_a_partial_import() {
    let temp = tempfile::tempdir().unwrap();
    let (store, input) = prepare(temp.path());
    fs::write(&input, row("two") + "\n{invalid\n").unwrap();
    let output = run(&["import", "--store", &store, "--input", &input]);
    assert!(!output.status.success());
    assert!(output.stdout.is_empty());
    assert_eq!(success(&["inspect", "--store", &store])["calls"], 1);
    let unknown = temp.path().join("unsupported.json");
    fs::write(&unknown, r#"{"op":"unimplemented_search"}"#).unwrap();
    let output = run(&[
        "query",
        "--store",
        &store,
        "--request",
        unknown.to_str().unwrap(),
    ]);
    assert!(!output.status.success());
    let error: Value = serde_json::from_slice(&output.stderr).unwrap();
    assert_eq!(error["error"]["code"], "UnsupportedQuery");
}

#[test]
fn persistent_requests_recover_after_a_request_error() {
    let temp = tempfile::tempdir().unwrap();
    let (store, _) = prepare(temp.path());
    let mut child = command()
        .args(["worker", "--store", &store])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut stdin = child.stdin.take().unwrap();
    stdin.write_all(b"{\"op\":\"metadata\",\"call_id\":1}\n{\"op\":\"unknown\"}\n{\"op\":\"tail\",\"call_id\":1,\"count\":0}\n").unwrap();
    drop(stdin);
    let out = child.wait_with_output().unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let lines: Vec<Value> = out
        .stdout
        .split(|b| *b == b'\n')
        .filter(|s| !s.is_empty())
        .map(|line| serde_json::from_slice(line).unwrap())
        .collect();
    assert_eq!(lines.len(), 3);
    assert_eq!(lines[0]["result"]["external_cid"], Value::Null);
    assert_eq!(lines[1]["error"]["code"], "UnsupportedQuery");
    assert_eq!(lines[2]["result"], serde_json::json!([]));
}

#[cfg(feature = "fault-injection")]
#[test]
fn crash_boundaries_and_unacknowledged_retry() {
    for (point, expected) in [
        ("after_data_sync", 1),
        ("after_manifest_sync", 1),
        ("partial_commit", 1),
        ("after_commit_sync", 2),
    ] {
        let temp = tempfile::tempdir().unwrap();
        let (store, input) = prepare(temp.path());
        fs::write(&input, row("two") + "\n").unwrap();
        let out = command()
            .env("TRAJSTORE_FAILPOINT", point)
            .args(["import", "--store", &store, "--input", &input])
            .output()
            .unwrap();
        assert_eq!(out.status.code(), Some(86), "{point}");
        assert!(out.stdout.is_empty(), "crashed import must not acknowledge");
        let report = success(&["verify", "--store", &store]);
        assert_eq!(report["calls_verified"], expected, "{point}");
        let found = success(&[
            "search",
            "--store",
            &store,
            "--literal",
            "中",
            "--plan",
            "content_first",
        ]);
        assert_eq!(
            found["hits"].as_array().unwrap().len(),
            expected as usize,
            "{point}"
        );
        let receipt = success(&["import", "--store", &store, "--input", &input]);
        assert_eq!(
            receipt["inserted_calls"],
            if expected == 2 { 0 } else { 1 },
            "{point}"
        );
        assert_eq!(success(&["verify", "--store", &store])["calls_verified"], 2);
    }
}

#[test]
fn search_worker_handles_bad_queries_and_returns_complete_positions() {
    let temp = tempfile::tempdir().unwrap();
    let (store, input) = prepare(temp.path());
    fs::remove_file(input).unwrap();
    let mut child = command()
        .args(["worker", "--store", &store])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut stdin = child.stdin.take().unwrap();
    for request in [
        serde_json::json!({"op":"search","literal":""}),
        serde_json::json!({"op":"search","literal":"😀","plan":"content_first","limits":{"placements":0}}),
        serde_json::json!({"op":"search","literal":"😀","scope":{"source":"absent"}}),
    ] {
        writeln!(stdin, "{request}").unwrap();
    }
    drop(stdin);
    let output = child.wait_with_output().unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let rows: Vec<Value> = output
        .stdout
        .split(|b| *b == b'\n')
        .filter(|x| !x.is_empty())
        .map(|line| serde_json::from_slice(line).unwrap())
        .collect();
    assert_eq!(rows[0]["error"]["code"], "InvalidQuery");
    assert_eq!(rows[1]["result"]["hits"][0]["codepoint_offset"], 1);
    assert_eq!(rows[1]["result"]["stats"]["fallback_count"], 1);
    assert_eq!(rows[2]["result"]["hits"], serde_json::json!([]));
}
