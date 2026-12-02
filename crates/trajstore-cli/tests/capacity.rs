use serde_json::{Value, json};
use std::{
    fs,
    io::{BufRead, BufReader, Read, Write},
    path::Path,
    process::{Command, Stdio},
};

fn command() -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_trajstore"));
    cmd.env("PATH", "/no-interpreters-or-external-programs");
    cmd
}
fn success(args: &[&str]) {
    let out = command().args(args).output().unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
}
fn create(root: &Path) -> String {
    let store = root.join("store").to_str().unwrap().to_owned();
    success(&["create", "--store", &store]);
    store
}

#[test]
fn import_and_worker_response_exceed_256_mib_without_truncation() {
    let temp = tempfile::tempdir().unwrap();
    let store = create(temp.path());
    let input = temp.path().join("input.jsonl");
    let payload_bytes = 257 * 1024 * 1024;
    {
        let mut out = fs::File::create(&input).unwrap();
        out.write_all(br#"{"source":"test","trajectory_key":"s","call_key":"large","source_sequence":0,"valid":true,"external_cid":1,"input":[""#).unwrap();
        let block = vec![b'x'; 1024 * 1024];
        for _ in 0..257 {
            out.write_all(&block).unwrap();
        }
        out.write_all(b"\"],\"output\":null,\"metadata\":{}}\n")
            .unwrap();
    }
    success(&[
        "import",
        "--store",
        &store,
        "--input",
        input.to_str().unwrap(),
    ]);
    let mut child = command()
        .args(["worker", "--store", &store])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    child
        .stdin
        .take()
        .unwrap()
        .write_all(b"{\"op\":\"restore\",\"call_id\":1}\n")
        .unwrap();
    let mut reader = BufReader::new(child.stdout.take().unwrap());
    let mut prefix = Vec::new();
    reader.read_until(b'[', &mut prefix).unwrap();
    let prefix = String::from_utf8(prefix).unwrap();
    assert!(prefix.starts_with("{\"ok\":true,"));
    assert!(prefix.ends_with("\"result\":["));
    let mut quote = [0; 1];
    reader.read_exact(&mut quote).unwrap();
    assert_eq!(quote, [b'"']);
    let mut remaining = payload_bytes;
    let mut block = vec![0; 65536];
    while remaining > 0 {
        let n = remaining.min(block.len());
        reader.read_exact(&mut block[..n]).unwrap();
        assert!(block[..n].iter().all(|b| *b == b'x'));
        remaining -= n;
    }
    let mut suffix = String::new();
    reader.read_to_string(&mut suffix).unwrap();
    assert_eq!(
        suffix,
        format!("\"],\"result_bytes\":{}}}\n", payload_bytes + 4)
    );
    assert!(child.wait().unwrap().success());
    success(&["verify", "--store", &store]);
}

#[test]
fn large_requests_work_in_query_worker_and_framed_worker() {
    let temp = tempfile::tempdir().unwrap();
    let store = create(temp.path());
    let literal = "x".repeat(70_000);
    let input = temp.path().join("input.jsonl");
    fs::write(&input, serde_json::to_vec(&json!({"source":"test","trajectory_key":"s","call_key":"one","source_sequence":0,"valid":true,"external_cid":1,"input":[literal],"output":null,"metadata":{}})).unwrap()).unwrap();
    success(&[
        "import",
        "--store",
        &store,
        "--input",
        input.to_str().unwrap(),
    ]);
    let query = serde_json::to_vec(&json!({"op":"search","literal":literal})).unwrap();
    let query_file = temp.path().join("query.json");
    fs::write(&query_file, &query).unwrap();
    let out = command()
        .args([
            "query",
            "--store",
            &store,
            "--request",
            query_file.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(out.status.success());
    assert_eq!(
        serde_json::from_slice::<Value>(&out.stdout).unwrap()["hits"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    let mut child = command()
        .args(["worker", "--store", &store])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    {
        let mut stdin = child.stdin.take().unwrap();
        stdin.write_all(&query).unwrap();
        stdin.write_all(b"\n").unwrap();
    }
    let out = child.wait_with_output().unwrap();
    assert!(out.status.success());
    assert_eq!(
        serde_json::from_slice::<Value>(&out.stdout).unwrap()["result"]["hits"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    let mut child = command()
        .args(["benchmark-worker", "--store", &store])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    {
        let mut stdin = child.stdin.take().unwrap();
        serde_json::to_writer(&mut stdin, &json!({"template":"T03","mode":"input_string_leaves","source":"test","needle":literal})).unwrap();
        stdin.write_all(b"\n").unwrap();
    }
    let out = child.wait_with_output().unwrap();
    assert!(out.status.success());
    let mut reader = BufReader::new(out.stdout.as_slice());
    let mut ready = String::new();
    reader.read_line(&mut ready).unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(&ready).unwrap()["ready"],
        true
    );
    let mut payload = Vec::new();
    loop {
        let mut n = [0; 4];
        reader.read_exact(&mut n).unwrap();
        let n = u32::from_le_bytes(n) as usize;
        if n == 0 {
            break;
        }
        let mut part = vec![0; n];
        reader.read_exact(&mut part).unwrap();
        payload.extend(part);
    }
    assert_eq!(
        serde_json::from_slice::<Value>(&payload).unwrap(),
        json!({"cid":1,"path":"/0","offset":0})
    );
    let mut n = [0; 4];
    reader.read_exact(&mut n).unwrap();
    let mut status = vec![0; u32::from_le_bytes(n) as usize];
    reader.read_exact(&mut status).unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&status).unwrap()["ok"],
        true
    );
}
