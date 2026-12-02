use clap::{Parser, Subcommand, ValueEnum};
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use std::{
    fs::File,
    io::{self, BufRead, BufReader, BufWriter, Read, Write},
    path::PathBuf,
};
use trajstore_core::{
    CallId, CanonicalCall, Error, Field, Mechanism, OpenMode, Options, Result, Scope, SearchLimits,
    SearchOptions, SearchOrder, SearchPlan, Store, WorkloadQuery,
};

#[derive(Parser)]
#[command(
    name = "trajstore",
    version,
    about = "Independent storage for exact agent trajectory snapshots"
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}
#[derive(Copy, Clone, ValueEnum)]
enum Layout {
    #[value(name = "ts_flat")]
    Flat,
    #[value(name = "ts_dag")]
    Dag,
}
#[derive(Copy, Clone, ValueEnum)]
enum ReadField {
    Input,
    Output,
    Metadata,
}
#[derive(Copy, Clone, ValueEnum)]
enum Plan {
    #[value(name = "scope_first")]
    ScopeFirst,
    #[value(name = "content_first")]
    ContentFirst,
    #[value(name = "content_placements")]
    ContentPlacements,
    #[value(name = "auto")]
    Auto,
}
impl From<Plan> for SearchPlan {
    fn from(p: Plan) -> Self {
        match p {
            Plan::ScopeFirst => Self::ScopeFirst,
            Plan::ContentFirst => Self::ContentFirst,
            Plan::ContentPlacements => Self::ContentPlacements,
            Plan::Auto => Self::Auto,
        }
    }
}
#[derive(Copy, Clone, ValueEnum)]
enum Order {
    #[value(name = "call_id")]
    CallId,
    #[value(name = "external_cid")]
    ExternalCid,
}
impl From<Order> for SearchOrder {
    fn from(o: Order) -> Self {
        match o {
            Order::CallId => Self::CallId,
            Order::ExternalCid => Self::ExternalCid,
        }
    }
}
impl From<ReadField> for Field {
    fn from(value: ReadField) -> Self {
        match value {
            ReadField::Input => Self::Input,
            ReadField::Output => Self::Output,
            ReadField::Metadata => Self::Metadata,
        }
    }
}
#[derive(Subcommand)]
enum Command {
    /// Create a new store; never replace an existing directory.
    Create {
        #[arg(long)]
        store: PathBuf,
        #[arg(long, value_enum, default_value = "ts_dag")]
        mechanism: Layout,
        #[arg(long, default_value_t = 65536)]
        page_bytes: usize,
        #[arg(long, default_value_t = 512)]
        page_cache_mib: usize,
        /// Create a legacy store without the optional Unicode trigram candidate index.
        #[arg(long)]
        no_text_index: bool,
    },
    /// Import one atomic batch from canonical JSONL (use '-' for stdin).
    Import {
        #[arg(long)]
        store: PathBuf,
        #[arg(long)]
        input: PathBuf,
        /// Opt in to multiple atomic commits; prior commits survive a later error.
        #[arg(long)]
        batch_records: Option<usize>,
        /// Repack the derived index once after all input batches have committed.
        /// Adds a final repack_index receipt; a maintenance error does not undo commits.
        #[arg(long)]
        repack_index: bool,
    },
    /// Atomically build the position index for a legacy store; otherwise a no-op.
    Index {
        #[arg(long)]
        store: PathBuf,
    },
    /// Offline, lossless rewrite of the derived index; holds the exclusive Store lock.
    RepackIndex {
        #[arg(long)]
        store: PathBuf,
    },
    /// Find all literal occurrences in visible input string values.
    Search {
        #[arg(long)]
        store: PathBuf,
        #[arg(long)]
        literal: String,
        #[arg(long)]
        source: Option<String>,
        #[arg(long)]
        trajectory_key: Option<String>,
        #[arg(long)]
        min_sequence: Option<u64>,
        #[arg(long)]
        max_sequence: Option<u64>,
        #[arg(long)]
        valid_only: bool,
        #[arg(long, value_enum, default_value = "scope_first")]
        plan: Plan,
        #[arg(long, value_enum, default_value = "call_id")]
        order: Order,
    },
    /// Restore one complete canonical value; no trailing newline is added.
    Restore {
        #[arg(long)]
        store: PathBuf,
        #[arg(long)]
        call_id: u64,
        #[arg(long, value_enum, default_value = "input")]
        field: ReadField,
    },
    /// Export all canonical call envelopes as JSONL.
    Export {
        #[arg(long)]
        store: PathBuf,
    },
    /// Show storage accounting, including retained and uncommitted files.
    Inspect {
        #[arg(long)]
        store: PathBuf,
    },
    /// Build analytical indexes for T12-T19 queries from existing data
    BackfillIndexes {
        #[arg(long)]
        store: PathBuf,
    },
    /// Verify file checksums, graph invariants and every restored value.
    Verify {
        #[arg(long)]
        store: PathBuf,
    },
    /// Execute one structured request from a JSON file (or '-').
    Query {
        #[arg(long)]
        store: PathBuf,
        #[arg(long)]
        request: PathBuf,
    },
    /// Keep the store open and process newline-delimited requests sequentially.
    Worker {
        #[arg(long)]
        store: PathBuf,
    },
    /// Native frozen-workload protocol: JSONL requests, framed canonical JSONL output.
    BenchmarkWorker {
        #[arg(long)]
        store: PathBuf,
        #[arg(long, value_enum, default_value = "scope_first")]
        plan: Plan,
        /// Keep decoded pages/nodes across queries in a long-running session.
        #[arg(long)]
        retain_cache: bool,
        /// Prepare disposable analytical indexes once; report this cost separately.
        #[arg(long)]
        prepare_analytics: bool,
        /// Runtime decoded page/node cache budget; does not modify persistent files.
        #[arg(long)]
        page_cache_mib: Option<usize>,
        /// Runtime lookup-page cache budget, independent of decoded payload pages.
        #[arg(long, default_value_t = 64)]
        lookup_cache_mib: usize,
    },
}

#[derive(Deserialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
enum Request {
    Search {
        literal: String,
        #[serde(default)]
        scope: Scope,
        #[serde(default)]
        plan: SearchPlan,
        #[serde(default)]
        order: SearchOrder,
        #[serde(default)]
        limits: SearchLimits,
    },
    Restore {
        call_id: u64,
        #[serde(default = "input_field")]
        field: Field,
    },
    Metadata {
        call_id: u64,
    },
    Messages {
        call_id: u64,
        start: u64,
        count: u64,
    },
    Tail {
        call_id: u64,
        count: u64,
    },
    LookupSourceKey {
        source: String,
        call_key: String,
    },
    LookupExternalCid {
        external_cid: u64,
    },
    Inspect,
    Verify,
}
fn input_field() -> Field {
    Field::Input
}
fn request(bytes: &[u8]) -> Result<Request> {
    #[derive(Deserialize)]
    struct Op {
        op: String,
    }
    let op: Op = serde_json::from_slice(bytes).map_err(|e| Error::InvalidQuery(e.to_string()))?;
    if ![
        "search",
        "restore",
        "metadata",
        "messages",
        "tail",
        "lookup_source_key",
        "lookup_external_cid",
        "inspect",
        "verify",
    ]
    .contains(&op.op.as_str())
    {
        return Err(Error::UnsupportedQuery(op.op));
    }
    serde_json::from_slice(bytes).map_err(|e| Error::InvalidQuery(e.to_string()))
}
fn write_json(out: &mut impl Write, value: &impl Serialize) -> Result<()> {
    serde_json::to_writer(&mut *out, value).map_err(|e| Error::Io(io::Error::other(e)))?;
    Ok(())
}
fn write_line(out: &mut impl Write, value: &impl Serialize) -> Result<()> {
    write_json(out, value)?;
    out.write_all(b"\n")?;
    Ok(())
}
fn input_reader(path: &PathBuf) -> Result<Box<dyn BufRead>> {
    if path.as_os_str() == "-" {
        Ok(Box::new(BufReader::new(io::stdin())))
    } else {
        Ok(Box::new(BufReader::new(File::open(path)?)))
    }
}
struct Rows {
    reader: Box<dyn BufRead>,
    done: bool,
}
impl Iterator for Rows {
    type Item = Result<CanonicalCall>;
    fn next(&mut self) -> Option<Self::Item> {
        if self.done {
            return None;
        }
        loop {
            let mut bytes = Vec::new();
            let result = self.reader.read_until(b'\n', &mut bytes);
            match result {
                Ok(0) => {
                    self.done = true;
                    return None;
                }
                Ok(_) => {
                    if bytes.iter().all(u8::is_ascii_whitespace) {
                        continue;
                    }
                    let result = CanonicalCall::from_json(&bytes);
                    if result.is_err() {
                        self.done = true;
                    }
                    return Some(result);
                }
                Err(e) => {
                    self.done = true;
                    return Some(Err(e.into()));
                }
            }
        }
    }
}

fn execute(store: &mut Store, request: Request, out: &mut impl Write) -> Result<()> {
    match request {
        Request::Search {
            literal,
            scope,
            plan,
            order,
            limits,
        } => {
            let result = store.search(
                &literal,
                &scope,
                &SearchOptions {
                    plan,
                    order,
                    limits,
                },
            )?;
            write_json(out, &result)?;
        }
        Request::Restore { call_id, field } => {
            store.restore(CallId(call_id), field, out)?;
        }
        Request::Metadata { call_id } => write_json(out, &store.metadata(CallId(call_id))?)?,
        Request::Messages {
            call_id,
            start,
            count,
        } => {
            store.messages(CallId(call_id), start, count, out)?;
        }
        Request::Tail { call_id, count } => {
            store.tail(CallId(call_id), count, out)?;
        }
        Request::LookupSourceKey { source, call_key } => {
            write_json(out, &store.lookup_source_key(&source, &call_key)?)?
        }
        Request::LookupExternalCid { external_cid } => {
            write_json(out, &store.lookup_external_cid(external_cid)?)?
        }
        Request::Inspect => write_json(out, &store.inspect()?)?,
        Request::Verify => write_json(out, &store.verify()?)?,
    }
    Ok(())
}

#[derive(Serialize)]
struct ExportEnvelope<'a> {
    source: &'a str,
    trajectory_key: &'a str,
    call_key: &'a str,
    source_sequence: u64,
    timestamp: Option<&'a str>,
    valid: bool,
    external_cid: Option<u64>,
    input: &'a RawValue,
    output: &'a RawValue,
    metadata: &'a RawValue,
}
fn export(store: &mut Store, out: &mut impl Write) -> Result<()> {
    for id in store.call_ids().collect::<Vec<_>>() {
        let meta = store.metadata(id)?;
        let mut values = Vec::new();
        for field in [Field::Input, Field::Output, Field::Metadata] {
            let value = String::from_utf8(store.restore_bytes(id, field)?)
                .map_err(|_| Error::CorruptStore("restored JSON is not UTF-8".into()))?;
            values.push(
                RawValue::from_string(value)
                    .map_err(|_| Error::CorruptStore("restored value is not valid JSON".into()))?,
            );
        }
        write_line(
            out,
            &ExportEnvelope {
                source: &meta.source,
                trajectory_key: &meta.trajectory_key,
                call_key: &meta.call_key,
                source_sequence: meta.source_sequence,
                timestamp: meta.timestamp.as_deref(),
                valid: meta.valid,
                external_cid: meta.external_cid,
                input: &values[0],
                output: &values[1],
                metadata: &values[2],
            },
        )?;
    }
    Ok(())
}
fn error_value(e: &Error) -> serde_json::Value {
    serde_json::json!({"ok":false,"error":{"code":e.code(),"message":e.to_string()}})
}
fn worker(store: &mut Store, out: &mut impl Write) -> Result<()> {
    let mut input = io::stdin().lock();
    loop {
        let mut line = Vec::new();
        if input.read_until(b'\n', &mut line)? == 0 {
            break;
        }
        let mut bytes = Vec::new();
        let result = request(&line).and_then(|r| execute(store, r, &mut bytes));
        match result {
            Ok(()) => {
                write!(
                    out,
                    "{{\"ok\":true,\"generation\":{},\"result\":",
                    store.generation()
                )?;
                out.write_all(&bytes)?;
                writeln!(out, ",\"result_bytes\":{}}}", bytes.len())?;
            }
            Err(e) => write_line(out, &error_value(&e))?,
        }
        out.flush()?;
    }
    Ok(())
}
fn run(cli: Cli, out: &mut impl Write) -> Result<()> {
    match cli.command {
        Command::Create {
            store,
            mechanism,
            page_bytes,
            page_cache_mib,
            no_text_index,
        } => {
            let cache = page_cache_mib
                .checked_mul(1024 * 1024)
                .ok_or_else(|| Error::InvalidInput("cache size overflow".into()))?;
            let options = Options {
                mechanism: match mechanism {
                    Layout::Flat => Mechanism::Flat,
                    Layout::Dag => Mechanism::Sequence,
                },
                page_bytes,
                page_cache_bytes: cache,
                text_index: !no_text_index,
                ..Options::default()
            };
            write_line(out, &Store::create(store, options)?.inspect()?)?;
        }
        Command::Import {
            store,
            input,
            batch_records,
            repack_index,
        } => {
            if batch_records == Some(0) {
                return Err(Error::InvalidInput("batch-records must be positive".into()));
            }
            let mut store = Store::open(store, OpenMode::Append)?;
            let mut rows = Rows {
                reader: input_reader(&input)?,
                done: false,
            };
            if let Some(count) = batch_records {
                loop {
                    let batch = rows.by_ref().take(count).collect::<Vec<_>>();
                    if batch.is_empty() {
                        break;
                    }
                    write_line(out, &store.append_batch(batch)?)?;
                    out.flush()?;
                }
            } else {
                write_line(out, &store.append_batch(rows)?)?;
            }
            if repack_index {
                out.flush()?;
                write_line(out, &store.repack_index()?)?;
            }
        }
        Command::Index { store } => {
            write_line(out, &Store::open(store, OpenMode::Append)?.build_index()?)?;
        }
        Command::RepackIndex { store } => {
            write_line(out, &Store::open(store, OpenMode::Append)?.repack_index()?)?;
        }
        Command::Search {
            store,
            literal,
            source,
            trajectory_key,
            min_sequence,
            max_sequence,
            valid_only,
            plan,
            order,
        } => {
            let scope = Scope {
                source,
                trajectory_key,
                min_sequence,
                max_sequence,
                valid_only,
            };
            let options = SearchOptions {
                plan: plan.into(),
                order: order.into(),
                ..SearchOptions::default()
            };
            let result = Store::open(store, OpenMode::Read)?.search(&literal, &scope, &options)?;
            write_line(out, &result)?;
        }
        Command::Restore {
            store,
            call_id,
            field,
        } => {
            Store::open(store, OpenMode::Read)?.restore(CallId(call_id), field.into(), out)?;
        }
        Command::Export { store } => export(&mut Store::open(store, OpenMode::Read)?, out)?,
        Command::Inspect { store } => {
            write_line(out, &Store::open(store, OpenMode::Read)?.inspect()?)?
        }
        Command::BackfillIndexes { store } => {
            let mut s = Store::open(store, OpenMode::Append)?;
            s.backfill_analytical_indexes()?;
            write_line(
                out,
                &serde_json::json!({"persistent":false,"inspect":s.inspect()?,
                "note":"Diagnostic only: this process-local cache is discarded on exit. Queries initialize it automatically."}),
            )?;
        }
        Command::Verify { store } => {
            write_line(out, &Store::open(store, OpenMode::Read)?.verify()?)?
        }
        Command::Query {
            store,
            request: path,
        } => {
            let mut bytes = Vec::new();
            input_reader(&path)?.read_to_end(&mut bytes)?;
            execute(
                &mut Store::open(store, OpenMode::Read)?,
                request(&bytes)?,
                out,
            )?;
        }
        Command::Worker { store } => worker(&mut Store::open(store, OpenMode::Read)?, out)?,
        Command::BenchmarkWorker {
            store,
            plan,
            retain_cache,
            prepare_analytics,
            page_cache_mib,
            lookup_cache_mib,
        } => {
            let options = SearchOptions {
                plan: plan.into(),
                order: SearchOrder::ExternalCid,
                ..SearchOptions::default()
            };
            let opening = std::time::Instant::now();
            let index_bytes = lookup_cache_mib
                .checked_mul(1024 * 1024)
                .ok_or_else(|| Error::InvalidInput("lookup cache budget overflow".into()))?;
            let mut store =
                Store::open_with_index_cache_budget(store, OpenMode::Read, index_bytes)?;
            if let Some(mib) = page_cache_mib {
                let bytes = mib.checked_mul(1024 * 1024).ok_or_else(|| {
                    std::io::Error::new(
                        std::io::ErrorKind::InvalidInput,
                        "page cache budget overflow",
                    )
                })?;
                store.set_page_cache_budget_bytes(bytes)?;
            }
            let open_seconds = opening.elapsed().as_secs_f64();
            let preparing = std::time::Instant::now();
            if prepare_analytics {
                store.backfill_analytical_indexes()?;
            }
            let analytics_prepare_seconds = if prepare_analytics {
                preparing.elapsed().as_secs_f64()
            } else {
                0.0
            };
            let ready = serde_json::json!({"ready":true,"generation":store.generation(),
                "open_seconds":open_seconds,"analytics_prepare_seconds":analytics_prepare_seconds,
                "retain_cache":retain_cache,"inspect":store.inspect()?});
            benchmark_worker(&mut store, &options, out, retain_cache, &ready)?;
        }
    }
    out.flush()?;
    Ok(())
}
struct ChunkWriter<'a, W> {
    out: &'a mut W,
    buffer: Vec<u8>,
}
impl<W: Write> ChunkWriter<'_, W> {
    fn chunk(&mut self) -> io::Result<()> {
        if !self.buffer.is_empty() {
            self.out
                .write_all(&(self.buffer.len() as u32).to_le_bytes())?;
            self.out.write_all(&self.buffer)?;
            self.buffer.clear();
        }
        Ok(())
    }
}
impl<W: Write> Write for ChunkWriter<'_, W> {
    fn write(&mut self, mut bytes: &[u8]) -> io::Result<usize> {
        let count = bytes.len();
        while !bytes.is_empty() {
            let n = (65536 - self.buffer.len()).min(bytes.len());
            self.buffer.extend_from_slice(&bytes[..n]);
            bytes = &bytes[n..];
            if self.buffer.len() == 65536 {
                self.chunk()?;
            }
        }
        Ok(count)
    }
    fn flush(&mut self) -> io::Result<()> {
        self.chunk()?;
        self.out.flush()
    }
}
fn benchmark_worker(
    store: &mut Store,
    options: &SearchOptions,
    out: &mut impl Write,
    retain_cache: bool,
    ready: &serde_json::Value,
) -> Result<()> {
    write_line(out, ready)?;
    out.flush()?;
    let mut input = io::stdin().lock();
    loop {
        let mut line = Vec::new();
        if input.read_until(b'\n', &mut line)? == 0 {
            break;
        }
        if !retain_cache {
            store.clear_page_cache();
        }
        let mut writer = ChunkWriter {
            out: &mut *out,
            buffer: Vec::with_capacity(65536),
        };
        let result = serde_json::from_slice::<WorkloadQuery>(&line)
            .map_err(|e| Error::InvalidQuery(e.to_string()))
            .and_then(|query| store.query_workload(&query, options, &mut writer));
        writer.chunk()?;
        let status = match result {
            Ok(stats) => serde_json::json!({"ok":true,"stats":stats}),
            Err(error) => error_value(&error),
        };
        let bytes = serde_json::to_vec(&status).map_err(|e| Error::InvalidInput(e.to_string()))?;
        out.write_all(&0u32.to_le_bytes())?;
        out.write_all(&(bytes.len() as u32).to_le_bytes())?;
        out.write_all(&bytes)?;
        out.flush()?;
    }
    Ok(())
}
fn main() {
    let cli = Cli::parse();
    let mut out = BufWriter::new(io::stdout().lock());
    if let Err(error) = run(cli, &mut out) {
        let _ = write_line(&mut io::stderr().lock(), &error_value(&error));
        std::process::exit(1);
    }
}
