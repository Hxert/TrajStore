use super::*;

struct CountWriter<'a, W> {
    inner: &'a mut W,
    bytes: u64,
}
impl<W: Write> Write for CountWriter<'_, W> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let n = self.inner.write(bytes)?;
        self.bytes += n as u64;
        Ok(n)
    }
    fn flush(&mut self) -> io::Result<()> {
        self.inner.flush()
    }
}
fn line(out: &mut impl Write, value: &impl Serialize) -> Result<()> {
    serde_json::to_writer(&mut *out, value).map_err(|e| Error::InvalidInput(e.to_string()))?;
    out.write_all(b"\n")?;
    Ok(())
}
struct UnitHash {
    hash: Sha256,
    bytes: u64,
}
impl Write for UnitHash {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.hash.update(bytes);
        self.bytes = self
            .bytes
            .checked_add(bytes.len() as u64)
            .ok_or_else(|| io::Error::other("unit byte-count overflow"))?;
        Ok(bytes.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
#[derive(Serialize)]
struct PublicMeta<'a> {
    call_key: &'a str,
    cid: u64,
    input_bytes: u64,
    kind: &'a str,
    rid: &'a str,
    seq: u64,
    source: &'a str,
    stamp: Option<&'a str>,
    valid: bool,
}
#[derive(Default, Serialize, Deserialize)]
struct Counts {
    calls: u64,
    input_bytes: u64,
    rid: String,
    valid_inputs: u64,
}

impl Store {
    /// Drop decoded pages and validated nodes; paged lookup cache remains bounded.
    pub fn clear_page_cache(&mut self) {
        self.cache.clear();
    }

    /// Execute the frozen research workload with canonical JSONL streaming output.
    /// T11 hashes whole canonical input units, independently of structural node hashes.
    pub fn query_workload(
        &mut self,
        query: &WorkloadQuery,
        options: &SearchOptions,
        output: &mut impl Write,
    ) -> Result<WorkloadStats> {
        // Start timing
        let start = std::time::Instant::now();

        self.usable()?;
        let scope = Scope {
            source: Some(query.source.clone()),
            trajectory_key: query.rid.clone(),
            min_sequence: query.min_seq,
            max_sequence: query.max_seq,
            valid_only: query.valid_only,
        };
        if query.min_seq.zip(query.max_seq).is_some_and(|(a, b)| a > b) {
            return Err(Error::InvalidQuery("invalid sequence bounds".into()));
        }
        if analytics::is_analytical(&query.template) {
            return self.query_analytical(query, &scope, output, start);
        }
        let search_query = matches!(
            (query.template.as_str(), query.mode.as_str()),
            ("T03", "input_string_leaves") | ("T08", "session_input_string_leaves")
        );
        // Search selects its scope itself. Other CID queries use the existing
        // external-ID directory, then apply all remaining scope predicates.
        let candidates: Box<dyn Iterator<Item = Result<CallRecord>>> = if search_query {
            Box::new(std::iter::empty())
        } else if let Some(cid) = query.cid {
            let call = match self.lookup_external_cid(cid) {
                Ok(id) => Some(self.call(id)?),
                Err(Error::NotFound(_)) => None,
                Err(e) => return Err(e),
            };
            Box::new(call.into_iter().filter(|c| scope.contains(&c.meta)).map(Ok))
        } else {
            self.scoped_calls(&scope)?
        };
        let mut selection = SpillMap::new(catalog::WORKSPACE);
        let mut selected_count = 0;
        for c in candidates {
            let c = c?;
            let cid = c
                .meta
                .external_cid
                .ok_or_else(|| Error::InvalidQuery("workload requires external CIDs".into()))?;
            selection.insert(key(b's', &[cid]), c.meta.call_id.0.to_be_bytes().to_vec())?;
            selected_count += 1;
        }
        let selected = selection.prefix(b"s")?.map(|r| -> Result<(u64, CallId)> {
            let (k, v) = r?;
            Ok((number(&k[1..])?, CallId(number(&v)?)))
        });
        let mut out = CountWriter {
            inner: output,
            bytes: 0,
        };
        let mut rows = 0;
        let mut search = None;
        match (query.template.as_str(), query.mode.as_str()) {
            ("T01", "recorded_calls_complete" | "metadata") | ("T02", "metadata") => {
                for row in selected {
                    let (cid, id) = row?;
                    let record = self.call(id)?;
                    let kind = match self.node_meta(record.roots[0])?.kind {
                        5 => "dict",
                        6 | 9 => "list",
                        _ => {
                            return Err(Error::InvalidQuery(
                                "unsupported frozen input shape".into(),
                            ));
                        }
                    };
                    let c = &record.meta;
                    let metadata = PublicMeta {
                        call_key: &c.call_key,
                        cid,
                        input_bytes: record.lengths[0],
                        kind,
                        rid: &c.trajectory_key,
                        seq: c.source_sequence,
                        source: &c.source,
                        stamp: c.timestamp.as_deref(),
                        valid: c.valid,
                    };
                    if query.mode == "metadata" {
                        line(&mut out, &metadata)?;
                    } else {
                        out.write_all(b"{\"call\":")?;
                        serde_json::to_writer(&mut out, &metadata)
                            .map_err(|e| Error::InvalidInput(e.to_string()))?;
                        out.write_all(b",\"input\":")?;
                        self.restore(id, Field::Input, &mut out)?;
                        out.write_all(b",\"output\":")?;
                        self.restore(id, Field::Output, &mut out)?;
                        out.write_all(b",\"source_fields\":")?;
                        self.restore(id, Field::Metadata, &mut out)?;
                        out.write_all(b"}\n")?;
                    }
                    rows += 1;
                }
            }
            ("T06", "full" | "tail") => {
                if query.cid.is_none() || selected_count != 1 {
                    return Err(Error::NotFound(
                        "one scoped external CID is required".into(),
                    ));
                }
                let (_, id) = selected
                    .into_iter()
                    .next()
                    .ok_or_else(|| corrupt("selected call missing"))??;
                if query.mode == "tail" {
                    let k = query
                        .k
                        .ok_or_else(|| Error::InvalidQuery("tail requires k".into()))?;
                    self.tail(id, k, &mut out)?;
                } else {
                    self.restore(id, Field::Input, &mut out)?;
                }
                out.write_all(b"\n")?;
                rows = 1;
            }
            ("T03", "input_string_leaves") | ("T08", "session_input_string_leaves") => {
                if query.cid.is_some() {
                    return Err(Error::InvalidQuery(
                        "search workload does not accept CID scope".into(),
                    ));
                }
                let needle = query
                    .needle
                    .as_ref()
                    .ok_or_else(|| Error::InvalidQuery("search requires needle".into()))?;
                let options = SearchOptions {
                    order: SearchOrder::ExternalCid,
                    ..options.clone()
                };
                let (result, mut stats) = self.search_sorted(needle, &scope, &options)?;
                let writing = std::time::Instant::now();
                let mut previous = None;
                for row in result {
                    let (k, v) = row?;
                    if previous.as_ref() == Some(&k) {
                        return Err(corrupt("duplicate search occurrence"));
                    }
                    previous = Some(k);
                    let hit: SearchHit = journal::decode(&v)?;
                    line(
                        &mut out,
                        &serde_json::json!({
                            "cid": hit.external_cid, "offset": hit.codepoint_offset, "path": hit.json_pointer,
                        }),
                    )?;
                    rows += 1;
                }
                let elapsed = search::ns(writing);
                stats.stage_ns.output += elapsed;
                stats.stage_ns.total += elapsed;
                search = Some(stats);
            }
            ("T10", "per_trajectory_observed_call_counts") => {
                let mut groups = SpillMap::new(catalog::WORKSPACE);
                for row in selected {
                    let (_, id) = row?;
                    let record = self.call(id)?;
                    let k = string_key(b'g', &[&record.meta.trajectory_key]);
                    let mut group: Counts = groups
                        .get(&k)?
                        .map(|v| journal::decode(&v))
                        .transpose()?
                        .unwrap_or_else(|| Counts {
                            rid: record.meta.trajectory_key.clone(),
                            ..Counts::default()
                        });
                    group.calls += 1;
                    group.input_bytes += record.lengths[0];
                    group.valid_inputs += u64::from(record.meta.valid);
                    groups.insert(k, journal::json(&group)?)?;
                }
                for row in groups.prefix(b"g")? {
                    let (_, v) = row?;
                    let group: Counts = journal::decode(&v)?;
                    line(&mut out, &group)?;
                    rows += 1;
                }
            }
            ("T11", "input_part_reuse") => {
                let mut hashes = SpillMap::new(catalog::WORKSPACE);
                let mut occurrences = crate::sort::Sorter::new(catalog::WORKSPACE)?;
                for row in selected {
                    let (_, id) = row?;
                    let record = self.call(id)?;
                    let mut units = Vec::new();
                    match self.node(record.roots[0])?.body {
                        Body::Object(ref fields) => {
                            for (name, child) in fields {
                                if name == "messages" {
                                    self.unit_items(*child, &mut units)?;
                                } else {
                                    units.push(*child);
                                }
                            }
                        }
                        _ => self.unit_items(record.roots[0], &mut units)?,
                    }
                    for unit in units {
                        let k = key(b'h', &[unit]);
                        let v = if let Some(v) = hashes.get(&k)? {
                            v
                        } else {
                            let mut sink = UnitHash {
                                hash: Sha256::new(),
                                bytes: 0,
                            };
                            self.render(unit, &mut sink)?;
                            let mut v = sink.hash.finalize().to_vec();
                            v.extend_from_slice(&sink.bytes.to_be_bytes());
                            hashes.insert(k, v.clone())?;
                            v
                        };
                        let mut k = v[..32].to_vec();
                        k.extend_from_slice(&record.trajectory.to_be_bytes());
                        occurrences.push(k, v[32..].to_vec())?;
                    }
                }
                let mut digest: Option<Vec<u8>> = None;
                let (mut nbytes, mut count, mut trajectories, mut last_tid) = (0, 0u64, 0u64, 0u64);
                fn emit(
                    out: &mut impl Write,
                    digest: &[u8],
                    nbytes: u64,
                    count: u64,
                    trajectories: u64,
                ) -> Result<()> {
                    let hex = digest
                        .iter()
                        .map(|b| format!("{b:02x}"))
                        .collect::<String>();
                    line(
                        out,
                        &serde_json::json!({"digest":hex,"nbytes":nbytes,"occurrences":count,"trajectories":trajectories}),
                    )
                }
                for row in occurrences.finish()? {
                    let (k, v) = row?;
                    let d = &k[..32];
                    let tid = number(&k[32..])?;
                    let bytes = number(&v)?;
                    if digest.as_deref() != Some(d) {
                        if let Some(d) = &digest {
                            emit(&mut out, d, nbytes, count, trajectories)?;
                            rows += 1;
                        }
                        digest = Some(d.to_vec());
                        nbytes = bytes;
                        count = 0;
                        trajectories = 0;
                        last_tid = 0;
                    }
                    if nbytes != bytes {
                        return Err(corrupt("canonical unit hash/length collision"));
                    }
                    count += 1;
                    if last_tid != tid {
                        trajectories += 1;
                        last_tid = tid;
                    }
                }
                if let Some(d) = digest {
                    emit(&mut out, &d, nbytes, count, trajectories)?;
                    rows += 1;
                }
            }
            _ => {
                return Err(Error::InvalidQuery(
                    "unsupported workload template/mode".into(),
                ));
            }
        }

        // Calculate query execution time in microseconds
        let query_time_us = start.elapsed().as_micros() as u64;

        Ok(WorkloadStats {
            generation: self.generation(),
            rows,
            bytes: out.bytes,
            search,
            query_time_us,
            analytics_prepare_us: 0,
        })
    }

    fn unit_items(&mut self, id: u64, out: &mut Vec<u64>) -> Result<()> {
        match self.node(id)?.body {
            Body::Flat(ref items) | Body::Leaf(ref items) => out.extend(items),
            Body::Array { root, len } => {
                let before = out.len();
                self.unit_items(root, out)?;
                if out.len() - before != len as usize {
                    return Err(corrupt("array unit count"));
                }
            }
            Body::Inner { ref children, .. } => {
                for (id, _) in children {
                    self.unit_items(*id, out)?;
                }
            }
            _ => {
                return Err(Error::InvalidQuery(
                    "unit selection requires an array".into(),
                ));
            }
        }
        Ok(())
    }
}
