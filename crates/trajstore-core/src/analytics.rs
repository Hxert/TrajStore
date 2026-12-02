//! Recorded-call analytics. See design/trajstore_v0/analytics_contract.md.
//! These indexes are lazy and disposable; committed records remain authoritative.
use super::*;
use std::collections::BTreeMap;
use std::time::Instant;

#[derive(Default)]
pub(super) struct Indexes {
    generation: u64,
    tools: HashMap<String, Vec<(CallId, u64)>>,
    models: HashMap<String, Vec<CallId>>,
    statuses: HashMap<String, Vec<CallId>>,
    // Indexed by internal call ID - 1: (user messages in context, tool invocations).
    pub counts: Vec<(u64, u64)>,
}
impl Indexes {
    pub fn accounted_bytes(&self) -> usize {
        fn map_bytes<T>(m: &HashMap<String, Vec<T>>) -> usize {
            m.capacity() * (std::mem::size_of::<(String, Vec<T>)>() + 1)
                + m.iter()
                    .map(|(k, v)| k.capacity() + v.capacity() * std::mem::size_of::<T>())
                    .sum::<usize>()
        }
        std::mem::size_of::<Self>()
            + self.counts.capacity() * 16
            + map_bytes(&self.tools)
            + map_bytes(&self.models)
            + map_bytes(&self.statuses)
    }
}

pub(super) fn is_analytical(t: &str) -> bool {
    matches!(
        t,
        "T12" | "T13" | "T14" | "T15" | "T16" | "T17" | "T18" | "T19" | "T20" | "T21" | "T22"
    )
}
fn required<T>(value: Option<T>, name: &str) -> Result<T> {
    value.ok_or_else(|| Error::InvalidQuery(format!("missing analytical parameter: {name}")))
}
fn validate(q: &WorkloadQuery) -> Result<()> {
    if !q.mode.is_empty() {
        return Err(Error::InvalidQuery(
            "analytical templates require mode=\"\"".into(),
        ));
    }
    match q.template.as_str() {
        "T12" => {
            required(q.tool_name.as_ref(), "tool_name")?;
            required(q.threshold, "threshold")?;
        }
        "T14" | "T21" => {
            required(q.min_turns, "min_turns")?;
        }
        "T15" => {
            required(q.status_list.as_ref(), "status_list")?;
        }
        "T16" => {
            required(q.model_name.as_ref(), "model_name")?;
        }
        "T17" => {
            required(q.tool_a.as_ref(), "tool_a")?;
            required(q.tool_b.as_ref(), "tool_b")?;
        }
        "T18" => {
            required(q.min_tools, "min_tools")?;
        }
        "T19" => {
            required(q.limit, "limit")?;
        }
        "T22" => {
            required(q.status_codes.as_ref(), "status_codes")?;
        }
        _ => {}
    }
    Ok(())
}

impl Store {
    fn analytical_path(&mut self, mut id: u64, path: &[&str]) -> Result<Option<u64>> {
        for key in path {
            let node = self.node(id)?;
            let Body::Object(fields) = &node.body else {
                return Ok(None);
            };
            let Some((_, next)) = fields.iter().find(|(k, _)| k == key) else {
                return Ok(None);
            };
            id = *next;
        }
        Ok(Some(id))
    }
    fn analytical_scalar(
        &mut self,
        root: u64,
        path: &[&str],
        number: bool,
    ) -> Result<Option<String>> {
        let Some(id) = self.analytical_path(root, path)? else {
            return Ok(None);
        };
        Ok(match &self.node(id)?.body {
            Body::String(s) if !s.is_empty() => Some(s.clone()),
            Body::Number(s) if number => Some(s.clone()),
            _ => None,
        })
    }
    fn analytical_metadata(
        &mut self,
        root: u64,
        key: &str,
        number: bool,
    ) -> Result<Option<String>> {
        match self.analytical_scalar(root, &[key], number)? {
            Some(value) => Ok(Some(value)),
            None => self.analytical_scalar(root, &["export_fields", key], number),
        }
    }
    /// Both physical layouts yield the same logical array. Never swallow I/O errors.
    fn analytical_array(&mut self, id: u64) -> Result<Vec<u64>> {
        let mut result = Vec::new();
        let mut pending = vec![id];
        while let Some(id) = pending.pop() {
            match &self.node(id)?.body {
                Body::Flat(items) | Body::Leaf(items) => result.extend(items),
                Body::Array { root, .. } => pending.push(*root),
                Body::Inner { children, .. } => {
                    pending.extend(children.iter().rev().map(|(id, _)| *id))
                }
                _ => {}
            }
        }
        Ok(result)
    }
    fn analytical_tools(&mut self, output: u64) -> Result<BTreeMap<String, u64>> {
        let response = self
            .analytical_path(output, &["response_data"])?
            .unwrap_or(output);
        let mut tools = BTreeMap::new();
        if let Some(content) = self.analytical_path(response, &["content"])? {
            for item in self.analytical_array(content)? {
                if self.analytical_scalar(item, &["type"], false)?.as_deref() == Some("tool_use") {
                    if let Some(name) = self.analytical_scalar(item, &["name"], false)? {
                        *tools.entry(name).or_default() += 1;
                    }
                }
            }
        }
        // OpenAI-style completed response tool calls; definitions in input do not count.
        if let Some(choices) = self.analytical_path(response, &["choices"])? {
            for choice in self.analytical_array(choices)? {
                if let Some(calls) = self.analytical_path(choice, &["message", "tool_calls"])? {
                    for call in self.analytical_array(calls)? {
                        if let Some(name) =
                            self.analytical_scalar(call, &["function", "name"], false)?
                        {
                            *tools.entry(name).or_default() += 1;
                        }
                    }
                }
            }
        }
        Ok(tools)
    }
    fn analytical_user_messages(&mut self, input: u64) -> Result<u64> {
        let root = self.analytical_path(input, &["messages"])?.unwrap_or(input);
        let mut count = 0;
        for item in self.analytical_array(root)? {
            if self.analytical_scalar(item, &["role"], false)?.as_deref() == Some("user") {
                count += 1;
            }
        }
        Ok(count)
    }
    /// Prepare the current process's analytical cache. It is not an on-disk backfill.
    /// Build into a temporary value so failure cannot publish a partial index.
    pub fn backfill_analytical_indexes(&mut self) -> Result<()> {
        self.usable()?;
        let mut index = Indexes {
            generation: self.generation(),
            ..Indexes::default()
        };
        for id in self.call_ids() {
            let call = self.call(id)?;
            let model = match self.analytical_scalar(call.roots[0], &["model"], false)? {
                Some(model) => Some(model),
                None => self.analytical_metadata(call.roots[2], "model", false)?,
            };
            if let Some(model) = model {
                index.models.entry(model).or_default().push(id);
            }
            if let Some(status) = self.analytical_metadata(call.roots[2], "status", true)? {
                index.statuses.entry(status).or_default().push(id);
            }
            let tools = self.analytical_tools(call.roots[1])?;
            let total = tools.values().sum();
            for (tool, n) in tools {
                index.tools.entry(tool).or_default().push((id, n));
            }
            index
                .counts
                .push((self.analytical_user_messages(call.roots[0])?, total));
        }
        self.analytical = Some(index);
        Ok(())
    }
    pub(super) fn query_analytical(
        &mut self,
        q: &WorkloadQuery,
        scope: &Scope,
        output: &mut impl Write,
        start: Instant,
    ) -> Result<WorkloadStats> {
        validate(q)?;
        let mut prepare_us = 0;
        if self
            .analytical
            .as_ref()
            .is_none_or(|i| i.generation != self.generation())
        {
            let prepare = Instant::now();
            self.backfill_analytical_indexes()?;
            prepare_us = prepare.elapsed().as_micros() as u64;
        }
        let index = self.analytical.as_ref().unwrap();
        let admits = |c: &CallRecord| {
            scope.contains(&c.meta) && q.cid.is_none_or(|cid| c.meta.external_cid == Some(cid))
        };
        let mut rows = 0;
        let mut bytes = 0;
        let mut emit = |v: serde_json::Value| -> Result<()> {
            let data = serde_json::to_vec(&v).map_err(|e| Error::InvalidInput(e.to_string()))?;
            output.write_all(&data)?;
            output.write_all(b"\n")?;
            rows += 1;
            bytes += data.len() as u64 + 1;
            Ok(())
        };
        match q.template.as_str() {
            "T12" => {
                let threshold = q.threshold.unwrap();
                let mut counts: HashMap<String, u64> = HashMap::new();
                if threshold == 0 {
                    for c in self.scoped_calls(scope)? {
                        let c = c?;
                        if admits(&c) {
                            counts.entry(c.meta.trajectory_key).or_default();
                        }
                    }
                }
                if let Some(calls) = index.tools.get(q.tool_name.as_ref().unwrap()) {
                    for &(id, count) in calls {
                        let c = self.call(id)?;
                        if admits(&c) {
                            *counts.entry(c.meta.trajectory_key).or_default() += count;
                        }
                    }
                }
                let mut result: Vec<_> = counts
                    .into_iter()
                    .filter(|(_, n)| *n >= threshold)
                    .collect();
                result.sort_by(|a, b| b.1.cmp(&a.1).then(a.0.cmp(&b.0)));
                for (rid, n) in result {
                    emit(serde_json::json!({"rid":rid,"tool_count":n}))?;
                }
            }
            "T13" | "T20" => {
                let mut sessions: BTreeMap<String, Vec<(u64, u64, &str)>> = BTreeMap::new();
                for (model, calls) in &index.models {
                    for &id in calls {
                        let c = self.call(id)?;
                        if admits(&c) {
                            let cid = required(c.meta.external_cid, "external_cid")?;
                            sessions.entry(c.meta.trajectory_key).or_default().push((
                                c.meta.source_sequence,
                                cid,
                                model,
                            ));
                        }
                    }
                }
                for (rid, mut models) in sessions {
                    if models
                        .iter()
                        .map(|(_, _, m)| *m)
                        .collect::<HashSet<_>>()
                        .len()
                        <= 1
                    {
                        continue;
                    }
                    models.sort_unstable();
                    if q.template == "T20" {
                        emit(serde_json::json!({"rid":rid}))?;
                    } else {
                        let sequence = models
                            .iter()
                            .map(|(seq, _, m)| format!("{m}@{seq}"))
                            .collect::<Vec<_>>()
                            .join(",");
                        emit(serde_json::json!({"rid":rid,"model_sequence":sequence}))?;
                    }
                }
            }
            "T14" | "T21" | "T19" => {
                let mut sessions: HashMap<String, (u64, u64, u64, u64)> = HashMap::new();
                for c in self.scoped_calls(scope)? {
                    let c = c?;
                    if !admits(&c) {
                        continue;
                    }
                    let (turns, tools) = index.counts[(c.meta.call_id.0 - 1) as usize];
                    let entry = sessions.entry(c.meta.trajectory_key).or_default();
                    entry.0 += 1;
                    entry.1 = entry.1.max(turns);
                    entry.2 += tools;
                    entry.3 += c.meta.input_bytes;
                }
                let mut result: Vec<_> = sessions.into_iter().collect();
                if q.template == "T19" {
                    result.sort_by(|a, b| b.1.0.cmp(&a.1.0).then(a.0.cmp(&b.0)));
                    result.truncate(usize::try_from(q.limit.unwrap()).unwrap_or(usize::MAX));
                } else {
                    result.retain(|(_, v)| v.1 >= q.min_turns.unwrap());
                    if q.template == "T21" {
                        result.sort_by(|a, b| a.0.cmp(&b.0));
                    } else {
                        result.sort_by(|a, b| b.1.1.cmp(&a.1.1).then(a.0.cmp(&b.0)));
                    }
                }
                for (rid, (calls, turns, tools, input_bytes)) in result {
                    emit(match q.template.as_str() {
                        "T14" => serde_json::json!({"rid":rid,"turn_count":turns}),
                        "T21" => serde_json::json!({"rid":rid,"dialogue_turns":turns}),
                        _ => {
                            serde_json::json!({"rid":rid,"total_calls":calls,"dialogue_turns":turns,"tool_calls":tools,"total_input_bytes":input_bytes})
                        }
                    })?;
                }
            }
            "T15" | "T22" => {
                let statuses = if q.template == "T15" {
                    q.status_list.as_ref()
                } else {
                    q.status_codes.as_ref()
                }
                .unwrap();
                let mut result = Vec::new();
                for status in statuses.iter().collect::<HashSet<_>>() {
                    if let Some(calls) = index.statuses.get(status) {
                        for &id in calls {
                            let c = self.call(id)?;
                            if !admits(&c) {
                                continue;
                            }
                            let cid = required(c.meta.external_cid, "external_cid")?;
                            result.push((
                                c.meta.trajectory_key,
                                c.meta.source_sequence,
                                cid,
                                status,
                            ));
                        }
                    }
                }
                result.sort();
                for (rid, seq, cid, status) in result {
                    emit(serde_json::json!({"rid":rid,"cid":cid,"seq":seq,"status":status}))?;
                }
            }
            "T16" => {
                let mut sessions = std::collections::BTreeSet::new();
                if let Some(calls) = index.models.get(q.model_name.as_ref().unwrap()) {
                    for &id in calls {
                        let c = self.call(id)?;
                        if admits(&c) {
                            sessions.insert(c.meta.trajectory_key);
                        }
                    }
                }
                for rid in sessions {
                    emit(serde_json::json!({"rid":rid}))?;
                }
            }
            "T17" | "T18" => {
                let mut sessions: HashMap<String, HashSet<&str>> = HashMap::new();
                if q.template == "T18" && q.min_tools == Some(0) {
                    for c in self.scoped_calls(scope)? {
                        let c = c?;
                        if admits(&c) {
                            sessions.entry(c.meta.trajectory_key).or_default();
                        }
                    }
                }
                for (tool, calls) in &index.tools {
                    if q.template == "T17"
                        && Some(tool) != q.tool_a.as_ref()
                        && Some(tool) != q.tool_b.as_ref()
                    {
                        continue;
                    }
                    for &(id, _) in calls {
                        let c = self.call(id)?;
                        if admits(&c) {
                            sessions
                                .entry(c.meta.trajectory_key)
                                .or_default()
                                .insert(tool);
                        }
                    }
                }
                let mut result: Vec<_> = sessions
                    .into_iter()
                    .filter_map(|(rid, tools)| {
                        let keep = if q.template == "T17" {
                            tools.contains(q.tool_a.as_ref().unwrap().as_str())
                                && tools.contains(q.tool_b.as_ref().unwrap().as_str())
                        } else {
                            tools.len() as u64 >= q.min_tools.unwrap()
                        };
                        keep.then_some((rid, tools.len()))
                    })
                    .collect();
                if q.template == "T17" {
                    result.sort_by(|a, b| a.0.cmp(&b.0));
                } else {
                    result.sort_by(|a, b| b.1.cmp(&a.1).then(a.0.cmp(&b.0)));
                }
                for (rid, n) in result {
                    emit(if q.template == "T17" {
                        serde_json::json!({"rid":rid})
                    } else {
                        serde_json::json!({"rid":rid,"unique_tools":n})
                    })?;
                }
            }
            _ => unreachable!(),
        }
        Ok(WorkloadStats {
            generation: self.generation(),
            rows,
            bytes,
            search: None,
            query_time_us: start.elapsed().as_micros() as u64,
            analytics_prepare_us: prepare_us,
        })
    }
}
