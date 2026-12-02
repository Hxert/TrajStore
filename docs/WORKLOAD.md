# Query workload and result contracts

The original measured workload contains **109 instances across 18 task
families**. The T identifiers are retained for traceability; missing numbers
do not mean missing files. An instance is a task family with concrete parameter
values. Every successful method executes the same IDs in the same shuffled
order. `evidence/metrics.json` retains each instance's measured result size and
latency, while omitting private parameter values.

| Family | Question and returned result |
| --- | --- |
| T01 | Restore every recorded call in one session, including input, output and metadata. |
| T02 | Retrieve call metadata and recorded order within a scope. |
| T03 | Search all input string values for a literal; return every exact occurrence and its call/path/offset. |
| T06 | Restore one complete call input, or its last k messages. |
| T08 | Search the input string values of a specified session. |
| T10 | Aggregate recorded call count, valid-input count and input bytes by session. |
| T11 | Aggregate canonical input-unit reuse: hash, size, occurrences and number of sessions. These are whole input units, not internal DAG nodes. |
| T12 | Return sessions whose actual calls to a named tool reach a threshold; repetitions count separately. |
| T13 | Return sessions with more than one recorded model and their ordered model sequence. |
| T14 | Filter sessions by user-message count and sort by descending count. |
| T15 | Return calls whose recorded status belongs to a specified list. |
| T16 | Return sessions containing a recorded call using a specified model. |
| T17 | Return sessions actually using both specified tools anywhere in the session. |
| T18 | Filter sessions by the number of distinct tools actually used. |
| T19 | Return the top-k sessions by call count, with call, user-message, tool-call and input-byte statistics. |
| T20 | Project just the session identifiers from the model-switch query. |
| T21 | Filter by user-message count and sort session IDs; its output differs from T14. |
| T22 | Return calls whose recorded status matches specified status codes. |

## Exactness and examples

Text search is case-sensitive literal matching, not semantic or vector search.
It matches input **string values**, not object key names or output text; hidden
base64 payload paths are excluded by the common contract. Overlapping matches
and Unicode offsets must agree across systems. Full results are checked by
byte count, row count and SHA-256 after timing, rather than comparing only counts.

The synthetic fixture has source `s`, session `a`, calls using models `m1` and
`m2`, and actual `Read`/`Write` tool events. Example requests are:

```json
{"qid":"demo-tool","template":"T12","mode":"","source":"s","tool_name":"Read","threshold":2}
{"qid":"demo-model-switch","template":"T13","mode":"","source":"s"}
{"qid":"demo-text","template":"T03","mode":"","source":"s","needle":"error"}
```

These are **benchmark-worker** requests, not the different `query --request`
API's `op`-based requests. The gate sends correctly framed benchmark requests
and checks their complete results. `examples/basic/search.json` illustrates
the public `op`-based API instead.

User-message count is the maximum number of user messages in a session's
recorded input contexts. It does not add the same history across repeated
requests and does not infer missing dialogue turns. A listed tool definition
is not an actual tool invocation. Tool-definition/never-invoked queries discussed
during planning are not included as implemented measurements.

The private cohort contains only one observed model and unrecorded statuses.
Model-switch and some status queries therefore return empty results. The small
fixture covers positive cases for correctness; it does not supply missing
positive-case performance data for the private cohort.

## Sensitivity workload

Each of 18 settings executes the same 31 selected requests twice in one worker.
The selection includes all 12 global text instances, T11, and a fixed set of
other tasks chosen by IDs before timing. The second pass is not an independent
replicate and is not a fresh process. There are no warm-up requests and the host
filesystem cache is not forcibly dropped. Memory sampled across both passes
must not be presented as an independently measured per-pass peak.
