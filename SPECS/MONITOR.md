# Node metrics

`GET /metrics/history` returns a JSON object with the collecting node's Raft ID in `id` and an array of retained samples in `values`, oldest first. The top-level `time` field records when the node generated the response, in UTC using RFC3339. The top-level `collection_interval` field gives the configured sampling interval as a Go duration string (default `"10s"`). Each node collects its first sample at startup. It keeps up to 90 samples from the past 15 minutes in memory. Restarting a node starts a new history. When authentication is enabled, reading history requires the `status` permission.

Within that array, each sample has a UTC `timestamp` marking the start of one collection pass across all sources. If a source fails, its error message appears in `errors` under the source name.

| Source | Values |
| --- | --- |
| `values.http` | HTTP counters from `/debug/vars`, including `queries` and `executions`. |
| `values.raft` | Local Raft `role`, `term`, `commit_index`, and `applied_index`. |
| `values.store` | Store metrics from `/debug/vars`, including `num_snapshots` and `fsm_apply_duration_us`. |
| `values.db` | SQLite metrics from `/debug/vars`, including `queries`, `executions`, and `checkpoint_duration_ms`. |
| `values.runtime` | `num_goroutine`, `num_cpu`, `GOMAXPROCS`, and selected Go memory and GC statistics under `memstats`. |

The runtime sampler reads eight scalar values from Go's `runtime/metrics` package. The `memstats` fields are `HeapAlloc`, `HeapObjects`, `HeapReleased`, `NextGC`, `NumGC`, `StackInuse`, `Sys`, and `TotalAlloc`. For detailed GC pause and allocation size data, request `/debug/vars?key=memstats` on demand.

The local commit index minus the applied index measures how many committed log entries Raft has yet to send to the FSM. The applied index can advance before SQLite finishes processing an entry. Before the store opens, a sample records `errors.raft` and retains the other sources.

## Metric definitions

`GET /metrics/metadata` returns the built-in field definitions as JSON. Fetch it once per server version. Each key is a dotted path relative to a sample's `values`. The endpoint uses the same `status` permission as history and supports `?pretty`.

For example, the entry for `store.fsm_apply_duration_us` is

```json
{"type":"gauge","unit":"us","description":"Time spent applying the most recent log entry in the rqlite FSM."}
```

A `counter` accumulates since process start. Compute a rate from differences between samples and their timestamps, treating resets and missing samples as gaps. A `gauge` is a sampled level or last measurement. An `info` field holds descriptive state such as the Raft role. Units describe the stored value (for example, `By` for bytes, `ms` for milliseconds and `1` for a ratio). An empty unit denotes a plain count, index, or descriptive value. The OTLP expvar exporter uses these same definitions for matching metrics.

## Reading samples

To see how the query count changed over the retained window, run

```sh
curl -sS http://localhost:4001/metrics/history | jq '.values[] | [.timestamp, .values.http.queries]'
```

Supply `?at=<RFC3339 timestamp>` to retrieve the newest retained sample at or before a time. The `values` array contains one sample with its actual collection timestamp. Fractional seconds are supported. Both forms accept `?pretty` for indented JSON.

```sh
curl -sSG http://localhost:4001/metrics/history --data-urlencode 'at=2026-12-12T12:00:00Z'
```

A node whose ID is `node-1` returns `{"id":"node-1","time":"2026-12-12T12:00:00Z","collection_interval":"10s","values":[]}` when its history is empty. A lookup before the earliest retained sample returns HTTP 404. An invalid timestamp returns HTTP 400.
