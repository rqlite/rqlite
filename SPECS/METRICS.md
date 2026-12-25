# Node metrics

Each node samples its own metrics at startup and every 10 seconds thereafter.
It keeps up to 180 samples from the last 30 minutes in memory. Requests read
the local buffer without contacting the leader.

On graceful shutdown the node writes the retained window to a temporary
file and atomically replaces `metrics/samples.gob.gz` in its data directory.
The file contains gzip-compressed Go gob data. A failed write leaves the
previous file in place. If the process crashes, samples collected since
startup are lost. Writes skip `fsync`, so a power loss can also discard
recent samples.

On startup the node restores unexpired samples for its node ID before
collecting a new sample. Live process counters still reset on restart.
If the file is missing, corrupt, incompatible, or belongs to a different
node, sampling starts with an empty window.

Both endpoints accept `GET` and support `?pretty` for indented JSON. With
authentication enabled, both require the `status` permission.

## GET /metrics/samples

The response contains the node ID, the HTTP service's UTC startup time
(`start_time`), the response time (`time`), the collection interval, and a
`values` array of samples in timestamp order, oldest first. Each sample's
`timestamp` is the UTC start of its collection pass.
Here is a response with one sample and a subset of the fields.

```json
{
  "id": "node-1",
  "start_time": "2026-12-22T11:59:59Z",
  "time": "2026-12-22T12:00:01Z",
  "collection_interval": "10s",
  "values": [
    {
      "timestamp": "2026-12-22T12:00:00.123456789Z",
      "values": {
        "http": {"queries": 42},
        "runtime": {"memstats.HeapAlloc": 4194304},
        "raft": {"role": "Leader", "term": 3, "commit_index": 100, "applied_index": 98}
      }
    }
  ]
}
```

| Query | Result |
| --- | --- |
| No filter | All retained samples. |
| `?at=<timestamp>` | An array containing the newest retained sample at or before the given time. HTTP 404 if there is no match. |
| `?since=<timestamp>` | All retained samples strictly after the given time. HTTP 200 with `"values":[]` if there are none. |

Use RFC3339 timestamps, optionally with fractional seconds. URL-encode a
positive timezone offset so the `+` reaches the server. An empty or invalid
timestamp or using both filters together returns HTTP 400.

A failed source leaves other namespaces available. For example, a sample
taken before the store opens can include `"errors":{"raft":"store not open"}`
alongside its `values`. Treat missing readings as gaps. The Raft applied index
tracks entries sent to the state machine and can advance before SQLite
finishes processing them.

### Incremental polling

Fetch the window once, then poll the same node every collection interval.
Pass the **last sample's timestamp** back unchanged. The response time can
be later than the start of a collection still in progress. Converting a
timestamp through a JavaScript `Date` also loses sub-millisecond precision
and can cause a duplicate reading.

```sh
curl -sS http://localhost:4001/metrics/samples
curl -sSG http://localhost:4001/metrics/samples \
  --data-urlencode 'since=2026-12-22T12:00:00.123456789Z'
```

Keep the previous timestamp on an empty poll. Expire displayed samples older
than 30 minutes relative to the response time, even on empty polls. If the
timestamp predates the oldest retained sample, the response contains the
whole available window.

Refresh the full window whenever `id` or `start_time` changes, including a
restart with the same node ID. A clock adjustment backwards can put new
readings at or before the last timestamp. If `time` moves backwards, refresh
the full window. A step smaller than the gap between polls leaves `time`
moving forwards, so also refresh when `time` advances by less than the time
measured locally between receiving one response and sending the next request.
While any retained timestamp is later than `time`, omit future readings from
the display and keep fetching the full window.

## GET /metrics/metadata

This endpoint describes all registered fields, including those from sources
that have yet to return a value. For a reading at
`sample.values[namespace][name]`, look up `metadata[namespace][name]`.
Dots are literal characters in either key. For example, the runtime heap
allocation field is `metadata.runtime["memstats.HeapAlloc"]`.

```sh
curl -sS http://localhost:4001/metrics/metadata | jq '.runtime["memstats.HeapAlloc"]'
```

```json
{
  "type": "gauge",
  "unit": "By",
  "description": "Bytes in allocated Go heap objects."
}
```

A `counter` accumulates across samples. Calculate rates from differences in
values and sample timestamps, skipping resets and gaps. A `gauge` records
a level or last measurement. An `info` field describes state such as a Raft
role. Units include `By` for bytes, `ms` for milliseconds, `us` for microseconds,
and `1` for a ratio. An empty string denotes a count, index, or descriptive
value.
