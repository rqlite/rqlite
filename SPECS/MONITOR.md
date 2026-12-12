# Node monitoring history

`GET /debug/history` returns this node's retained samples as a JSON array, oldest first. Each node collects its first sample at startup and samples every 10 seconds. It keeps up to 90 samples from the past 15 minutes in memory. Restarting a node starts a new history. When authentication is enabled, reading history requires the `status` permission.

Each sample has a UTC `timestamp` marking the start of collection. The first source, `values.http`, holds the integer counters from the `http` group of `/debug/vars`. For example, `values.http.queries` counts requests to `/db/query`. If a source fails, its error message appears in `errors` under the source name.

To see how the query count changed over the retained window, run

```sh
curl -sS http://localhost:4001/debug/history | jq '.[] | [.timestamp, .values.http.queries]'
```

Supply `?at=<RFC3339 timestamp>` to retrieve the newest retained sample at or before a time. The response is one sample object with its actual collection timestamp. Fractional seconds are supported. Both forms accept `?pretty` for indented JSON.

```sh
curl -sSG http://localhost:4001/debug/history --data-urlencode 'at=2026-12-12T12:00:00Z'
```

An empty history returns `[]` for the full window. A lookup before the earliest retained sample returns HTTP 404. An invalid timestamp returns HTTP 400.
