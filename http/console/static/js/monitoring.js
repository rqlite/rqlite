/* Live Monitoring tab: fetches /metrics/history (server in-memory ring buffer) and renders SVG charts. */
(function (root) {
    "use strict";

    var PREFS_KEY = "rqlite_monitoring_prefs_v1";
    var SVG_NS = "http://www.w3.org/2000/svg";

    function numOrNull(value) {
        return typeof value === "number" && Number.isFinite(value) ? value : null;
    }

    function num(value) {
        return typeof value === "number" && Number.isFinite(value) ? value : 0;
    }

    function parseHistory(payload) {
        var data = payload || {};
        var entries = Array.isArray(data.values) ? data.values : [];
        var samples = [];
        var meta = {
            nodeId: data.id != null ? String(data.id) : "",
            serverTime: data.time ? Date.parse(data.time) : NaN,
            raftRole: "",
            raftTerm: ""
        };

        entries.forEach(function (entry) {
            if (!entry || !entry.values) return;
            var ts = Date.parse(entry.timestamp);
            if (!Number.isFinite(ts)) return;
            var v = entry.values;
            var vHttp = v.http || null;
            var vRaft = v.raft || null;
            var vStore = v.store || null;
            var vDb = v.db || null;
            var vRt = v.runtime || null;
            var vMem = (vRt && vRt.memstats) || null;

            if (vRaft) {
                if (vRaft.role) meta.raftRole = String(vRaft.role);
                if (vRaft.term != null) meta.raftTerm = String(vRaft.term);
            }

            samples.push({
                t: ts,
                d: {
                    // rqlite (HTTP / Raft / Store)
                    http_queries: vHttp ? num(vHttp.queries) : null,
                    http_executions: vHttp ? num(vHttp.executions) : null,
                    http_queued: vHttp ? num(vHttp.queued_executions) : null,
                    http_requests: vHttp ? num(vHttp.requests) : null,
                    stmts_query: vHttp ? num(vHttp.query_stmts_rx) : null,
                    stmts_exec: vHttp ? num(vHttp.execute_stmts_rx) + num(vHttp.queued_executions_num_stmts_rx) : null,
                    stmts_req: vHttp ? num(vHttp.request_stmts_rx) : null,
                    raft_applied: vRaft ? numOrNull(vRaft.applied_index) : null,
                    raft_commit: vRaft ? numOrNull(vRaft.commit_index) : null,
                    fsm_apply_us: vStore ? num(vStore.fsm_apply_duration_us) : null,
                    snapshots: vStore ? num(vStore.num_snapshots) : null,
                    snapshots_full: vStore ? num(vStore.num_snapshots_full) : null,
                    snapshots_inc: vStore ? num(vStore.num_snapshots_incremental) : null,
                    auth_fail: vHttp ? num(vHttp.auth_fail) : null,
                    leader_not_found: vHttp ? num(vHttp.leader_not_found) : null,
                    queued_fail: vHttp ? num(vHttp.queued_executions_failed) : null,
                    verify_leader_fail: vStore ? num(vStore.num_verify_leader_failed) : null,

                    // SQLite (db)
                    db_queries: vDb ? num(vDb.queries) : null,
                    db_executions: vDb ? num(vDb.executions) : null,
                    db_requests: vDb ? num(vDb.requests) : null,
                    db_errors: vDb ? num(vDb.query_errors) + num(vDb.execution_errors) : null,
                    db_query_txns: vDb ? num(vDb.query_transactions) : null,
                    db_exec_txns: vDb ? num(vDb.execute_transactions) : null,
                    db_req_txns: vDb ? num(vDb.request_transactions) : null,
                    checkpoints: vDb ? num(vDb.checkpoints) : null,
                    checkpoint_ms: vDb ? num(vDb.checkpoint_duration_ms) : null,
                    wal_compact_ms: vDb ? num(vDb.create_compacted_wal_duration_ms) : null,
                    precompact_wal_size: vDb ? num(vDb.precompact_wal_size) : null,
                    compacted_wal_size: vDb ? num(vDb.compacted_wal_size) : null,
                    wal_truncated: vDb ? num(vDb.checkpoint_wal_truncated) : null,
                    checkpointed_moves: vDb ? num(vDb.checkpointed_moves) : null,
                    checkpoint_err: vDb ? num(vDb.checkpoint_errors) + num(vDb.checkpoint_busy_errors) : null,
                    preupdates: vDb ? num(vDb.preupdates) : null,
                    open_duration_ms: vDb ? num(vDb.open_duration_ms) : null,

                    // Go Runtime
                    heap_alloc: vMem ? num(vMem.HeapAlloc) : null,
                    heap_released: vMem ? num(vMem.HeapReleased) : null,
                    stack_inuse: vMem ? num(vMem.StackInuse) : null,
                    sys_bytes: vMem ? num(vMem.Sys) : null,
                    total_alloc: vMem ? num(vMem.TotalAlloc) : null,
                    heap_objects: vMem ? num(vMem.HeapObjects) : null,
                    num_gc: vMem ? num(vMem.NumGC) : null,
                    next_gc: vMem ? num(vMem.NextGC) : null,
                    goroutines: vRt ? num(vRt.num_goroutine) : null,
                    num_cpu: vRt ? num(vRt.num_cpu) : null,
                    gomaxprocs: vRt ? num(vRt.GOMAXPROCS) : null
                }
            });
        });

        samples.sort(function (a, b) { return a.t - b.t; });
        return { samples: samples, meta: meta };
    }

    function estimateGapMs(samples) {
        if (!samples || samples.length < 2) return 60000;
        var deltas = [];
        for (var i = 1; i < samples.length; i++) {
            var dt = samples[i].t - samples[i - 1].t;
            if (dt > 0) deltas.push(dt);
        }
        if (!deltas.length) return 60000;
        deltas.sort(function (a, b) { return a - b; });
        var median = deltas[Math.floor(deltas.length / 2)];
        return Math.max(median * 3.5, 60000);
    }

    // Computes series points aligned to samples: [{ t, v, gap }]
    // mode === "rate" computes per-second deltas; missing values, resets, or large gaps break the line.
    function computeSeries(samples, key, mode, maxGapMs) {
        var out = [];
        var gapLimit = maxGapMs || estimateGapMs(samples);
        for (var i = 0; i < samples.length; i++) {
            var cur = samples[i];
            var curVal = cur && cur.d ? cur.d[key] : null;
            if (mode === "rate") {
                if (i === 0) {
                    out.push({ t: cur.t, v: null, gap: true });
                    continue;
                }
                var prev = samples[i - 1];
                var dtMs = cur.t - prev.t;
                var prevVal = prev && prev.d ? prev.d[key] : null;
                if (dtMs <= 0 || dtMs > gapLimit || typeof curVal !== "number" || typeof prevVal !== "number" || curVal < prevVal) {
                    out.push({ t: cur.t, v: null, gap: true });
                } else {
                    out.push({ t: cur.t, v: (curVal - prevVal) / (dtMs / 1000), gap: false });
                }
            } else {
                var isGap = i > 0 && (cur.t - samples[i - 1].t > gapLimit);
                out.push({ t: cur.t, v: typeof curVal === "number" ? curVal : null, gap: isGap });
            }
        }
        return out;
    }

    function niceMax(rawMax, kind) {
        if (!Number.isFinite(rawMax) || rawMax <= 0) {
            if (kind === "bytes" || kind === "bytesRate") return 1024;
            if (kind === "us") return 100;
            if (kind === "ms") return 10;
            return 10;
        }
        if (kind === "bytes" || kind === "bytesRate") {
            var unit = 1;
            while (rawMax / unit >= 1024 && unit < 1024 * 1024 * 1024) unit *= 1024;
            var scaled = rawMax / unit;
            var steps = [1, 2, 4, 8, 10, 16, 25, 50, 100, 200, 256, 512, 1024];
            for (var i = 0; i < steps.length; i++) {
                if (steps[i] >= scaled * 1.1) return steps[i] * unit;
            }
            return Math.ceil(scaled * 1.15) * unit;
        }
        var exp = Math.pow(10, Math.floor(Math.log10(rawMax)));
        var norm = rawMax / exp;
        var nice = norm <= 1 ? 1 : norm <= 2 ? 2 : norm <= 2.5 ? 2.5 : norm <= 5 ? 5 : 10;
        var result = nice * exp;
        if (result < rawMax * 1.08) {
            nice = nice === 1 ? 2 : nice === 2 ? 2.5 : nice === 2.5 ? 5 : nice === 5 ? 10 : 20;
            result = nice * exp;
        }
        return result;
    }

    function formatBytes(n) {
        if (n == null || !Number.isFinite(n)) return "—";
        if (n < 1024) return Math.round(n) + " B";
        if (n < 1024 * 1024) return (n / 1024).toFixed(n < 10240 ? 1 : 0) + " kB";
        if (n < 1024 * 1024 * 1024) return (n / (1024 * 1024)).toFixed(n < 10 * 1024 * 1024 ? 2 : 1) + " MB";
        return (n / (1024 * 1024 * 1024)).toFixed(2) + " GB";
    }

    function formatBytesRate(n) {
        if (n == null || !Number.isFinite(n)) return "—";
        return formatBytes(n) + "/s";
    }

    function formatRate(n) {
        if (n == null || !Number.isFinite(n)) return "—";
        if (n === 0) return "0/s";
        if (n < 10) return n.toFixed(1).replace(/\.0$/, "") + "/s";
        if (n < 1000) return Math.round(n) + "/s";
        if (n < 1e6) return (n / 1000).toFixed(1).replace(/\.0$/, "") + "k/s";
        return (n / 1e6).toFixed(2) + "M/s";
    }

    function formatCount(n) {
        if (n == null || !Number.isFinite(n)) return "—";
        if (n < 1000) return String(Math.round(n));
        if (n < 1e6) return (n / 1000).toFixed(1).replace(/\.0$/, "") + "k";
        return (n / 1e6).toFixed(2) + "M";
    }

    function formatDurationUs(us) {
        if (us == null || !Number.isFinite(us)) return "—";
        if (us < 1000) return Math.round(us) + " µs";
        if (us < 1e6) return (us / 1000).toFixed(us < 10000 ? 2 : 1) + " ms";
        return (us / 1e6).toFixed(2) + " s";
    }

    function formatDurationMs(ms) {
        if (ms == null || !Number.isFinite(ms)) return "—";
        if (ms < 1000) return Math.round(ms) + " ms";
        return (ms / 1000).toFixed(2) + " s";
    }

    function formatTime(ts) {
        var d = new Date(ts);
        return String(d.getHours()).padStart(2, "0") + ":" +
            String(d.getMinutes()).padStart(2, "0") + ":" +
            String(d.getSeconds()).padStart(2, "0");
    }

    function formatSpan(ms) {
        var sec = Math.max(0, Math.round(ms / 1000));
        if (sec < 60) return sec + "s";
        var h = Math.floor(sec / 3600);
        var m = Math.floor((sec % 3600) / 60);
        var s = sec % 60;
        if (h > 0) return h + "h " + String(m).padStart(2, "0") + "m";
        return m + "m" + (s ? " " + String(s).padStart(2, "0") + "s" : "");
    }

    function latestVal(samples, key) {
        for (var i = samples.length - 1; i >= 0; i--) {
            var v = samples[i] && samples[i].d ? samples[i].d[key] : null;
            if (typeof v === "number" && Number.isFinite(v)) return v;
        }
        return null;
    }

    var FORMATTERS = {
        rate: formatRate,
        count: formatCount,
        bytes: formatBytes,
        bytesRate: formatBytesRate,
        us: formatDurationUs,
        ms: formatDurationMs
    };

    var api = {
        parseHistory: parseHistory,
        estimateGapMs: estimateGapMs,
        computeSeries: computeSeries,
        niceMax: niceMax,
        formatBytes: formatBytes,
        formatRate: formatRate,
        formatCount: formatCount,
        formatDurationUs: formatDurationUs,
        formatDurationMs: formatDurationMs
    };

    if (typeof module !== "undefined" && module.exports) {
        module.exports = api;
        return;
    }
    root.ConsoleMonitoring = api;

    // --- DOM & Controller ---

    var section = document.getElementById("monitoring");
    if (!section) return;

    var kpisEl = document.getElementById("monitoring-kpis");
    var chartsEl = document.getElementById("monitoring-charts");
    var countersEl = document.getElementById("monitoring-counters");
    var subtitleEl = document.getElementById("monitoring-subtitle");
    var errorEl = document.getElementById("monitoring-error");
    var livePill = document.getElementById("monitoring-live-pill");
    var liveLabel = document.getElementById("monitoring-live-label");
    var intervalSelect = document.getElementById("monitoring-interval");
    var pauseBtn = document.getElementById("monitoring-pause-btn");
    var refreshBtn = document.getElementById("monitoring-refresh-btn");
    var subtabs = Array.from(section.querySelectorAll(".monitoring-subtab"));

    var GROUPS = {
        rqlite: {
            kpis: function (samples, meta) {
                var applied = latestVal(samples, "raft_applied");
                var commit = latestVal(samples, "raft_commit");
                var q = latestVal(samples, "http_queries");
                var e = latestVal(samples, "http_executions");
                var r = latestVal(samples, "http_requests");
                var queued = latestVal(samples, "http_queued");
                var totalSql = q !== null && e !== null && r !== null ? q + e + r : null;
                var snaps = latestVal(samples, "snapshots");
                var snapsFull = latestVal(samples, "snapshots_full");
                var snapsInc = latestVal(samples, "snapshots_inc");
                return [
                    {
                        label: "Raft State",
                        value: meta.raftRole || "—",
                        sub: meta.raftTerm !== "" ? "Term " + meta.raftTerm : "Waiting for raft metrics"
                    },
                    {
                        label: "Applied Index",
                        value: applied !== null ? applied.toLocaleString() : "—",
                        sub: commit !== null ? "Commit " + commit.toLocaleString() : "—"
                    },
                    {
                        label: "SQL HTTP Requests",
                        value: totalSql !== null ? totalSql.toLocaleString() : "—",
                        sub: queued !== null ? queued.toLocaleString() + " queued writes" : "—"
                    },
                    {
                        label: "Snapshots",
                        value: snaps !== null ? snaps.toLocaleString() : "—",
                        sub: snapsFull !== null && snapsInc !== null ? snapsFull + " full · " + snapsInc + " incremental" : "—"
                    }
                ];
            },
            charts: [
                {
                    id: "rqlite-http-rate",
                    title: "HTTP API Throughput",
                    desc: "Incoming requests per second across SQL endpoints",
                    kind: "rate",
                    series: [
                        { key: "http_queries", label: "Queries", mode: "rate", color: "var(--chart-blue)" },
                        { key: "http_executions", label: "Executions", mode: "rate", color: "var(--chart-green)" },
                        { key: "http_requests", label: "Unified", mode: "rate", color: "var(--chart-amber)" }
                    ]
                },
                {
                    id: "rqlite-stmt-rate",
                    title: "SQL Statements Rate",
                    desc: "Statements received per second (including bulk & queued)",
                    kind: "rate",
                    series: [
                        { key: "stmts_query", label: "Query stmts", mode: "rate", color: "var(--chart-blue)" },
                        { key: "stmts_exec", label: "Execute stmts", mode: "rate", color: "var(--chart-green)" },
                        { key: "stmts_req", label: "Unified stmts", mode: "rate", color: "var(--chart-sky)" }
                    ]
                },
                {
                    id: "rqlite-raft-rate",
                    title: "Raft Applied Rate",
                    desc: "Raft log entries applied to SQLite per second",
                    kind: "rate",
                    series: [
                        { key: "raft_applied", label: "Applied/s", mode: "rate", color: "var(--chart-blue)" }
                    ]
                },
                {
                    id: "rqlite-fsm-latency",
                    title: "FSM Apply Duration",
                    desc: "Time spent applying the most recent Raft FSM entry",
                    kind: "us",
                    series: [
                        { key: "fsm_apply_us", label: "FSM apply", mode: "gauge", color: "var(--chart-blue)" }
                    ]
                }
            ],
            counters: function (samples) {
                var authFail = latestVal(samples, "auth_fail");
                var noLeader = latestVal(samples, "leader_not_found");
                var queuedFail = latestVal(samples, "queued_fail");
                var verifyFail = latestVal(samples, "verify_leader_fail");
                return [
                    { label: "Auth failures", value: authFail !== null ? authFail.toLocaleString() : "0", alert: authFail > 0 },
                    { label: "Leader not found", value: noLeader !== null ? noLeader.toLocaleString() : "0", alert: noLeader > 0 },
                    { label: "Queued write failures", value: queuedFail !== null ? queuedFail.toLocaleString() : "0", alert: queuedFail > 0 },
                    { label: "Verify leader failures", value: verifyFail !== null ? verifyFail.toLocaleString() : "0", alert: verifyFail > 0 }
                ];
            }
        },
        sqlite: {
            kpis: function (samples) {
                var q = latestVal(samples, "db_queries");
                var qTx = latestVal(samples, "db_query_txns");
                var e = latestVal(samples, "db_executions");
                var eTx = latestVal(samples, "db_exec_txns");
                var cp = latestVal(samples, "checkpoints");
                var trunc = latestVal(samples, "wal_truncated");
                var compactSz = latestVal(samples, "compacted_wal_size");
                var preSz = latestVal(samples, "precompact_wal_size");
                var openMs = latestVal(samples, "open_duration_ms");
                return [
                    {
                        label: "Total DB Queries",
                        value: q !== null ? q.toLocaleString() : "—",
                        sub: qTx !== null ? qTx.toLocaleString() + " transactions" : "—"
                    },
                    {
                        label: "Total DB Executions",
                        value: e !== null ? e.toLocaleString() : "—",
                        sub: eTx !== null ? eTx.toLocaleString() + " transactions" : "—"
                    },
                    {
                        label: "Checkpoints",
                        value: cp !== null ? cp.toLocaleString() : "—",
                        sub: trunc !== null ? trunc.toLocaleString() + " WAL truncated" : "—"
                    },
                    {
                        label: "Compacted WAL",
                        value: compactSz !== null ? formatBytes(compactSz) : "—",
                        sub: preSz > 0 ? "Pre-compact " + formatBytes(preSz) : (openMs !== null ? "DB open " + formatDurationMs(openMs) : "—")
                    }
                ];
            },
            charts: [
                {
                    id: "sqlite-ops",
                    title: "SQLite Operations Rate",
                    desc: "Engine-level queries, executions, unified requests, and SQL errors/s",
                    kind: "rate",
                    series: [
                        { key: "db_queries", label: "Queries", mode: "rate", color: "var(--chart-blue)" },
                        { key: "db_executions", label: "Executions", mode: "rate", color: "var(--chart-green)" },
                        { key: "db_requests", label: "Unified", mode: "rate", color: "var(--chart-amber)" },
                        { key: "db_errors", label: "Errors", mode: "rate", color: "var(--chart-red)" }
                    ]
                },
                {
                    id: "sqlite-txns",
                    title: "SQLite Transactions Rate",
                    desc: "Explicit transactions requested per second",
                    kind: "rate",
                    series: [
                        { key: "db_exec_txns", label: "Execute txns", mode: "rate", color: "var(--chart-green)" },
                        { key: "db_query_txns", label: "Query txns", mode: "rate", color: "var(--chart-blue)" },
                        { key: "db_req_txns", label: "Unified txns", mode: "rate", color: "var(--chart-sky)" }
                    ]
                },
                {
                    id: "sqlite-checkpoint",
                    title: "Checkpoint & WAL Compaction",
                    desc: "Last observed checkpoint and WAL compaction durations",
                    kind: "ms",
                    series: [
                        { key: "checkpoint_ms", label: "Checkpoint", mode: "gauge", color: "var(--chart-blue)" },
                        { key: "wal_compact_ms", label: "WAL compact", mode: "gauge", color: "var(--chart-green)" }
                    ]
                },
                {
                    id: "sqlite-wal-sizes",
                    title: "WAL Compaction Size",
                    desc: "Source WAL size before compaction vs. compacted WAL bytes written",
                    kind: "bytes",
                    series: [
                        { key: "precompact_wal_size", label: "Pre-compact WAL", mode: "gauge", color: "var(--chart-amber)" },
                        { key: "compacted_wal_size", label: "Compacted WAL", mode: "gauge", color: "var(--chart-blue)" }
                    ]
                }
            ],
            counters: function (samples) {
                var moves = latestVal(samples, "checkpointed_moves");
                var preupdates = latestVal(samples, "preupdates");
                var dbErr = latestVal(samples, "db_errors");
                var cpErr = latestVal(samples, "checkpoint_err");
                return [
                    { label: "Checkpointed frames", value: moves !== null ? moves.toLocaleString() : "0", alert: false },
                    { label: "CDC preupdate hooks", value: preupdates !== null ? preupdates.toLocaleString() : "0", alert: false },
                    { label: "SQL errors", value: dbErr !== null ? dbErr.toLocaleString() : "0", alert: dbErr > 0 },
                    { label: "Checkpoint errors", value: cpErr !== null ? cpErr.toLocaleString() : "0", alert: cpErr > 0 }
                ];
            }
        },
        runtime: {
            kpis: function (samples) {
                var heap = latestVal(samples, "heap_alloc");
                var nextGc = latestVal(samples, "next_gc");
                var sys = latestVal(samples, "sys_bytes");
                var rel = latestVal(samples, "heap_released");
                var goroutines = latestVal(samples, "goroutines");
                var cpus = latestVal(samples, "num_cpu");
                var procs = latestVal(samples, "gomaxprocs");
                var gc = latestVal(samples, "num_gc");
                var totalAlloc = latestVal(samples, "total_alloc");
                return [
                    {
                        label: "Heap Alloc",
                        value: heap !== null ? formatBytes(heap) : "—",
                        sub: nextGc !== null ? "Next GC " + formatBytes(nextGc) : "—"
                    },
                    {
                        label: "Total OS Memory (Sys)",
                        value: sys !== null ? formatBytes(sys) : "—",
                        sub: rel !== null ? "Released " + formatBytes(rel) : "—"
                    },
                    {
                        label: "Goroutines",
                        value: goroutines !== null ? goroutines.toLocaleString() : "—",
                        sub: cpus !== null && procs !== null ? cpus + " CPUs · GOMAXPROCS " + procs : "—"
                    },
                    {
                        label: "GC Cycles",
                        value: gc !== null ? gc.toLocaleString() : "—",
                        sub: totalAlloc !== null ? "Total alloc " + formatBytes(totalAlloc) : "—"
                    }
                ];
            },
            charts: [
                {
                    id: "go-memory",
                    title: "Go Memory",
                    desc: "Heap allocated, heap released to OS, and total OS memory reserved",
                    kind: "bytes",
                    series: [
                        { key: "heap_alloc", label: "Heap alloc", mode: "gauge", color: "var(--chart-blue)" },
                        { key: "heap_released", label: "Heap released", mode: "gauge", color: "var(--chart-green)" },
                        { key: "sys_bytes", label: "Total sys", mode: "gauge", color: "var(--chart-slate)" }
                    ]
                },
                {
                    id: "go-goroutines",
                    title: "Goroutines",
                    desc: "Active Go goroutines in this rqlited process",
                    kind: "count",
                    series: [
                        { key: "goroutines", label: "Goroutines", mode: "gauge", color: "var(--chart-blue)" }
                    ]
                },
                {
                    id: "go-alloc-rate",
                    title: "Memory Allocation Rate",
                    desc: "Cumulative heap bytes allocated per second",
                    kind: "bytesRate",
                    series: [
                        { key: "total_alloc", label: "Alloc rate", mode: "rate", color: "var(--chart-green)" }
                    ]
                },
                {
                    id: "go-heap-objects",
                    title: "Live Heap Objects",
                    desc: "Number of live allocated objects on the Go heap",
                    kind: "count",
                    series: [
                        { key: "heap_objects", label: "Heap objects", mode: "gauge", color: "var(--chart-amber)" }
                    ]
                }
            ],
            counters: function (samples) {
                var totalAlloc = latestVal(samples, "total_alloc");
                var stackInuse = latestVal(samples, "stack_inuse");
                var released = latestVal(samples, "heap_released");
                var nextGc = latestVal(samples, "next_gc");
                return [
                    { label: "Total allocated", value: totalAlloc !== null ? formatBytes(totalAlloc) : "—", alert: false },
                    { label: "Stack in-use", value: stackInuse !== null ? formatBytes(stackInuse) : "—", alert: false },
                    { label: "Heap released", value: released !== null ? formatBytes(released) : "—", alert: false },
                    { label: "Next GC target", value: nextGc !== null ? formatBytes(nextGc) : "—", alert: false }
                ];
            }
        }
    };

    var state = {
        group: "rqlite",
        intervalMs: 10000,
        paused: false,
        busy: false,
        timer: null,
        hasError: false,
        loadedOnce: false,
        samples: [],
        meta: {
            nodeId: "",
            serverTime: NaN,
            raftRole: "",
            raftTerm: ""
        }
    };

    function escapeHTML(str) {
        return String(str == null ? "" : str).replace(/[&<>"']/g, function (c) {
            return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c];
        });
    }

    function loadPrefs() {
        try {
            var raw = JSON.parse(localStorage.getItem(PREFS_KEY));
            if (raw && typeof raw === "object") {
                if (raw.group && GROUPS[raw.group]) state.group = raw.group;
                if ([5000, 10000, 30000].indexOf(raw.intervalMs) !== -1) state.intervalMs = raw.intervalMs;
            }
        } catch (_) { /* ignore */ }
        intervalSelect.value = String(state.intervalMs);
        updateSubtabButtons();
    }

    function savePrefs() {
        try {
            localStorage.setItem(PREFS_KEY, JSON.stringify({
                group: state.group,
                intervalMs: state.intervalMs
            }));
        } catch (_) { /* ignore */ }
    }

    function updateSubtabButtons() {
        subtabs.forEach(function (btn) {
            var selected = btn.getAttribute("data-mon-group") === state.group;
            btn.classList.toggle("active", selected);
            btn.setAttribute("aria-selected", selected ? "true" : "false");
        });
    }

    function updateHeaderStatus() {
        var n = state.samples.length;
        var nodeLabel = state.meta.nodeId ? "Node " + state.meta.nodeId : "This node";
        if (n >= 2) {
            var span = formatSpan(state.samples[n - 1].t - state.samples[0].t);
            subtitleEl.textContent = nodeLabel + " · " + n + " samples (" + span + ") · Updated " + formatTime(state.samples[n - 1].t);
        } else if (n === 1) {
            subtitleEl.textContent = nodeLabel + " · 1 sample in buffer — waiting for next server sample to calculate rates…";
        } else if (state.loadedOnce) {
            subtitleEl.textContent = nodeLabel + " · No samples recorded in /metrics/history yet.";
        } else {
            subtitleEl.textContent = "Loading metrics history from this node…";
        }

        livePill.className = "monitoring-live-pill " +
            (state.hasError ? "is-error" : state.paused ? "is-paused" : "is-live");
        liveLabel.textContent = state.hasError ? "Error" : state.paused ? "Paused" : "Live";
        pauseBtn.textContent = state.paused ? "Resume" : "Pause";
    }

    function buildChartCard(chartDef, samples, maxGapMs) {
        var fmt = FORMATTERS[chartDef.kind] || formatCount;
        var computed = chartDef.series.map(function (s) {
            return {
                def: s,
                points: computeSeries(samples, s.key, s.mode, maxGapMs)
            };
        });

        var allValues = [];
        computed.forEach(function (series) {
            series.points.forEach(function (pt) {
                if (typeof pt.v === "number" && Number.isFinite(pt.v)) allValues.push(pt.v);
            });
        });

        var primaryPts = computed[0].points;
        var primaryVals = primaryPts.filter(function (p) { return typeof p.v === "number"; }).map(function (p) { return p.v; });
        var latestPrimary = primaryVals.length ? primaryVals[primaryVals.length - 1] : null;
        var maxPrimary = primaryVals.length ? Math.max.apply(null, primaryVals) : null;
        var avgPrimary = primaryVals.length ? primaryVals.reduce(function (a, b) { return a + b; }, 0) / primaryVals.length : null;

        // If multi-series rate chart, show summed latest rate and peak of summed total rate
        var headlineValue = latestPrimary;
        var multiRatePeak = null;
        if (chartDef.series.length > 1 && chartDef.kind === "rate" && samples.length) {
            var totals = [];
            for (var ti = 0; ti < samples.length; ti++) {
                var tSum = 0;
                var tAny = false;
                computed.forEach(function (s) {
                    var v = s.points[ti] && s.points[ti].v;
                    if (typeof v === "number") { tSum += v; tAny = true; }
                });
                if (tAny) totals.push(tSum);
            }
            if (totals.length) {
                headlineValue = totals[totals.length - 1];
                multiRatePeak = Math.max.apply(null, totals);
            } else {
                headlineValue = null;
            }
        }

        var card = document.createElement("div");
        card.className = "mon-chart-card";

        var header = document.createElement("div");
        header.className = "mon-chart-header";
        var statsText = "";
        if (chartDef.series.length === 1 && maxPrimary !== null) {
            statsText = "Peak " + fmt(maxPrimary) + " · Avg " + fmt(avgPrimary);
        } else if (multiRatePeak !== null) {
            statsText = "Peak total " + fmt(multiRatePeak);
        } else if (allValues.length) {
            statsText = "Peak " + fmt(Math.max.apply(null, allValues));
        } else {
            statsText = "Waiting for samples";
        }
        header.innerHTML =
            '<div><div class="mon-chart-title">' + escapeHTML(chartDef.title) + '</div>' +
            '<div class="mon-chart-desc">' + escapeHTML(chartDef.desc) + '</div></div>' +
            '<div class="mon-chart-readout">' +
            '<div class="mon-chart-current">' + escapeHTML(headlineValue !== null ? fmt(headlineValue) : "—") + '</div>' +
            '<div class="mon-chart-stats">' + escapeHTML(statsText) + '</div>' +
            '</div>';
        card.appendChild(header);

        var stage = document.createElement("div");
        stage.className = "mon-chart-stage";

        var W = 500;
        var H = 160;
        var pad = { top: 10, right: 12, bottom: 22, left: 54 };
        var plotW = W - pad.left - pad.right;
        var plotH = H - pad.top - pad.bottom;

        var svg = document.createElementNS(SVG_NS, "svg");
        svg.setAttribute("class", "mon-svg");
        svg.setAttribute("viewBox", "0 0 " + W + " " + H);
        svg.setAttribute("role", "img");
        svg.setAttribute("aria-label", chartDef.title + " time-series chart");

        var rawMax = allValues.length ? Math.max.apply(null, allValues) : 0;
        var yMax = niceMax(rawMax, chartDef.kind);

        // Defs for subtle area gradient on primary series
        var gradId = "grad-" + chartDef.id;
        var defs = document.createElementNS(SVG_NS, "defs");
        var grad = document.createElementNS(SVG_NS, "linearGradient");
        grad.setAttribute("id", gradId);
        grad.setAttribute("x1", "0");
        grad.setAttribute("y1", "0");
        grad.setAttribute("x2", "0");
        grad.setAttribute("y2", "1");
        var stop1 = document.createElementNS(SVG_NS, "stop");
        stop1.setAttribute("offset", "0%");
        stop1.style.stopColor = chartDef.series[0].color;
        stop1.setAttribute("stop-opacity", chartDef.series.length === 1 ? "0.22" : "0.10");
        var stop2 = document.createElementNS(SVG_NS, "stop");
        stop2.setAttribute("offset", "100%");
        stop2.style.stopColor = chartDef.series[0].color;
        stop2.setAttribute("stop-opacity", "0.0");
        grad.appendChild(stop1);
        grad.appendChild(stop2);
        defs.appendChild(grad);
        svg.appendChild(defs);

        // Horizontal gridlines & Y labels (0, 50%, 100%)
        [0, 0.5, 1].forEach(function (frac) {
            var y = pad.top + plotH * (1 - frac);
            var line = document.createElementNS(SVG_NS, "line");
            line.setAttribute("x1", pad.left);
            line.setAttribute("x2", pad.left + plotW);
            line.setAttribute("y1", y.toFixed(1));
            line.setAttribute("y2", y.toFixed(1));
            line.setAttribute("class", frac === 0 ? "mon-axis-base" : "mon-grid-line");
            svg.appendChild(line);

            var lbl = document.createElementNS(SVG_NS, "text");
            lbl.setAttribute("x", pad.left - 7);
            lbl.setAttribute("y", (y + 3.5).toFixed(1));
            lbl.setAttribute("text-anchor", "end");
            lbl.setAttribute("class", "mon-axis-label");
            lbl.textContent = fmt(yMax * frac);
            svg.appendChild(lbl);
        });

        var hasPlottable = allValues.length > 0 && samples.length >= 1;
        var firstIdx = 0;
        var allRate = chartDef.series.every(function (s) { return s.mode === "rate"; });
        if (allRate && samples.length > 1) {
            for (var fi = 0; fi < samples.length; fi++) {
                if (computed.some(function (s) { return typeof s.points[fi].v === "number"; })) {
                    firstIdx = fi;
                    break;
                }
            }
        }
        var tMin = samples.length ? samples[firstIdx].t : 0;
        var tMax = samples.length ? samples[samples.length - 1].t : 0;
        var tSpan = Math.max(1, tMax - tMin);
        var visibleCount = samples.length - firstIdx;

        function xForIndex(i) {
            if (visibleCount <= 1) return pad.left + plotW;
            if (tMax > tMin) return pad.left + ((samples[i].t - tMin) / tSpan) * plotW;
            return pad.left + ((i - firstIdx) / (visibleCount - 1)) * plotW;
        }

        function yForValue(v) {
            var clamped = Math.max(0, Math.min(yMax, v));
            return pad.top + plotH * (1 - clamped / yMax);
        }

        if (!hasPlottable) {
            var emptyText = document.createElementNS(SVG_NS, "text");
            emptyText.setAttribute("x", pad.left + plotW / 2);
            emptyText.setAttribute("y", pad.top + plotH / 2 + 4);
            emptyText.setAttribute("class", "mon-empty-msg");
            emptyText.textContent = samples.length === 1 ? "Waiting for next sample to calculate rate…" : "No data recorded yet";
            svg.appendChild(emptyText);
        } else {
            // X-axis time labels (start, middle, end)
            var xLabels = visibleCount <= 1
                ? [{ x: pad.left + plotW, anchor: "end", text: formatTime(tMax) }]
                : [
                    { x: pad.left, anchor: "start", text: formatTime(tMin) },
                    { x: pad.left + plotW / 2, anchor: "middle", text: formatTime(tMin + tSpan / 2) },
                    { x: pad.left + plotW, anchor: "end", text: formatTime(tMax) }
                ];
            xLabels.forEach(function (xl) {
                var txt = document.createElementNS(SVG_NS, "text");
                txt.setAttribute("x", xl.x.toFixed(1));
                txt.setAttribute("y", H - 5);
                txt.setAttribute("text-anchor", xl.anchor);
                txt.setAttribute("class", "mon-axis-label");
                txt.textContent = xl.text;
                svg.appendChild(txt);
            });

            // Draw each series path (splitting on gaps / nulls)
            computed.forEach(function (series, sIdx) {
                var segments = [];
                var curSeg = [];
                series.points.forEach(function (pt, i) {
                    if (i < firstIdx || typeof pt.v !== "number" || !Number.isFinite(pt.v)) {
                        if (curSeg.length) { segments.push(curSeg); curSeg = []; }
                        return;
                    }
                    if (pt.gap && curSeg.length) {
                        segments.push(curSeg);
                        curSeg = [];
                    }
                    curSeg.push({ x: xForIndex(i), y: yForValue(pt.v) });
                });
                if (curSeg.length) segments.push(curSeg);

                segments.forEach(function (seg) {
                    if (seg.length === 1) {
                        var dot = document.createElementNS(SVG_NS, "circle");
                        dot.setAttribute("cx", seg[0].x.toFixed(1));
                        dot.setAttribute("cy", seg[0].y.toFixed(1));
                        dot.setAttribute("r", "3");
                        dot.style.fill = series.def.color;
                        svg.appendChild(dot);
                        return;
                    }
                    var d = seg.map(function (p, k) {
                        return (k === 0 ? "M" : "L") + p.x.toFixed(1) + " " + p.y.toFixed(1);
                    }).join(" ");

                    if (sIdx === 0) {
                        var baseY = (pad.top + plotH).toFixed(1);
                        var areaPath = document.createElementNS(SVG_NS, "path");
                        areaPath.setAttribute("d", d + " L" + seg[seg.length - 1].x.toFixed(1) + " " + baseY +
                            " L" + seg[0].x.toFixed(1) + " " + baseY + " Z");
                        areaPath.setAttribute("class", "mon-area");
                        areaPath.setAttribute("fill", "url(#" + gradId + ")");
                        svg.appendChild(areaPath);
                    }

                    var path = document.createElementNS(SVG_NS, "path");
                    path.setAttribute("d", d);
                    path.setAttribute("class", "mon-line");
                    path.style.stroke = series.def.color;
                    svg.appendChild(path);
                });
            });

            // Hover crosshair & dots
            var crosshair = document.createElementNS(SVG_NS, "line");
            crosshair.setAttribute("class", "mon-crosshair");
            crosshair.setAttribute("y1", pad.top);
            crosshair.setAttribute("y2", pad.top + plotH);
            crosshair.style.display = "none";
            svg.appendChild(crosshair);

            var hoverDots = computed.map(function (series) {
                var c = document.createElementNS(SVG_NS, "circle");
                c.setAttribute("class", "mon-hover-dot");
                c.setAttribute("r", "3.8");
                c.style.fill = series.def.color;
                c.style.display = "none";
                svg.appendChild(c);
                return c;
            });

            var tooltip = document.createElement("div");
            tooltip.className = "mon-tooltip";
            tooltip.hidden = true;
            stage.appendChild(tooltip);

            var hit = document.createElementNS(SVG_NS, "rect");
            hit.setAttribute("x", pad.left);
            hit.setAttribute("y", pad.top);
            hit.setAttribute("width", plotW);
            hit.setAttribute("height", plotH);
            hit.setAttribute("class", "mon-hover-layer");
            svg.appendChild(hit);

            hit.addEventListener("mousemove", function (event) {
                var rect = svg.getBoundingClientRect();
                if (!rect.width) return;
                var svgX = ((event.clientX - rect.left) / rect.width) * W;
                var bestIdx = firstIdx;
                var bestDist = Infinity;
                for (var i = firstIdx; i < samples.length; i++) {
                    var dist = Math.abs(xForIndex(i) - svgX);
                    if (dist < bestDist) { bestDist = dist; bestIdx = i; }
                }
                var xPos = xForIndex(bestIdx);
                crosshair.setAttribute("x1", xPos.toFixed(1));
                crosshair.setAttribute("x2", xPos.toFixed(1));
                crosshair.style.display = "";

                var rowsHtml = '<div class="mon-tooltip-time">' + escapeHTML(formatTime(samples[bestIdx].t)) + '</div>';
                computed.forEach(function (series, sIdx) {
                    var pt = series.points[bestIdx];
                    var val = pt && typeof pt.v === "number" ? pt.v : null;
                    if (val !== null) {
                        hoverDots[sIdx].setAttribute("cx", xPos.toFixed(1));
                        hoverDots[sIdx].setAttribute("cy", yForValue(val).toFixed(1));
                        hoverDots[sIdx].style.display = "";
                    } else {
                        hoverDots[sIdx].style.display = "none";
                    }
                    rowsHtml += '<div class="mon-tooltip-row">' +
                        '<span class="mon-tooltip-series"><i class="mon-swatch" style="background:' + series.def.color + '"></i>' + escapeHTML(series.def.label) + '</span>' +
                        '<span class="mon-tooltip-val">' + escapeHTML(val !== null ? fmt(val) : "—") + '</span>' +
                        '</div>';
                });
                tooltip.innerHTML = rowsHtml;
                tooltip.hidden = false;

                var fracX = (xPos - pad.left) / plotW;
                if (fracX > 0.58) {
                    tooltip.style.left = "1rem";
                    tooltip.style.right = "auto";
                } else {
                    tooltip.style.left = "auto";
                    tooltip.style.right = "1rem";
                }
            });

            hit.addEventListener("mouseleave", function () {
                crosshair.style.display = "none";
                hoverDots.forEach(function (dot) { dot.style.display = "none"; });
                tooltip.hidden = true;
            });
        }

        stage.insertBefore(svg, stage.firstChild);
        card.appendChild(stage);

        // Legend strip with latest per-series values
        var legend = document.createElement("div");
        legend.className = "mon-chart-legend";
        legend.innerHTML = computed.map(function (series) {
            var val = null;
            for (var j = series.points.length - 1; j >= 0; j--) {
                if (typeof series.points[j].v === "number") { val = series.points[j].v; break; }
            }
            return '<span class="mon-legend-item">' +
                '<i class="mon-swatch" style="background:' + series.def.color + '" aria-hidden="true"></i>' +
                '<span>' + escapeHTML(series.def.label) + '</span>' +
                '<span class="mon-legend-val">' + escapeHTML(val !== null ? fmt(val) : "—") + '</span>' +
                '</span>';
        }).join("");
        card.appendChild(legend);

        return card;
    }

    function render() {
        updateHeaderStatus();
        var groupDef = GROUPS[state.group] || GROUPS.rqlite;
        var maxGapMs = estimateGapMs(state.samples);

        // KPI strip
        var kpis = groupDef.kpis(state.samples, state.meta);
        kpisEl.innerHTML = kpis.map(function (k) {
            return '<div class="mon-kpi">' +
                '<div class="mon-kpi-label">' + escapeHTML(k.label) + '</div>' +
                '<div class="mon-kpi-value">' + escapeHTML(k.value) + '</div>' +
                '<div class="mon-kpi-sub">' + escapeHTML(k.sub) + '</div>' +
                '</div>';
        }).join("");

        // Charts
        var frag = document.createDocumentFragment();
        groupDef.charts.forEach(function (chartDef) {
            frag.appendChild(buildChartCard(chartDef, state.samples, maxGapMs));
        });
        chartsEl.replaceChildren(frag);

        // Secondary counters strip
        var counters = groupDef.counters(state.samples);
        countersEl.innerHTML = counters.map(function (c) {
            return '<div class="mon-counter' + (c.alert ? ' is-alert' : '') + '">' +
                '<span class="mon-counter-label">' + escapeHTML(c.label) + '</span>' +
                '<span class="mon-counter-val">' + escapeHTML(String(c.value)) + '</span>' +
                '</div>';
        }).join("");
    }

    function isActive() {
        return section.classList.contains("active") && !document.hidden;
    }

    function schedule() {
        clearTimeout(state.timer);
        if (isActive() && !state.paused && !state.busy) {
            state.timer = setTimeout(function () { poll(false); }, state.intervalMs);
        }
    }

    function poll(force) {
        if (state.busy || (!force && (!isActive() || state.paused))) return;
        state.busy = true;
        clearTimeout(state.timer);
        if (refreshBtn) {
            refreshBtn.disabled = true;
            refreshBtn.textContent = "Refreshing…";
        }
        var controller = new AbortController();
        var timeout = setTimeout(function () { controller.abort(); }, 8000);
        fetch("/metrics/history", { signal: controller.signal }).then(function (resp) {
            if (!resp.ok) throw new Error("HTTP " + resp.status + " from /metrics/history");
            return resp.json();
        }).then(function (payload) {
            var parsed = parseHistory(payload);
            state.samples = parsed.samples;
            state.meta = parsed.meta;
            state.loadedOnce = true;
            state.hasError = false;
            errorEl.hidden = true;
            if (section.classList.contains("active")) render();
        }).catch(function (err) {
            state.hasError = true;
            errorEl.textContent = "Unable to load /metrics/history: " +
                (err.name === "AbortError" ? "request timed out" : err.message);
            errorEl.hidden = false;
            if (section.classList.contains("active")) updateHeaderStatus();
        }).finally(function () {
            clearTimeout(timeout);
            state.busy = false;
            if (refreshBtn) {
                refreshBtn.disabled = false;
                refreshBtn.textContent = "Refresh";
            }
            schedule();
        });
    }

    function visibilityChanged() {
        if (isActive()) {
            render();
            if (!state.paused) poll(false);
        } else {
            clearTimeout(state.timer);
        }
    }

    subtabs.forEach(function (btn) {
        btn.addEventListener("click", function () {
            var next = btn.getAttribute("data-mon-group");
            if (!GROUPS[next] || next === state.group) return;
            state.group = next;
            updateSubtabButtons();
            savePrefs();
            render();
        });
    });

    intervalSelect.addEventListener("change", function () {
        var val = parseInt(intervalSelect.value, 10);
        if ([5000, 10000, 30000].indexOf(val) === -1) return;
        state.intervalMs = val;
        savePrefs();
        schedule();
    });

    pauseBtn.addEventListener("click", function () {
        state.paused = !state.paused;
        updateHeaderStatus();
        if (state.paused) {
            clearTimeout(state.timer);
        } else {
            poll(false);
        }
    });

    if (refreshBtn) {
        refreshBtn.addEventListener("click", function () {
            poll(true);
        });
    }

    document.addEventListener("rqlite:tab-change", visibilityChanged);
    document.addEventListener("visibilitychange", visibilityChanged);

    loadPrefs();
    visibilityChanged();
})(typeof window !== "undefined" ? window : this);
