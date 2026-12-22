// Run with: node http/console/tests/monitoring.test.js
"use strict";
const assert = require("node:assert/strict");
const fs = require("node:fs");
const test = require("node:test");
const vm = require("node:vm");
const monitoring = require("../static/js/monitoring.js");

const endpoint = "/metrics/samples";
const time = seconds => new Date(Date.UTC(2026, 11, 22, 12, 0, seconds)).toISOString();
const sample = (seconds, values) => ({ timestamp: time(seconds), values });
const response = (seconds, ...values) => ({
    id: "1", start_time: time(-1), time: time(seconds), collection_interval: "10s", values
});

// Drive the real controller and inspect the rendered cards without a browser.
function element() {
    return {
        children: [], style: {}, events: {},
        classList: { contains: () => true },
        addEventListener(type, fn) { this.events[type] = fn; },
        querySelectorAll() { return []; },
        setAttribute() {},
        appendChild(child) { this.children.push(child); },
        insertBefore(child) { this.children.unshift(child); },
        replaceChildren(fragment) { this.children = fragment.children; }
    };
}

async function dashboard(initial, group = "rqlite") {
    const elements = new Map();
    function get(id) {
        if (!elements.has(id)) elements.set(id, element());
        return elements.get(id);
    }
    const requests = [];
    const timers = [];
    const replies = [initial];
    let now = 0;
    const tick = () => new Promise(resolve => setImmediate(resolve));
    vm.runInNewContext(fs.readFileSync(require.resolve("../static/js/monitoring.js"), "utf8"), {
        window: {}, AbortController,
        document: {
            ...element(), getElementById: get, createElement: element,
            createElementNS: element, createDocumentFragment: element
        },
        localStorage: { getItem: () => JSON.stringify({ group }) },
        performance: { now: () => now },
        setTimeout(fn, ms) { timers.push(ms); }, clearTimeout() {},
        async fetch(url) {
            requests.push(url);
            const body = replies.shift();
            return body ? { ok: true, json: async () => body } : { ok: false, status: 503 };
        }
    });
    await tick();
    return {
        get, requests, timers,
        advance(ms) { now += ms; },
        async refresh(...responses) {
            replies.push(...responses);
            get("monitoring-refresh-btn").events.click();
            await tick();
            assert.equal(replies.length, 0);
        },
        card(index) {
            const [header, , legend] = get("monitoring-charts").children[index].children;
            return { header: header.innerHTML, legend: legend.innerHTML };
        }
    };
}

test("restart with the same ID replaces history even when the incremental poll is empty", async () => {
    const ui = await dashboard(response(1, sample(0, { raft: { role: "Leader" } })));
    const restarted = { ...response(11), start_time: time(9) };
    const partial = { ...sample(10, {}), errors: { raft: "store not open" } };
    await ui.refresh(restarted, { ...restarted, values: [partial] });
    assert.deepEqual(ui.requests, [endpoint, monitoring.buildSamplesUrl(time(0)), endpoint]);
    assert.match(ui.get("monitoring-subtitle").textContent, /1 sample in buffer.*partial \(raft\)/);
    assert.doesNotMatch(ui.get("monitoring-kpis").innerHTML, /Leader/);
});

test("retry a failed rollback refresh and reconcile until future timestamps are past", async () => {
    const future = sample(30, { raft: { role: "Leader" } });
    const current = sample(0, { raft: { role: "Follower" } });
    const ui = await dashboard(response(31, future));
    await ui.refresh(response(1), null);
    assert.equal(ui.get("monitoring-error").hidden, false);
    await ui.refresh(response(11, current, future));
    assert.equal(ui.requests.at(-1), endpoint);
    assert.match(ui.get("monitoring-kpis").innerHTML, /Follower/);
    assert.doesNotMatch(ui.get("monitoring-kpis").innerHTML, /Leader/);
    await ui.refresh(response(21, current, sample(20, {}), future));
    assert.equal(ui.requests.at(-1), endpoint);
    assert.match(ui.get("monitoring-subtitle").textContent, /2 samples/);
    await ui.refresh(response(32, current, sample(20, {}), future));
    assert.equal(ui.requests.at(-1), endpoint);
    await ui.refresh(response(33));
    assert.equal(ui.requests.at(-1), monitoring.buildSamplesUrl(time(30)));
});

test("empty polls prune against server time but preserve the raw cursor across errors and expiry", async () => {
    const timestamp = "2026-12-22T13:00:00.123456789+01:00";
    const ui = await dashboard(response(1, { timestamp, values: { raft: { role: "Leader" } } }));
    await ui.refresh(null);
    assert.equal(ui.get("monitoring-error").hidden, false);
    await ui.refresh({ ...response(1800), time: "2026-12-22T12:30:00.123456789Z" });
    assert.equal(ui.get("monitoring-error").hidden, true);
    assert.match(ui.get("monitoring-kpis").innerHTML, /Leader/);
    await ui.refresh({ ...response(1800), time: "2026-12-22T12:30:00.123456790Z" });
    assert.match(ui.get("monitoring-subtitle").textContent, /No samples/);
    assert.doesNotMatch(ui.get("monitoring-kpis").innerHTML, /Leader/);
    await ui.refresh(response(1811, sample(1810, {})));
    assert.deepEqual(ui.requests.slice(1), Array(4).fill(endpoint + "?since=" + encodeURIComponent(timestamp)));
});

test("missing namespaces and resets clear current values but retain historical peaks", async () => {
    const reading = n => sample(n, {
        raft: { role: "Leader", applied_index: n }, store: { fsm_apply_duration_us: 17 },
        http: { queries: n, executions: n, requests: 0, auth_fail: 7 }
    });
    const ui = await dashboard(response(11, reading(0), reading(10)));
    assert.match(ui.card(0).header, /mon-chart-current">2\/s/);
    const partial = sample(20, { http: { queries: 110, executions: 0, requests: 0 } });
    partial.errors = { raft: "store not open" };
    await ui.refresh(response(21, partial));
    assert.doesNotMatch(ui.get("monitoring-kpis").innerHTML, /Leader/);
    assert.doesNotMatch(ui.get("monitoring-counters").innerHTML, />7</);
    assert.match(ui.card(0).header, /mon-chart-current">—.*Peak total 2\/s/);
    assert.match(ui.card(0).legend, /Executions<\/span><span class="mon-legend-val">—/);
    assert.match(ui.card(0).legend, /Unified<\/span><span class="mon-legend-val">0\/s/);
    assert.match(ui.card(2).header, /mon-chart-current">—.*Peak 1\/s/);
    assert.match(ui.card(3).header, /mon-chart-current">—.*Peak 17 µs/);
    assert.match(ui.card(3).legend, /mon-legend-val">—/);
});

test("polls at the node's collection interval", async () => {
    const ui = await dashboard({ ...response(1, sample(0, {})), collection_interval: "30s" });
    assert.equal(ui.timers.at(-1), 30000);
});

test("a clock step back hidden by the gap between polls refetches the full window", async () => {
    const ui = await dashboard(response(0, sample(0, {})));
    // 30 seconds pass locally, but the node's clock only moves 10 seconds.
    ui.advance(30000);
    await ui.refresh(response(10), response(10, sample(5, {})));
    assert.deepEqual(ui.requests, [endpoint, monitoring.buildSamplesUrl(time(0)), endpoint]);
});

test("a multi-series gauge chart reports the peak of its headline series", async () => {
    const reading = (n, heap) => sample(n, { runtime: { "memstats.HeapAlloc": heap, "memstats.Sys": 900 } });
    const ui = await dashboard(response(11, reading(0, 200), reading(10, 100)), "runtime");
    assert.match(ui.card(0).header, /mon-chart-current">100 B.*Heap alloc peak 200 B/);
});

test("the reported cadence bounds gaps even in a sparse window", () => {
    for (const seconds of [[0, 120], [0, 10, 30], [0, 10, 20, 50]]) {
        const samples = seconds.map(t => ({ t: t * 1000, d: { n: t } }));
        const limit = monitoring.estimateGapMs(samples, 10000);
        assert.equal(monitoring.computeSeries(samples, "n", "rate", limit).at(-1).v, null);
        assert.equal(monitoring.computeSeries(samples, "n", "gauge", limit).at(-1).gap, true);
    }
    const samples = [0, 10500].map(t => ({ t, d: { n: 0 } }));
    const limit = monitoring.estimateGapMs(samples, 10000);
    assert.equal(monitoring.computeSeries(samples, "n", "rate", limit)[1].v, 0);
});

test("SQLite errors are visible but excluded from operation totals and peaks", async () => {
    const reading = n => sample(n, { db: {
        queries: n, executions: 0, requests: 0, query_errors: n, execution_errors: 0
    } });
    const ui = await dashboard(response(11, reading(0), reading(10)), "sqlite");
    assert.match(ui.card(0).header, /mon-chart-current">1\/s.*Peak total 1\/s/);
    assert.match(ui.card(0).legend, /Errors<\/span><span class="mon-legend-val">1\/s/);
    const next = reading(20);
    delete next.values.db.query_errors;
    await ui.refresh(response(21, next));
    assert.match(ui.card(0).header, /mon-chart-current">1\/s/);
    assert.match(ui.card(0).legend, /Errors<\/span><span class="mon-legend-val">—/);
});
