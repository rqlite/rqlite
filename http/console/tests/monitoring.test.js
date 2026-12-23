// Run with: node http/console/tests/monitoring.test.js
"use strict";
const assert = require("node:assert/strict");
const fs = require("node:fs");
const test = require("node:test");
const vm = require("node:vm");
const monitoring = require("../static/js/monitoring.js");
const monitoringExport = require("../static/js/monitoring-export.js");

const endpoint = "/metrics/samples";
const time = seconds => new Date(Date.UTC(2026, 11, 22, 12, 0, seconds)).toISOString();
const sample = (seconds, values) => ({ timestamp: time(seconds), values });
const response = (seconds, ...values) => ({
    id: "1", start_time: time(-1), time: time(seconds), collection_interval: "10s", values
});

// Drive the real controller and inspect the rendered cards without a browser.
function element() {
    return {
        children: [], style: {}, events: {}, attributes: {},
        clientWidth: 1040, clientHeight: 520,
        focus() {},
        getBoundingClientRect() { return { top: 10, bottom: 40, right: 400 }; },
        showModal() { this.open = true; },
        close() { this.open = false; this.events.close(); },
        classList: { contains: () => true },
        addEventListener(type, fn) { this.events[type] = fn; },
        querySelectorAll() { return []; },
        setAttribute(key, value) { this.attributes[key] = value; },
        appendChild(child) { this.children.push(child); },
        insertBefore(child) { this.children.unshift(child); },
        replaceChildren(fragment) { this.children = fragment ? fragment.children : []; }
    };
}

async function dashboard(initial, group = "rqlite") {
    const elements = new Map();
    function get(id) {
        if (!elements.has(id)) elements.set(id, element());
        return elements.get(id);
    }
    get("mon-chart-menu").querySelectorAll = () => ["mon-csv", "mon-copy", "mon-svg", "mon-about"].map(get);
    const requests = [];
    const downloads = [];
    const timers = [];
    const replies = [initial];
    let now = 0;
    const tick = () => new Promise(resolve => setImmediate(resolve));
    vm.runInNewContext(fs.readFileSync(require.resolve("../static/js/monitoring.js"), "utf8"), {
        window: element(), AbortController, Blob,
        MonitoringExport: {
            ...monitoringExport,
            download(blob, name) { downloads.push({ blob, name }); }
        },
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
        get, requests, timers, downloads,
        action(index, id) {
            const el = get("monitoring-charts").children[index];
            el.children.find(child => child.className === "mon-chart-action").events.click();
            get(id).events.click();
        },
        range(minutes) {
            const select = get("monitoring-range");
            select.value = String(minutes);
            select.events.change();
        },
        advance(ms) { now += ms; },
        async refresh(...responses) {
            replies.push(...responses);
            get("monitoring-refresh-btn").events.click();
            await tick();
            assert.equal(replies.length, 0);
        },
        card(index) {
            const [header, , legend] = get("monitoring-charts").children[index].children;
            return {
                header: header.innerHTML,
                legend: legend.children.map(item => item.innerHTML).join(""),
                buttons: legend.children
            };
        }
    };
}

test("legend toggles follow a chart through polling, export and maximization", async () => {
    const reading = n => sample(n, { db: { checkpoint_duration_ms: n, create_compacted_wal_duration_ms: 5 } });
    const ui = await dashboard(response(11, reading(10)), "sqlite");
    const [checkpoint, compact] = ui.card(2).buttons;
    checkpoint.events.click();
    await ui.refresh(response(21, reading(20)));
    assert.equal(ui.card(2).buttons[0], checkpoint);
    assert.equal(checkpoint.attributes["aria-pressed"], "false");
    assert.equal(compact.attributes["aria-pressed"], "true");
    assert.match(checkpoint.innerHTML, /20 ms/);
    ui.action(2, "mon-csv");
    assert.equal(await ui.downloads[0].blob.text(),
        'timestamp,"WAL compact (ms)"\r\n' + time(10) + ',5\r\n' + time(20) + ',5\r\n');

    const card = ui.get("monitoring-charts").children[2];
    card.children.find(el => el.className.includes("mon-maximize")).events.click();
    const dialog = ui.get("mon-chart-dialog");
    const legend = dialog.children.find(el => el.className === "mon-chart-legend");
    assert.equal(legend.children[0].attributes["aria-pressed"], "false");
    legend.children[0].events.click();
    ui.get("mon-restore").events.click();
    assert.equal(checkpoint.attributes["aria-pressed"], "true");
    ui.action(2, "mon-csv");
    assert.match(await ui.downloads[1].blob.text(), /Checkpoint .*WAL compact/);
});

test("an empty chart can be restored from its legend", async () => {
    const ui = await dashboard(response(1, sample(0, { store: { fsm_apply_duration_us: 17 } })));
    const button = ui.card(3).buttons[0];
    button.events.click();
    ui.action(3, "mon-csv");
    assert.equal(ui.downloads.length, 0);
    assert.match(ui.get("mon-feedback").textContent, /legend/);
    button.events.click();
    ui.action(3, "mon-csv");
    assert.match(await ui.downloads[0].blob.text(), /,17\r\n/);
});

test("changing the range keeps the first rate and exports only visible points", async () => {
    const reading = (t, n) => sample(t, { raft: { applied_index: n } });
    const ui = await dashboard(response(81, reading(0, 0), reading(10, 900), reading(20, 925),
        reading(30, 925), reading(40, 1), reading(80, 2)));
    assert.match(ui.get("monitoring-subtitle").textContent, /6 samples/);
    ui.range(1);
    assert.match(ui.get("monitoring-subtitle").textContent, /4 samples/);
    ui.action(2, "mon-csv");
    const [download] = ui.downloads;
    assert.equal(download.name, "rqlite-raft-rate.csv");
    assert.equal(await download.blob.text(), [
        'timestamp,"Applied (per second)"', time(20) + ",2.5", time(30) + ",0",
        time(40) + ",", time(80) + ",", ""
    ].join("\r\n"));
    ui.range(30);
    assert.match(ui.get("monitoring-subtitle").textContent, /6 samples/);
    assert.deepEqual(ui.requests, [endpoint]);
});

test("CSV keeps the node's timestamp precision and separate series for missing measurements", async () => {
    const timestamp = "2026-12-22T12:00:00.123456789Z";
    const ui = await dashboard(response(1, { timestamp, values: {
        db: { checkpoint_duration_ms: 0 }
    }}), "sqlite");
    ui.action(2, "mon-csv");
    assert.equal(await ui.downloads[0].blob.text(),
        'timestamp,"Checkpoint (ms)","WAL compact (ms)"\r\n' + timestamp + ',0,\r\n');
});

test("About explains each chart and distinguishes rate calculations from sampled readings", async () => {
    for (const group of ["rqlite", "sqlite", "runtime"]) {
        const ui = await dashboard(response(1), group);
        for (let i = 0; i < 4; i++) {
            ui.action(i, "mon-about");
            assert.equal(ui.get("mon-info").open, true);
            assert.ok(ui.get("mon-info-title").textContent);
            assert.ok(ui.get("mon-info-text").textContent);
            const rate = group === "rqlite" ? i < 3 : group === "sqlite" ? i < 2 : i === 2;
            assert.match(ui.get("mon-info-detail").textContent, rate ? /elapsed seconds/ : /sample time/);
            ui.get("mon-info").close();
        }
    }
});

test("chart actions and the maximized chart survive polling, then restore the updated grid", async () => {
    const reading = n => sample(n, { store: { fsm_apply_duration_us: n } });
    const ui = await dashboard(response(1, reading(0)));
    const grid = ui.get("monitoring-charts");
    const menu = ui.get("mon-chart-menu");
    const dialog = ui.get("mon-chart-dialog");
    const trigger = grid.children[3].children.find(el => el.className === "mon-chart-action");
    trigger.events.click();
    menu.events.keydown({ key: "Escape", preventDefault() {} });
    assert.equal(menu.hidden, true);
    assert.equal(trigger.attributes["aria-expanded"], "false");

    trigger.events.click();
    await ui.refresh(response(11, reading(10)));
    assert.equal(menu.hidden, false);
    assert.equal(trigger.attributes["aria-expanded"], "true");
    const maximize = grid.children[3].children.find(el => el.className.includes("mon-maximize"));
    assert.equal(maximize.attributes["aria-label"], "Maximize FSM Apply Duration");
    maximize.events.click();
    assert.equal(menu.hidden, true);
    assert.equal(dialog.open, true);
    assert.equal(dialog.attributes["aria-label"], "FSM Apply Duration");
    const header = dialog.children.find(el => el.className === "mon-chart-header");
    const legend = dialog.children.find(el => el.className === "mon-chart-legend");
    assert.match(header.innerHTML, /FSM Apply Duration/);
    assert.doesNotMatch(header.innerHTML, /10 µs/);
    assert.match(legend.children[0].innerHTML, /mon-legend-val">10 µs/);
    await ui.refresh(response(21, reading(20)));
    assert.match(legend.children[0].innerHTML, /mon-legend-val">20 µs/);
    ui.get("mon-restore").events.click();
    assert.equal(dialog.open, false);
    assert.match(ui.card(3).legend, /mon-legend-val">20 µs/);
    assert.ok(grid.children[3].children.includes(trigger));
});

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

test("missing namespaces and resets clear current values", async () => {
    const reading = n => sample(n, {
        raft: { role: "Leader", applied_index: n }, store: { fsm_apply_duration_us: 17 },
        http: { queries: n, executions: n, requests: 0, auth_fail: 7 }
    });
    const ui = await dashboard(response(11, reading(0), reading(10)));
    assert.match(ui.card(0).legend, /Executions<\/span><span class="mon-legend-val">1\/s/);
    const partial = sample(20, { http: { queries: 110, executions: 0, requests: 0 } });
    partial.errors = { raft: "store not open" };
    await ui.refresh(response(21, partial));
    assert.doesNotMatch(ui.get("monitoring-kpis").innerHTML, /Leader/);
    assert.doesNotMatch(ui.get("monitoring-counters").innerHTML, />7</);
    assert.match(ui.card(0).legend, /Executions<\/span><span class="mon-legend-val">—/);
    assert.match(ui.card(0).legend, /Unified<\/span><span class="mon-legend-val">0\/s/);
    assert.match(ui.card(2).legend, /mon-legend-val">—/);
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

test("a multi-series gauge chart shows only current readings", async () => {
    const reading = (n, heap) => sample(n, { runtime: { "memstats.HeapAlloc": heap, "memstats.Sys": 900 } });
    const ui = await dashboard(response(11, reading(0, 200), reading(10, 100)), "runtime");
    assert.doesNotMatch(ui.card(0).header, /100 B|900 B/);
    assert.match(ui.card(0).legend, /mon-legend-val">100 B/);
    assert.match(ui.card(0).legend, /mon-legend-val">900 B/);
    assert.doesNotMatch(ui.card(0).legend, /200 B|peak|avg/i);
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

test("missing SQLite error counts leave the query rate visible", async () => {
    const reading = n => sample(n, { db: {
        queries: n, executions: 0, requests: 0, query_errors: n, execution_errors: 0
    } });
    const ui = await dashboard(response(11, reading(0), reading(10)), "sqlite");
    assert.match(ui.card(0).legend, /Queries<\/span><span class="mon-legend-val">1\/s/);
    assert.match(ui.card(0).legend, /Errors<\/span><span class="mon-legend-val">1\/s/);
    const next = reading(20);
    delete next.values.db.query_errors;
    await ui.refresh(response(21, next));
    assert.match(ui.card(0).legend, /Queries<\/span><span class="mon-legend-val">1\/s/);
    assert.match(ui.card(0).legend, /Errors<\/span><span class="mon-legend-val">—/);
});
