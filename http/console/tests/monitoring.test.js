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
function element(tag, doc) {
    const el = {
        tagName: tag || "",
        children: [], style: {}, events: {}, attributes: {},
        clientWidth: 1040, clientHeight: 520, offsetWidth: 160, offsetHeight: 140,
        focus() { if (doc) doc.activeElement = el; },
        getBoundingClientRect() { return { left: 0, width: 500, top: 10, bottom: 40, right: 400 }; },
        showModal() { this.open = true; },
        close() { this.open = false; this.dispatch("close"); },
        classList: { contains: () => true },
        addEventListener(type, fn) { (this.events[type] ||= []).push(fn); },
        dispatch(type, event) { (this.events[type] || []).forEach(fn => fn(event)); },
        querySelectorAll() { return []; },
        setAttribute(key, value) { this.attributes[key] = value; },
        removeAttribute(key) { delete this.attributes[key]; if (key === "src") this.src = ""; },
        appendChild(child) { this.children.push(child); },
        insertBefore(child) { this.children.unshift(child); },
        replaceChildren(fragment) { this.children = fragment ? fragment.children : []; },
        contains(target) { return target === el || el.children.some(c => c.contains && c.contains(target)); }
    };
    return el;
}

function legendText(button) {
    return button.children.map(child => child.textContent || "").filter(Boolean).join(" ");
}

async function dashboard(initial, group = "rqlite", opts = {}) {
    const doc = element("document");
    doc.getElementById = get;
    doc.createElement = tag => element(tag, doc);
    doc.createElementNS = (_, tag) => element(tag, doc);
    doc.createDocumentFragment = () => element("fragment", doc);
    const elements = new Map();
    function get(id) {
        if (!elements.has(id)) elements.set(id, element(id, doc));
        return elements.get(id);
    }
    // Simulate <select> rejecting unknown option values as real browsers do.
    const validRanges = new Set(["1", "5", "15", "30"]);
    let rangeValue = "30";
    Object.defineProperty(get("monitoring-range"), "value", {
        get: () => rangeValue,
        set: v => { rangeValue = validRanges.has(String(v)) ? String(v) : ""; }
    });
    get("mon-chart-menu").querySelectorAll = () => ["mon-csv", "mon-copy", "mon-svg", "mon-about"].map(get);
    let active = true;
    get("monitoring").classList = { contains: cls => cls === "active" && active };
    const requests = [];
    const downloads = [];
    const timers = [];
    const saved = [];
    const revokedUrls = [];
    const replies = [initial];
    let now = 0;
    let urlSeq = 0;
    const tick = () => new Promise(resolve => setImmediate(resolve));
    const win = { ...element("window", doc), innerWidth: 1280, innerHeight: 900 };
    const stored = opts.stored !== undefined ? opts.stored : JSON.stringify({ group });
    vm.runInNewContext(fs.readFileSync(require.resolve("../static/js/monitoring.js"), "utf8"), {
        window: win, AbortController, Blob,
        URL: {
            createObjectURL: () => "blob:test-" + (++urlSeq),
            revokeObjectURL: url => revokedUrls.push(url)
        },
        navigator: opts.navigator || {},
        ClipboardItem: opts.ClipboardItem || function (items) { this.items = items; },
        MonitoringExport: {
            ...monitoringExport,
            download(blob, name) { downloads.push({ blob, name }); },
            ...(opts.exportOverrides || {})
        },
        document: doc,
        localStorage: {
            getItem: () => stored,
            setItem: (key, val) => saved.push({ key, val })
        },
        performance: { now: () => now },
        setTimeout(fn, ms) { timers.push(ms); }, clearTimeout() {},
        async fetch(url) {
            if (url === "/console/static/monitoring.json") {
                return { ok: true, json: async () => JSON.parse(fs.readFileSync(require.resolve("../static/monitoring.json"), "utf8")) };
            }
            requests.push(url);
            const body = replies.shift();
            return body ? { ok: true, json: async () => body } : { ok: false, status: 503 };
        }
    });
    await tick();
    return {
        get, doc, requests, timers, downloads, saved, revokedUrls, tick,
        setActive(v) { active = v; doc.dispatch("rqlite:tab-change"); },
        action(index, id) {
            const el = get("monitoring-charts").children[index];
            el.children.find(child => child.className === "mon-chart-action").dispatch("click");
            get(id).dispatch("click");
        },
        range(minutes) {
            const select = get("monitoring-range");
            select.value = String(minutes);
            select.dispatch("change");
        },
        advance(ms) { now += ms; },
        async refresh(...responses) {
            replies.push(...responses);
            get("monitoring-refresh-btn").dispatch("click");
            await tick();
            assert.equal(replies.length, 0);
        },
        card(index) {
            const el = get("monitoring-charts").children[index];
            const header = el.children.find(c => c.className === "mon-chart-header");
            const stage = el.children.find(c => c.className === "mon-chart-stage");
            const legend = el.children.find(c => c.className === "mon-chart-legend");
            return {
                el, header: header.innerHTML, stage,
                legend: legend.children.map(legendText).join(" | "),
                buttons: legend.children
            };
        }
    };
}

test("the rqlite summary shows the whole data directory size and leaves missing readings blank", async () => {
    const files = { dir_size: 3 * 1024 * 1024, database_size: 4096, wal_size: 8192, raft_log_size: 32768 };
    const ui = await dashboard(response(11, sample(10, { "store.files": files })));
    const cards = ui.get("monitoring-kpis");
    assert.match(cards.innerHTML, /Data Directory Size<\/div>\s*<div class="mon-kpi-value">3\.00 MB/);
    assert.doesNotMatch(cards.innerHTML, /Snapshots/);
    await ui.refresh(response(21, sample(20, { "store.files": { database_size: 4096 } })));
    assert.match(cards.innerHTML, /Data Directory Size<\/div>\s*<div class="mon-kpi-value">—/);
});

test("SQLite charts show current database and WAL file sizes independently of compaction", async () => {
    const reading = n => sample(n, {
        "store.files": { database_size: 2 * 1024 * 1024, wal_size: n === 10 ? 4096 : 0 },
        db: { precompact_wal_size: 8192, compacted_wal_size: 512 }
    });
    const ui = await dashboard(response(11, reading(10)), "sqlite");
    assert.match(ui.card(0).legend, /Database 2\.00 MB/);
    assert.match(ui.card(1).legend, /WAL 4\.0 kB/);
    await ui.refresh(response(21, reading(20)));
    assert.match(ui.card(1).legend, /WAL 0 B/);
});

test("legend toggles follow a chart through polling, export and maximization", async () => {
    const reading = n => sample(n, { db: { checkpoint_duration_ms: n, create_compacted_wal_duration_ms: 5 } });
    const ui = await dashboard(response(11, reading(10)), "sqlite");
    const [checkpoint, compact] = ui.card(4).buttons;
    assert.equal(checkpoint.attributes["aria-label"], undefined);
    checkpoint.dispatch("click");
    await ui.refresh(response(21, reading(20)));
    assert.equal(ui.card(4).buttons[0], checkpoint);
    assert.equal(checkpoint.attributes["aria-pressed"], "false");
    assert.equal(compact.attributes["aria-pressed"], "true");
    assert.match(legendText(checkpoint), /Checkpoint 20 ms/);
    ui.action(4, "mon-csv");
    assert.equal(await ui.downloads[0].blob.text(),
        'timestamp,"WAL compact (ms)"\r\n' + time(10) + ',5\r\n' + time(20) + ',5\r\n');

    const card = ui.get("monitoring-charts").children[4];
    card.children.find(el => el.className.includes("mon-maximize")).dispatch("click");
    const dialog = ui.get("mon-chart-dialog");
    const legend = dialog.children.find(el => el.className === "mon-chart-legend");
    assert.equal(legend.children[0].attributes["aria-pressed"], "false");
    legend.children[0].dispatch("click");
    ui.get("mon-restore").dispatch("click");
    assert.equal(checkpoint.attributes["aria-pressed"], "true");
    ui.action(4, "mon-csv");
    assert.match(await ui.downloads[1].blob.text(), /Checkpoint .*WAL compact/);
});

test("hiding a series rescales the Y-axis and removes it from tooltips", async () => {
    const reading = (t, heap, sys) => sample(t, { runtime: { "memstats.HeapAlloc": heap, "memstats.Sys": sys } });
    const ui = await dashboard(response(21, reading(0, 100, 100000), reading(10, 100, 100000)), "runtime");
    const yLabels = () => ui.card(0).stage.children[0].children
        .filter(c => c.attributes.class === "mon-axis-label" && c.attributes["text-anchor"] === "end")
        .slice(0, 3)
        .map(c => c.textContent);
    assert.equal(yLabels()[2], "200 kB");

    // Hiding the total should rescale the axis to the 100-byte heap.
    ui.card(0).buttons[3].dispatch("click");
    assert.equal(yLabels()[2], "200 B");

    // Hovering should show only visible series in the tooltip.
    const svg = ui.card(0).stage.children[0];
    const hit = svg.children.find(c => c.attributes.class === "mon-hover-layer");
    hit.dispatch("mousemove", { clientX: 250, clientY: 50 });
    const tooltip = ui.card(0).stage.children.find(c => c.className === "mon-tooltip");
    assert.equal(tooltip.hidden, false);
    assert.match(tooltip.innerHTML, /Heap/);
    assert.doesNotMatch(tooltip.innerHTML, /Total/);
});

test("an empty chart can be restored from its legend", async () => {
    const ui = await dashboard(response(1, sample(0, { "store.files": { raft_log_size: 17 } })));
    const button = ui.card(3).buttons[0];
    button.dispatch("click");
    ui.action(3, "mon-csv");
    assert.equal(ui.downloads.length, 0);
    assert.match(ui.get("mon-feedback").textContent, /legend/);
    button.dispatch("click");
    ui.action(3, "mon-csv");
    assert.match(await ui.downloads[0].blob.text(), /,17\r\n/);
});

test("rate charts keep leading gaps in CSV and X-axis and skip an uncomputable single baseline", async () => {
    const ui1 = await dashboard(response(1, sample(0, { http: { queries: 10, executions: 0, requests: 0 } })));
    ui1.action(0, "mon-csv");
    assert.equal(await ui1.downloads[0].blob.text(),
        'timestamp,"Query (per second)","Execute (per second)","Unified (per second)"\r\n');

    const ui = await dashboard(response(51,
        sample(0, { http: { queries: 10, executions: 0 } }),
        sample(10, { http: { queries: 20, executions: 0 } }),
        sample(20, { http: { queries: 30, executions: 0 } }),
        sample(30, { http: { queries: 40, executions: 0, requests: 10 } }),
        sample(40, { http: { queries: 50, executions: 0, requests: 20 } })
    ));
    // Hide Queries and Executions so only Unified (which starts at t=40) is visible.
    ui.card(0).buttons[0].dispatch("click");
    ui.card(0).buttons[1].dispatch("click");
    ui.action(0, "mon-csv");
    assert.equal(await ui.downloads[0].blob.text(), [
        'timestamp,"Unified (per second)"',
        time(10) + ",", time(20) + ",", time(30) + ",", time(40) + ",1", ""
    ].join("\r\n"));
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

test("range preference persists and recovers from an invalid stored value", async () => {
    const ui = await dashboard(response(1), "rqlite", { stored: JSON.stringify({ group: "rqlite", range: "999" }) });
    assert.equal(ui.get("monitoring-range").value, "30");
    ui.range(5);
    assert.equal(JSON.parse(ui.saved.at(-1).val).range, "5");
});

test("copy as image notifies on clipboard success, falls back to preview dialog, and reports encode errors", async () => {
    const fakeSvg = new Blob(["<svg/>"], { type: "image/svg+xml" });
    const fakePng = new Blob(["png"], { type: "image/png" });
    let clipboardWrites = 0;
    const okUi = await dashboard(response(1, sample(0, { "store.files": { raft_log_size: 17 } })), "rqlite", {
        navigator: { clipboard: { async write() { clipboardWrites++; } } },
        exportOverrides: { svg: () => fakeSvg, png: async () => fakePng }
    });
    okUi.action(3, "mon-copy");
    await okUi.tick();
    assert.equal(clipboardWrites, 1);
    assert.match(okUi.get("mon-feedback").textContent, /copied/i);

    const fallbackUi = await dashboard(response(1, sample(0, { "store.files": { raft_log_size: 17 } })), "rqlite", {
        navigator: {},
        exportOverrides: { svg: () => fakeSvg, png: async () => fakePng }
    });
    fallbackUi.action(3, "mon-copy");
    await fallbackUi.tick();
    assert.equal(fallbackUi.get("mon-info").open, true);
    assert.equal(fallbackUi.get("mon-preview").hidden, false);
    const blobUrl = fallbackUi.get("mon-preview").src;
    assert.match(blobUrl, /^blob:/);
    fallbackUi.get("mon-info").close();
    assert.deepEqual(fallbackUi.revokedUrls, [blobUrl]);

    const errUi = await dashboard(response(1, sample(0, { "store.files": { raft_log_size: 17 } })), "rqlite", {
        navigator: {},
        exportOverrides: { svg: () => fakeSvg, png: async () => { throw new Error("decode failed"); } }
    });
    errUi.action(3, "mon-copy");
    await errUi.tick();
    assert.equal(errUi.get("mon-info").open, undefined);
    assert.match(errUi.get("mon-feedback").textContent, /Download SVG/);
});

test("SVG export builds standalone markup with visible series only and no hover elements", async () => {
    function node(tag, cls = "", attrs = {}) {
        const el = {
            tagName: tag, className: cls, namespaceURI: "http://www.w3.org/2000/svg",
            attrs: { ...attrs }, children: [], removed: false,
            setAttribute(k, v) { this.attrs[k] = String(v); },
            removeAttribute(k) { delete this.attrs[k]; },
            appendChild(c) { this.children.push(c); },
            remove() { this.removed = true; },
            matches(sel) {
                return sel.split(",").map(s => s.trim()).some(part =>
                    part.startsWith(".") ? cls.split(" ").includes(part.slice(1)) : part === tag);
            },
            querySelectorAll() { return this.children; },
            cloneNode() {
                const copy = node(tag, cls, this.attrs);
                copy.children = this.children.map(c => c.cloneNode());
                return copy;
            }
        };
        return el;
    }
    const sourceSvg = node("svg", "mon-svg");
    sourceSvg.viewBox = { baseVal: { width: 500, height: 160 } };
    sourceSvg.appendChild(node("stop", "", { offset: "0%" }));
    sourceSvg.appendChild(node("path", "mon-line"));
    sourceSvg.appendChild(node("rect", "mon-hover-layer"));
    sourceSvg.appendChild(node("line", "mon-crosshair"));
    const created = [];
    const ctx = {
        Blob, Intl,
        document: { createElementNS: (_, tag) => { const n = node(tag); created.push(n); return n; } },
        getComputedStyle: el => ({
            color: "rgb(4, 22, 52)", backgroundColor: el.bg || "rgb(255, 255, 255)",
            stopColor: "rgb(1, 105, 201)", fill: "none", fontSize: "10px", textAnchor: "end",
            getPropertyValue: k => k === "stroke" ? "rgb(1, 105, 201)" : "2px"
        }),
        XMLSerializer: class { serializeToString(root) { return JSON.stringify(root); } }
    };
    vm.runInNewContext(fs.readFileSync(require.resolve("../static/js/monitoring-export.js"), "utf8"), ctx);
    const card = {
        el: {},
        def: { title: "HTTP API Throughput" },
        legend: { querySelectorAll: () => [{ bg: "rgb(1, 105, 201)" }] },
        plot: {
            svg: sourceSvg,
            samples: [{ t: Date.UTC(2026, 11, 22, 12, 0, 10) }],
            series: [{ def: { label: "Queries" }, points: [{ v: 5 }] }]
        }
    };
    const blob = ctx.MonitoringExport.svg(card, "node-1", v => v + "/s");
    const serialized = JSON.parse(await blob.text());
    const embedded = serialized.children.find(c => c.tagName === "svg");
    assert.equal(embedded.attrs.overflow, "visible");
    assert.equal(embedded.children.find(c => c.className === "mon-hover-layer").removed, true);
    assert.equal(embedded.children.find(c => c.className === "mon-crosshair").removed, true);
    assert.equal(embedded.children.find(c => c.tagName === "stop").attrs["stop-color"], "rgb(1, 105, 201)");
    const legendEntry = serialized.children.find(c => c.tagName === "text" && c.children.length === 2);
    assert.equal(legendEntry.children[0].textContent, "Queries");
    assert.equal(legendEntry.children[1].textContent, "5/s");
    assert.equal(legendEntry.children[1].attrs.dx, "6");
});

test("CSV keeps the node's timestamp precision and separate series for missing measurements", async () => {
    const timestamp = "2026-12-22T12:00:00.123456789Z";
    const ui = await dashboard(response(1, { timestamp, values: {
        db: { checkpoint_duration_ms: 0 }
    }}), "sqlite");
    ui.action(4, "mon-csv");
    assert.equal(await ui.downloads[0].blob.text(),
        'timestamp,"Checkpoint (ms)","WAL compact (ms)"\r\n' + timestamp + ',0,\r\n');
});

test("About explains each chart and distinguishes rate calculations from sampled readings", async () => {
    for (const group of ["rqlite", "sqlite", "runtime"]) {
        const ui = await dashboard({ ...response(1), cdc_enabled: true }, group);
        const count = { rqlite: 8, sqlite: 6, runtime: 4 }[group];
        assert.equal(ui.get("monitoring-charts").children.length, count);
        for (let i = 0; i < count; i++) {
            ui.action(i, "mon-about");
            assert.equal(ui.get("mon-info").open, true);
            assert.ok(ui.get("mon-info-title").textContent);
            assert.ok(ui.get("mon-info-text").textContent);
            const rate = group === "rqlite" ? i < 3 || i === 7 : group === "sqlite" ? i === 2 || i === 3 : i === 2;
            assert.match(ui.get("mon-info-detail").textContent, rate ? /elapsed seconds/ : /sample time/);
            ui.get("mon-info").close();
        }
    }
});

test("chart actions and the maximized chart survive polling, then restore the updated grid", async () => {
    const reading = n => sample(n, { "store.files": { raft_log_size: n } });
    const ui = await dashboard(response(1, reading(0)));
    const grid = ui.get("monitoring-charts");
    const menu = ui.get("mon-chart-menu");
    const dialog = ui.get("mon-chart-dialog");
    const trigger = grid.children[3].children.find(el => el.className === "mon-chart-action");
    trigger.dispatch("click");
    assert.equal(ui.doc.activeElement, ui.get("mon-csv"));
    menu.dispatch("keydown", { key: "ArrowDown", preventDefault() {} });
    assert.equal(ui.doc.activeElement, ui.get("mon-copy"));
    menu.dispatch("keydown", { key: "End", preventDefault() {} });
    assert.equal(ui.doc.activeElement, ui.get("mon-about"));
    menu.dispatch("keydown", { key: "Home", preventDefault() {} });
    assert.equal(ui.doc.activeElement, ui.get("mon-csv"));
    menu.dispatch("keydown", { key: "Escape", preventDefault() {} });
    assert.equal(menu.hidden, true);
    assert.equal(trigger.attributes["aria-expanded"], "false");
    assert.equal(ui.doc.activeElement, trigger);

    trigger.dispatch("click");
    await ui.refresh(response(11, reading(10)));
    assert.equal(menu.hidden, false);
    assert.equal(trigger.attributes["aria-expanded"], "true");
    const maximize = grid.children[3].children.find(el => el.className.includes("mon-maximize"));
    assert.equal(maximize.attributes["aria-label"], "Maximize Raft Log File Size");
    maximize.dispatch("click");
    assert.equal(menu.hidden, true);
    assert.equal(dialog.open, true);
    assert.equal(dialog.attributes["aria-label"], "Raft Log File Size");
    const header = dialog.children.find(el => el.className === "mon-chart-header");
    const legend = dialog.children.find(el => el.className === "mon-chart-legend");
    assert.match(header.innerHTML, /Raft Log File Size/);
    assert.doesNotMatch(header.innerHTML, /10 B/);
    assert.match(legendText(legend.children[0]), /Raft log 10 B/);
    await ui.refresh(response(21, reading(20)));
    assert.match(legendText(legend.children[0]), /Raft log 20 B/);
    ui.get("mon-restore").dispatch("click");
    assert.equal(dialog.open, false);
    assert.match(ui.card(3).legend, /Raft log 20 B/);
    assert.ok(grid.children[3].children.includes(trigger));

    // Leaving the Monitoring tab closes open menus and dialogs.
    trigger.dispatch("click");
    assert.equal(menu.hidden, false);
    ui.setActive(false);
    assert.equal(menu.hidden, true);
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
        raft: { role: "Leader", applied_index: n }, "store.files": { raft_log_size: 17 },
        http: { queries: n, executions: n, requests: 0, auth_fail: 7 }
    });
    const ui = await dashboard(response(11, reading(0), reading(10)));
    assert.match(ui.card(0).legend, /Execute 1\/s/);
    const partial = sample(20, { http: { queries: 110, executions: 0, requests: 0 } });
    partial.errors = { raft: "store not open" };
    await ui.refresh(response(21, partial));
    assert.doesNotMatch(ui.get("monitoring-kpis").innerHTML, /Leader/);
    assert.doesNotMatch(ui.get("monitoring-counters").innerHTML, />7</);
    assert.match(ui.card(0).legend, /Execute —/);
    assert.match(ui.card(0).legend, /Unified 0\/s/);
    assert.match(ui.card(2).legend, /Applied —/);
    assert.match(ui.card(3).legend, /Raft log —/);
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
    assert.match(ui.card(0).legend, /Heap 100 B/);
    assert.match(ui.card(0).legend, /Total 900 B/);
    assert.doesNotMatch(ui.card(0).legend, /200 B|peak|avg/i);
});

test("the reported cadence bounds gaps even in a sparse window", () => {
    for (const seconds of [[0, 120], [0, 10, 30], [0, 10, 20, 50]]) {
        const samples = seconds.map(t => ({ t: t * 1000, values: { test: { n: t } } }));
        const limit = monitoring.estimateGapMs(samples, 10000);
        assert.equal(monitoring.computeSeries(samples, { metric: "test/n" }, "rate", limit).at(-1).v, null);
        assert.equal(monitoring.computeSeries(samples, { metric: "test/n" }, "gauge", limit).at(-1).gap, true);
    }
    const samples = [0, 10500].map(t => ({ t, values: { test: { n: 0 } } }));
    const limit = monitoring.estimateGapMs(samples, 10000);
    assert.equal(monitoring.computeSeries(samples, { metric: "test/n" }, "rate", limit)[1].v, 0);
});

test("missing SQLite error counts leave the query rate visible", async () => {
    const reading = n => sample(n, { db: {
        queries: n, executions: 0, requests: 0, query_errors: n, execution_errors: 0
    } });
    const ui = await dashboard(response(11, reading(0), reading(10)), "sqlite");
    assert.match(ui.card(2).legend, /Query 1\/s/);
    assert.match(ui.get("monitoring-kpis").innerHTML, /SQL errors<\/div><div class="mon-kpi-value">10</);
    const next = reading(20);
    delete next.values.db.query_errors;
    await ui.refresh(response(21, next));
    assert.match(ui.card(2).legend, /Query 1\/s/);
    assert.match(ui.get("monitoring-kpis").innerHTML, /SQL errors<\/div><div class="mon-kpi-value">—</);
});

test("CDC charts and totals follow the node configuration even when the metrics are present", async () => {
    const reading = n => sample(n, { "cdc.service": {
        fifo_size: 0, num_bytes_tx: n * 1024, num_events_tx_failed: 3, retries: 2, dropped_failed_to_send: 1
    } });
    const ui = await dashboard(response(1, reading(0)));
    const charts = ui.get("monitoring-charts");
    const counters = ui.get("monitoring-counters");
    assert.equal(charts.children.length, 6);
    assert.doesNotMatch(counters.innerHTML, /CDC/);

    await ui.refresh({ ...response(11, reading(10)), cdc_enabled: true });
    assert.equal(charts.children.length, 8);
    assert.match(ui.card(6).legend, /Batches 0/);
    assert.match(ui.card(7).legend, /Submitted 1.0 kB\/s/);
    assert.match(counters.innerHTML, /CDC batches dropped<\/span><span class="mon-counter-val">1</);

    await ui.refresh(response(21, reading(20)));
    assert.equal(charts.children.length, 6);
    assert.doesNotMatch(counters.innerHTML, /CDC/);
});

test("rqlite combines queued and synchronous statements without counting queued requests twice", async () => {
    const reading = n => sample(n, {
        http: { queries: n, executions: 2*n, requests: n, queued_executions: n,
            execute_stmts_rx: n, queued_executions_num_stmts_rx: 3*n },
        "store.files": { raft_log_size: 8192 }
    });
    const ui = await dashboard(response(11, reading(0), reading(10)));
    assert.match(ui.get("monitoring-kpis").innerHTML, /SQL HTTP requests<\/div><div class="mon-kpi-value">40</);
    assert.match(ui.card(1).legend, /Execute 4\/s/);
    assert.match(ui.card(3).legend, /Raft log 8\.0 kB/);
});

test("Snapshot Duration separates the apply pause, creation and persistence stages", async () => {
    const ui = await dashboard(response(11, sample(10, {
        store: {
            snapshot_create_duration: 116, snapshot_persist_duration: 53,
            snapshot_fsm_duration_ms: 118.5, snapshot_sync_duration: 2,
            snapshot_setup_duration_ms: 0.4, snapshot_cleanup_duration_ms: 0.1,
            snapshot_baseline_duration_ms: 10, snapshot_raft_dir_sync_duration_ms: 9,
            snapshot_wal_compact_duration_ms: 14, snapshot_truncate_duration_ms: 70,
            snapshot_sqlite_checkpoint_duration_ms: 69, snapshot_wal_close_duration_ms: 21,
            snapshot_stream_setup_duration_ms: 0.1,
            snapshot_wal_sidecar_duration_ms: 7, snapshot_wal_sidecar_sync_duration_ms: 6,
            snapshot_wal_file_sync_duration_ms: 12.25,
            snapshot_wal_dir_sync_duration_ms: 1.5, snapshot_crc32_create_duration: 41,
            snapshot_fingerprint_write_duration_ms: 10
        },
        snapshot: { auto_reap_duration_ms: 87, persist_duration_ms: 2, sink_close_duration_ms: 25 }
    })));
    const header = ui.card(4).el.children.find(c => c.className === "mon-chart-header");
    const select = header.children.find(c => c.className === "mon-chart-view");
    function view(name) {
        select.value = name;
        select.dispatch("change");
        return ui.card(4).legend;
    }
    assert.equal(ui.card(4).legend, "Create 116 ms | Persist 53 ms | Clear baseline 10 ms | WAL compact 14 ms | Truncate 70 ms | WAL close 21 ms");
    assert.equal(view("Apply pause"), "Apply pause 118.5 ms | Subscriber sync 2 ms | Setup 400 µs | Create 116 ms | Cleanup 100 µs");
    assert.doesNotMatch(view("Creation"), /WAL close/);
    assert.equal(view("Persistence"), "Persist 53 ms | WAL close 21 ms | Stream setup 100 µs | Stream 2 ms | DB CRC32 41 ms | Write marker 10 ms");
    assert.equal(view("Sink close"), "Sink close 25 ms | Last full CRC —");
    assert.equal(view("Disk syncs"), "Raft directory 9 ms | Sidecar sync 6 ms | WAL file 12.3 ms | WAL directory 1.5 ms");
    ui.action(4, "mon-csv");
    assert.equal(await ui.downloads[0].blob.text(), [
        'timestamp,"Raft directory (ms)","Sidecar sync (ms)","WAL file (ms)","WAL directory (ms)"',
        time(10) + ",9,6,12.25,1.5", ""
    ].join("\r\n"));

    // Every configured series must be reachable, even if this sample lacks its value.
    const chart = require("../static/monitoring.json").rqlite.charts[4];
    const labels = new Set();
    for (const option of select.children) {
        view(option.value);
        const buttons = ui.card(4).buttons;
        assert.equal(new Set(buttons.map(b => b.children[0].style.background)).size, buttons.length);
        buttons.forEach(b => labels.add(b.children[1].textContent));
    }
    assert.deepEqual(labels, new Set(chart.series.map(s => s.label)));

    view("WAL close");
    ui.card(4).el.children.find(c => c.className.includes("mon-maximize")).dispatch("click");
    const dialog = ui.get("mon-chart-dialog");
    const expanded = dialog.children.find(c => c.className === "mon-chart-header").children[0];
    assert.equal(expanded.value, "WAL close");
    expanded.value = "Checkpoint";
    expanded.dispatch("change");
    ui.get("mon-restore").dispatch("click");
    assert.equal(select.value, "Checkpoint");
    assert.match(ui.card(4).legend, /Scan — .* SQLite call 69 ms/);
});

test("Autoreap Duration plots total cleanup time alongside checkpoint and CRC32 times", async () => {
    const ui = await dashboard(response(11, sample(10, {
        snapshot: { auto_reap_duration_ms: 87, reap_execute_duration_ms: 42 },
        "snapshot.plan": { checkpoint_duration_ms: 23, calc_crc32_duration_ms: 11 }
    })));
    assert.equal(ui.card(5).legend, "Autoreap 87 ms | Checkpoint 23 ms | CRC32 11 ms");
    await ui.refresh(response(21, sample(20, { snapshot: { auto_reap_duration_ms: 0 } })));
    assert.equal(ui.card(5).legend, "Autoreap 0 ms | Checkpoint — | CRC32 —");
    ui.action(5, "mon-csv");
    assert.equal(ui.downloads[0].name, "rqlite-autoreap-duration.csv");
    assert.equal(await ui.downloads[0].blob.text(), [
        'timestamp,"Autoreap (ms)","Checkpoint (ms)","CRC32 (ms)"',
        time(10) + ",87,23,11", time(20) + ",0,,", ""
    ].join("\r\n"));
});

test("the runtime dashboard has no footer and shows stack memory with the other memory readings", async () => {
    const ui = await dashboard(response(1, sample(0, { runtime: {
        "memstats.StackInuse": 128, "memstats.NextGC": 4096, GOMAXPROCS: 8
    } })), "runtime");
    assert.equal(ui.get("monitoring-counters").hidden, true);
    assert.match(ui.get("monitoring-kpis").innerHTML, /Next GC at 4\.0 kB/);
    assert.match(ui.get("monitoring-kpis").innerHTML, /GOMAXPROCS 8/);
    assert.match(ui.card(0).legend, /Stacks 128 B/);
});
