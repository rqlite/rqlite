// Run with: node http/console/tests/app.test.js
"use strict";
const assert = require("node:assert/strict");
const fs = require("node:fs");
const vm = require("node:vm");
const test = require("node:test");
const { gzipSync } = require("node:zlib");

// Exercise the console's event handlers without a browser or a running node.
function element() {
    return {
        value: "", innerHTML: "", style: {}, events: {},
        classList: { add() {}, remove() {}, toggle() {}, contains() { return false; } },
        parentNode: { classList: { toggle() {} } },
        addEventListener(type, fn) {
            const prev = this.events[type];
            this.events[type] = e => { if (prev) prev(e); fn(e); };
        },
        setAttribute() {},
        appendChild(text) { this.innerHTML += text; },
        querySelectorAll() { return []; },
        querySelector() { return element(); }
    };
}

function consoleApp(overrides = {}) {
    const elements = new Map();
    function get(id) {
        if (!elements.has(id)) elements.set(id, element());
        return elements.get(id);
    }
    const document = {
        ...element(), documentElement: element(), getElementById: get,
        createElement: element, createTextNode: text => text,
        dispatchEvent() {}
    };
    const uploads = [];
    const intervals = new Set();
    const context = {
        window: { ...element(), location: { hash: "" }, confirm: () => true, isSecureContext: true },
        document,
        Response, DecompressionStream,
        ConsoleUtils: require("../static/js/core.js"),
        ConsoleAPI: require("../static/js/api.js"),
        ConsoleSchema: require("../static/js/schema.js"),
        localStorage: { getItem() { return null; }, setItem() {} },
        setTimeout() {},
        setInterval(fn) { intervals.add(fn); return fn; },
        clearInterval(fn) { intervals.delete(fn); },
        XMLHttpRequest: class {
            constructor() { Object.assign(this, element()); this.upload = element(); }
            open(method, path) { this.path = path; }
            setRequestHeader() {}
            send(file) { this.file = file; uploads.push(this); }
            reply(body) { this.status = 200; this.responseText = body; this.events.load(); }
        },
        ...overrides
    };
    vm.runInNewContext(fs.readFileSync(require.resolve("../static/js/app.js"), "utf8"), context);
    return { get, uploads, intervals, document };
}

const tick = () => new Promise(resolve => setImmediate(resolve));

async function selectFile(get, name, contents) {
    get("restore-file").files = [Object.assign(new Blob([contents]), { name })];
    get("restore-file").events.change();
    await tick();
}

test("From this node is disabled only while the local node is the known leader", () => {
    const { get, document } = consoleApp();
    const option = get("backup-noleader");
    const defaultTitle = option.parentNode.title;
    assert.match(defaultTitle, /backups come from the leader/);
    assert.match(defaultTitle, /without forwarding/);
    let dimmed;
    option.parentNode.classList.toggle = (name, enabled) => {
        assert.equal(name, "disabled");
        dimmed = enabled;
    };
    function update(state, leadershipConflict = false) {
        const status = { store: { raft: { state } } };
        document.events["rqlite:cluster-updated"]({ detail: { status, leadershipConflict } });
    }

    option.checked = true;
    update("Leader");
    assert(option.disabled && dimmed);
    assert.equal(option.checked, false);
    assert.match(option.parentNode.title, /This node is the leader/);

    update("Follower");
    assert(!option.disabled && !dimmed);
    assert.equal(option.parentNode.title, defaultTitle);
    option.checked = true;
    update("Follower");
    assert(option.checked);

    update("Leader", true);
    assert(!option.disabled && !dimmed);
    update("Leader");
    document.events["rqlite:cluster-error"]();
    assert(!option.disabled && !dimmed);
    assert.equal(option.parentNode.title, defaultTitle);
});

test("restore locks file changes and cancels an earlier success countdown", async () => {
    const { get, uploads, intervals } = consoleApp();
    await selectFile(get, "first.sql", "SELECT 1");
    const restore = get("restore-btn");
    restore.events.click();
    assert(get("restore-file").disabled);
    assert(get("restore-clear-btn").disabled);
    get("restore-dropzone").events.drop({
        preventDefault() {}, stopPropagation() {}, dataTransfer: { files: [new Blob(["SELECT 2"])] }
    });
    await tick();
    assert(restore.disabled);
    restore.events.click();
    assert.equal(uploads.length, 1);
    uploads[0].reply('{"results":[{}]}');
    assert.equal(intervals.size, 1);
    await selectFile(get, "second.sql", "bad SQL");
    assert.equal(intervals.size, 0);
    restore.events.click();
    uploads[1].reply('{"results":[{"error":"bad SQL"}]}');
    assert.match(get("restore-status").innerHTML, /Restore failed/);
    assert.equal(intervals.size, 0);
});

test("restore detects gzip by content and sends the uncompressed backup", async () => {
    for (const [contents, label] of [["SQLite format 3\0payload", "SQLite binary"], ["SELECT 1", "SQL dump"]]) {
        const { get, uploads } = consoleApp();
        await selectFile(get, "backup", gzipSync(contents));
        for (let i = 0; i < 100 && get("restore-btn").disabled; i++) {
            await new Promise(resolve => setTimeout(resolve, 5));
        }
        assert.equal(get("restore-file-type").textContent, label + " (gzip)");
        get("restore-btn").events.click();
        assert.equal(await uploads[0].file.text(), contents);
    }
});

test("a browser without gzip support never sends compressed data as SQL", async () => {
    const { get } = consoleApp({ DecompressionStream: undefined });
    await selectFile(get, "backup.gz", gzipSync("SELECT 1"));
    assert.match(get("restore-status").innerHTML, /Decompress/);
    assert(get("restore-btn").disabled);
});

test("blocked storage and exceeded quota leave queries and history usable", async () => {
    function blocked() { throw new Error("storage unavailable"); }
    for (const getItem of [blocked, () => null, () => "{}"]) {
        const { get } = consoleApp({
            localStorage: { getItem, setItem: blocked, removeItem: blocked },
            fetch: async () => new Response('{"results":[{"columns":["x"],"values":[[42]]}]}')
        });
        get("sql-input").value = "SELECT 42";
        get("execute-btn").events.click();
        await tick();
        assert.match(get("query-results").innerHTML, /<td>42<\/td>/);
        assert.equal(get("execute-btn").disabled, false);
        assert.match(get("query-history").innerHTML, /SELECT 42/);
        get("clear-history-btn").events.click();
        assert.equal(get("query-history").innerHTML, "");
    }
});

test("keyboard shortcuts cannot repeat a pending write", async () => {
    const requests = [];
    const { get } = consoleApp({
        fetch: () => new Promise(resolve => requests.push(resolve))
    });
    const input = get("sql-input");
    input.value = "INSERT INTO t VALUES (1)";
    const enter = () => input.events.keydown({ key: "Enter", ctrlKey: true, preventDefault() {} });
    enter();
    enter();
    assert.equal(requests.length, 1);
    requests[0](new Response('{"results":[{"rows_affected":1}]}'));
    await tick();
    assert.equal(get("execute-btn").disabled, false);
    assert.match(get("query-results").innerHTML, /Rows affected: 1/);
});

async function queryAndCopy(body) {
    const copies = {};
    let format;
    const { get } = consoleApp({
        fetch: async () => new Response(body),
        navigator: { clipboard: { async writeText(text) { copies[format] = text; } } },
        setTimeout() {}
    });
    get("sql-input").value = "SELECT * FROM t";
    get("execute-btn").events.click();
    await tick();
    const results = get("query-results");
    for (format of ["csv", "json"]) {
        results.events.click({ target: {
            classList: { contains: name => name === "export-" + format }, getAttribute: () => "0"
        } });
    }
    return { ...copies, html: results.innerHTML };
}

test("display and export preserve 64-bit integers, including insert IDs", async () => {
    const result = await queryAndCopy('{"results":[{"columns":["id"],"values":[[9007199254740993],[-9223372036854775808]]},{"last_insert_id":9223372036854775807}]}');
    assert.match(result.html, /<td>9007199254740993<\/td>/);
    assert.match(result.html, /Last insert ID: 9223372036854775807/);
    assert.equal(result.csv, "id\n9007199254740993\n-9223372036854775808");
    assert.match(result.json, /"id": 9007199254740993/);
    assert.match(result.json, /"id": -9223372036854775808/);
});

test("JSON export preserves repeated and reserved column names", async () => {
    const result = await queryAndCopy('{"results":[{"columns":["id","id","__proto__","id_2","id"],"values":[[1,2,3,4,5]]}]}');
    assert.deepEqual(JSON.parse(result.json), [{ id: 1, id_3: 2, ["__proto__"]: 3, id_2: 4, id_4: 5 }]);
});

test("send each complete statement once and render all results", async () => {
    const requests = [];
    const { get } = consoleApp({
        fetch: async (url, opts) => {
            requests.push({ url, body: JSON.parse(opts.body) });
            return new Response('{"results":[{"columns":["a"],"values":[[1]]},{"columns":["b"],"values":[[2]]}]}');
        }
    });
    const input = get("sql-input");
    input.value = "SELECT 'a;b'; /* ; */ SELECT 2; -- trailing comment";
    get("query-transaction").checked = true;
    get("execute-btn").events.click();
    await tick();
    assert.deepEqual(requests[0].body, ["SELECT 'a;b';", "/* ; */ SELECT 2;"]);
    assert.match(requests[0].url, /&transaction/);
    assert.match(get("query-results").innerHTML, /<td>1<\/td>.*<td>2<\/td>/);

    for (const sql of ["SELECT 1; SELECT 'unclosed", "BEGIN; SELECT 1; COMMIT;", "-- comment"]) {
        input.value = sql;
        get("execute-btn").events.click();
        assert.match(get("query-results").innerHTML, /result-error/);
        assert.equal(requests.length, 1);
    }
});

test("keep semicolons within triggers and quoted identifiers", () => {
    const { splitSQL } = require("../static/js/core.js");
    const trigger = 'CREATE TRIGGER t AFTER INSERT ON x BEGIN UPDATE x SET "a;b" = 1; SELECT 2; END;';
    assert.deepEqual(splitSQL(trigger + " SELECT 3"), [trigger, "SELECT 3"]);
});

test("schema includes both kinds of generated columns", async () => {
    let sql;
    const { get } = consoleApp({
        fetch: async (url, opts) => {
            sql = JSON.parse(opts.body)[0];
            const rows = [0, 2, 3].map(hidden => ({ table_name: "t", column_name: "c" + hidden, hidden }));
            return new Response(JSON.stringify({ results: [{ rows }, {}] }));
        }
    });
    get("schema-refresh-btn").events.click();
    await tick();
    assert.match(sql, /pragma_table_xinfo/);
    assert.match(sql, /p.hidden <> 1/);
    const html = get("schema-content").innerHTML;
    assert.match(html, /3 columns/);
    assert.match(html, /Generated \(virtual\)/);
    assert.match(html, /Generated \(stored\)/);
});

function memoryStorage() {
    const settings = new Map();
    return {
        getItem: key => settings.get(key) ?? null,
        setItem: (key, value) => settings.set(key, value)
    };
}

test("the new badge stays hidden after visiting Monitoring, even on reload", () => {
    const localStorage = memoryStorage();
    const window = { ...element(), location: { hash: "" } };
    const { get } = consoleApp({ localStorage, window, CustomEvent: class {} });
    const badge = get("monitoring-new-badge");
    assert.equal(badge.hidden, false);

    window.location.hash = "#monitoring";
    window.events.hashchange();
    assert.equal(badge.hidden, true);
    assert.equal(consoleApp({ localStorage }).get("monitoring-new-badge").hidden, true);
});

test("the Monitoring badge expires 30 days after first display, even across reloads", () => {
    const localStorage = memoryStorage();
    const day = 24 * 60 * 60 * 1000;
    let now = Date.now();
    let timer;
    function loadBadge() {
        const { get } = consoleApp({
            localStorage,
            Date: class extends Date { static now() { return now; } },
            setTimeout(fn, delay) { timer = { fn, delay }; }
        });
        return get("monitoring-new-badge");
    }

    assert.equal(loadBadge().hidden, false);
    now += 30 * day - 1;
    const badge = loadBadge();
    assert.equal(badge.hidden, false);
    assert.equal(timer.delay, 1);
    now++;
    timer.fn();
    assert.equal(badge.hidden, true);
    assert.equal(loadBadge().hidden, true);
});

test("breadcrumb group is clickable only under Workspace, not Operations or Nodes", () => {
    const tabs = ["status", "query", "monitoring"].map(name => {
        const el = element();
        el.getAttribute = attr => attr === "data-tab" ? name : null;
        el.removeAttribute = () => {};
        return el;
    });
    const elements = new Map();
    const get = id => elements.has(id) ? elements.get(id) : (elements.set(id, element()), elements.get(id));
    const doc = {
        ...element(), documentElement: element(), getElementById: get,
        createElement: element, createTextNode: text => text,
        querySelectorAll: sel => sel === ".tab" ? tabs : [],
        dispatchEvent() {}
    };
    consoleApp({ document: doc, CustomEvent: function (type) { this.type = type; } });

    const root = get("breadcrumb-root");
    const group = get("breadcrumb-group");
    const current = get("breadcrumb-current");
    assert.equal(root.hidden, false);
    assert.equal(group.hidden, true);
    assert.equal(root.textContent, "Workspace");

    // Operations -> Monitoring: static group label is shown, clickable root is hidden.
    tabs[2].events.click();
    assert.equal(root.hidden, true);
    assert.equal(group.hidden, false);
    assert.equal(group.textContent, "Operations");
    assert.equal(current.textContent, "Monitoring");
    root.events.click();
    assert.equal(current.textContent, "Monitoring");

    // Nodes -> This node: static group label is shown, clickable root is hidden.
    doc.events["rqlite:show-node"]();
    assert.equal(root.hidden, true);
    assert.equal(group.hidden, false);
    assert.equal(group.textContent, "Nodes");
    assert.equal(current.textContent, "This node");

    // Workspace -> Query: clickable Workspace root returns to Topology.
    tabs[1].events.click();
    assert.equal(root.hidden, false);
    assert.equal(group.hidden, true);
    assert.equal(current.textContent, "Query");
    root.events.click();
    assert.equal(current.textContent, "Topology");
});
