// Run with: node http/console/tests/app.test.js
"use strict";
const assert = require("node:assert/strict");
const fs = require("node:fs");
const vm = require("node:vm");
const test = require("node:test");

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
        createElement: element, createTextNode: text => text
    };
    const uploads = [];
    const intervals = new Set();
    const context = {
        window: { ...element(), location: { hash: "" }, confirm: () => true },
        document,
        ConsoleAPI: require("../static/js/api.js"),
        localStorage: { getItem() { return null; }, setItem() {} },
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
    return { get, uploads, intervals };
}

const tick = () => new Promise(resolve => setImmediate(resolve));

async function selectFile(get, name, contents) {
    get("restore-file").files = [Object.assign(new Blob([contents]), { name })];
    get("restore-file").events.change();
    await tick();
}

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
