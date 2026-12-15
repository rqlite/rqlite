// Run with: node http/console/tests/cluster.test.js
"use strict";
const assert = require("assert");
const cluster = require("../static/js/cluster.js");

// Both HTTP and Raft TLS disabled (string values from /status).
{
    const tls = cluster.tlsStatus({
        http: { tls: { enabled: "false" } },
        mux: { tls: "disabled" }
    });
    assert.deepStrictEqual(tls.http, { enabled: false, tooltip: "TLS disabled" });
    assert.deepStrictEqual(tls.raft, { enabled: false, tooltip: "TLS disabled" });

    const httpIcon = cluster.renderTLSIcon(tls.http);
    assert(httpIcon.includes("is-disabled"));
    assert(httpIcon.includes('title="TLS disabled"'));
    assert(httpIcon.includes('aria-label="TLS disabled"'));
    assert(!httpIcon.includes("No TLS"));

    const raftIcon = cluster.renderTLSIcon(tls.raft);
    assert(raftIcon.includes("is-disabled"));
    assert(raftIcon.includes('title="TLS disabled"'));
    assert(!raftIcon.includes("No TLS"));
}

// Both HTTP and Raft TLS enabled without client cert auth.
{
    const tls = cluster.tlsStatus({
        http: { tls: { enabled: "true", client_auth: "NoClientCert" } },
        mux: { tls: "enabled" }
    });
    assert.deepStrictEqual(tls.http, { enabled: true, tooltip: "TLS enabled" });
    assert.deepStrictEqual(tls.raft, { enabled: true, tooltip: "TLS enabled" });

    const httpIcon = cluster.renderTLSIcon(tls.http);
    assert(httpIcon.includes("is-enabled"));
    assert(httpIcon.includes('title="TLS enabled"'));
    assert(httpIcon.includes('aria-label="TLS enabled"'));
    assert(!httpIcon.includes(">TLS<"));

    const raftIcon = cluster.renderTLSIcon(tls.raft);
    assert(raftIcon.includes("is-enabled"));
    assert(raftIcon.includes('title="TLS enabled"'));
    assert(!raftIcon.includes(">TLS<"));
}

// HTTP TLS enabled with mTLS client auth included in tooltip.
{
    const tls = cluster.tlsStatus({
        http: { tls: { enabled: "true", client_auth: "RequireAndVerifyClientCert" } },
        mux: { tls: "disabled" }
    });
    assert.deepStrictEqual(tls.http, {
        enabled: true,
        tooltip: "TLS enabled (RequireAndVerifyClientCert)"
    });
    const icon = cluster.renderTLSIcon(tls.http);
    assert(icon.includes('title="TLS enabled (RequireAndVerifyClientCert)"'));
    assert(icon.includes("is-enabled"));
}

// Boolean values are also accepted defensively.
{
    const tls = cluster.tlsStatus({
        http: { tls: { enabled: true } },
        mux: { tls: false }
    });
    assert.strictEqual(tls.http.enabled, true);
    assert.strictEqual(tls.raft.enabled, false);
}

// Missing or unknown fields render no icon.
{
    const tls = cluster.tlsStatus({});
    assert.deepStrictEqual(tls.http, { enabled: null, tooltip: "" });
    assert.deepStrictEqual(tls.raft, { enabled: null, tooltip: "" });
    assert.strictEqual(cluster.renderTLSIcon(tls.http), "");
    assert.strictEqual(cluster.renderTLSIcon(tls.raft), "");
    assert.strictEqual(cluster.renderTLSIcon(null), "");
}

// Tooltip HTML escaping.
{
    const icon = cluster.renderTLSIcon({ enabled: true, tooltip: 'TLS enabled ("<bad>")' });
    assert(icon.includes('title="TLS enabled (&quot;&lt;bad&gt;&quot;)"'));
}

console.log("cluster tests passed");
