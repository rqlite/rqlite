(function () {
    "use strict";

    // --- Utility ---

    // Storage may be blocked or full. Keep unsaved preferences and history
    // usable for this page, even if an older value is still readable on disk.
    var unsaved = new Map();

    function readSetting(key) {
        if (unsaved.has(key)) return unsaved.get(key);
        try { return localStorage.getItem(key); } catch (_) { return null; }
    }

    function writeSetting(key, value) {
        try {
            if (value === null) localStorage.removeItem(key);
            else localStorage.setItem(key, value);
            unsaved.delete(key);
        } catch (_) {
            unsaved.set(key, value);
        }
    }

    function apiRequest(method, path, body) {
        var opts = {
            method: method,
            headers: {}
        };
        if (body !== undefined) {
            opts.headers["Content-Type"] = "application/json";
            opts.body = JSON.stringify(body);
        }
        // Rejects if the request failed, including HTTP 200 responses which
        // carry a top-level error. Callers handle per-statement errors only.
        return fetch(path, opts).then(ConsoleAPI.readResponse);
    }

    function escapeHTML(str) {
        if (str === null || str === undefined) return "";
        var div = document.createElement("div");
        div.appendChild(document.createTextNode(String(str)));
        return div.innerHTML.replace(/"/g, "&quot;").replace(/'/g, "&#39;");
    }

    function formatTimeOfDay(date) {
        var d = date || new Date();
        var hh = String(d.getHours()).padStart(2, "0");
        var mm = String(d.getMinutes()).padStart(2, "0");
        var ss = String(d.getSeconds()).padStart(2, "0");
        return hh + ":" + mm + ":" + ss;
    }

    // copyToClipboard copies text to the clipboard, returning a Promise that
    // resolves on success and rejects on failure. Uses the async Clipboard
    // API when available (secure contexts only), otherwise falls back to a
    // hidden textarea + document.execCommand("copy") for plain-HTTP serves.
    function copyToClipboard(text, container) {
        if (navigator.clipboard && window.isSecureContext) {
            return navigator.clipboard.writeText(text);
        }
        return new Promise(function (resolve, reject) {
            var ta = document.createElement("textarea");
            ta.value = text;
            ta.setAttribute("readonly", "");
            ta.style.position = "fixed";
            ta.style.top = "0";
            ta.style.left = "0";
            ta.style.opacity = "0";
            // A modal dialog makes the rest of the document inert. Its fallback
            // copy textarea must live inside the dialog to remain selectable.
            var parent = container || document.body;
            var previousFocus = document.activeElement;
            parent.appendChild(ta);
            ta.select();
            var ok = false;
            try {
                ok = document.execCommand("copy");
            } catch (e) {
                ok = false;
            }
            parent.removeChild(ta);
            if (previousFocus) previousFocus.focus({ preventScroll: true });
            if (ok) {
                resolve();
            } else {
                reject(new Error("Copy not supported in this context"));
            }
        });
    }

    // --- Dark Mode ---

    var THEME_KEY = "rqlite_theme";
    var themeToggle = document.getElementById("theme-toggle");
    var ICON_SUN = '<svg viewBox="0 0 24 24" aria-hidden="true"><circle cx="12" cy="12" r="4"/><line x1="12" y1="2" x2="12" y2="5"/><line x1="12" y1="19" x2="12" y2="22"/><line x1="4.22" y1="4.22" x2="6.34" y2="6.34"/><line x1="17.66" y1="17.66" x2="19.78" y2="19.78"/><line x1="2" y1="12" x2="5" y2="12"/><line x1="19" y1="12" x2="22" y2="12"/><line x1="4.22" y1="19.78" x2="6.34" y2="17.66"/><line x1="17.66" y1="6.34" x2="19.78" y2="4.22"/></svg>';
    var ICON_MOON = '<svg viewBox="0 0 24 24" aria-hidden="true"><path d="M21 12.79A9 9 0 1 1 11.21 3 7 7 0 0 0 21 12.79z"/></svg>';

    function applyTheme(theme) {
        var label = theme === "dark" ? "Switch to light mode" : "Switch to dark mode";
        document.documentElement.setAttribute("data-theme", theme);
        themeToggle.innerHTML = theme === "dark" ? ICON_SUN : ICON_MOON;
        themeToggle.title = label;
        themeToggle.setAttribute("aria-label", label);
    }

    var savedTheme = readSetting(THEME_KEY) || "light";
    applyTheme(savedTheme);

    themeToggle.addEventListener("click", function () {
        var current = document.documentElement.getAttribute("data-theme") || "light";
        var next = current === "dark" ? "light" : "dark";
        writeSetting(THEME_KEY, next);
        applyTheme(next);
    });

    // --- Sidebar & Breadcrumb ---

    var appShell = document.getElementById("app-shell");
    var sidebarToggle = document.getElementById("sidebar-toggle");
    var sidebarBackdrop = document.getElementById("sidebar-backdrop");
    var breadcrumbRoot = document.getElementById("breadcrumb-root");
    var breadcrumbGroup = document.getElementById("breadcrumb-group");
    var breadcrumbCurrent = document.getElementById("breadcrumb-current");
    var activeTab = "status";
    var currentNodeId = "";
    var mobileMedia = window.matchMedia ? window.matchMedia("(max-width: 900px)") : null;

    var TAB_BREADCRUMBS = {
        status: ["Workspace", "Topology"],
        node: ["Nodes", "This node"],
        schema: ["Workspace", "Schema"],
        query: ["Workspace", "Query"],
        monitoring: ["Operations", "Monitoring"],
        backup: ["Operations", "Backup"],
        restore: ["Operations", "Restore"]
    };

    function isMobileViewport() {
        return mobileMedia ? mobileMedia.matches : window.innerWidth <= 900;
    }

    function updateSidebarToggleState() {
        if (!sidebarToggle || !appShell) return;
        var expanded = isMobileViewport()
            ? appShell.classList.contains("sidebar-open")
            : !appShell.classList.contains("sidebar-collapsed");
        sidebarToggle.setAttribute("aria-expanded", expanded ? "true" : "false");
    }

    function closeMobileSidebar() {
        if (appShell && appShell.classList.contains("sidebar-open")) {
            appShell.classList.remove("sidebar-open");
            updateSidebarToggleState();
        }
    }

    function updateBreadcrumb() {
        if (!breadcrumbRoot || !breadcrumbCurrent) return;
        var pair = TAB_BREADCRUMBS[activeTab] || ["Workspace", activeTab];
        var isWorkspace = pair[0] === "Workspace";
        breadcrumbRoot.textContent = pair[0];
        breadcrumbRoot.hidden = !isWorkspace;
        if (breadcrumbGroup) {
            breadcrumbGroup.textContent = pair[0];
            breadcrumbGroup.hidden = isWorkspace;
        }
        if (activeTab === "node" && currentNodeId) {
            breadcrumbCurrent.textContent = "Node " + currentNodeId;
        } else {
            breadcrumbCurrent.textContent = pair[1];
        }
    }

    if (sidebarToggle && appShell) {
        sidebarToggle.addEventListener("click", function () {
            if (isMobileViewport()) {
                appShell.classList.toggle("sidebar-open");
            } else {
                appShell.classList.toggle("sidebar-collapsed");
                window.setTimeout(function () {
                    window.dispatchEvent(new Event("resize"));
                }, 220);
            }
            updateSidebarToggleState();
        });
    }

    if (sidebarBackdrop) {
        sidebarBackdrop.addEventListener("click", closeMobileSidebar);
    }

    document.addEventListener("keydown", function (e) {
        if (e.key === "Escape") closeMobileSidebar();
    });

    window.addEventListener("resize", function () {
        if (!isMobileViewport()) closeMobileSidebar();
        updateSidebarToggleState();
    });

    updateSidebarToggleState();

    // --- Node Info (header) ---

    var nodeIdText = document.getElementById("node-id-text");
    var raftStateBadge = document.getElementById("raft-state-badge");

    function updateNodeInfo(data, leadershipConflict) {
        var store = data.store || {};
        var raft = store.raft || {};
        var label = leadershipConflict ? "Unknown" : raft.state || "";
        var state = label.toLowerCase();

        currentNodeId = store.node_id != null && store.node_id !== "" ? String(store.node_id) : "";
        nodeIdText.textContent = currentNodeId ? "Node " + currentNodeId : "";

        raftStateBadge.textContent = label;
        raftStateBadge.className = "raft-state-badge";
        if (state === "leader" || state === "follower" || state === "candidate") {
            raftStateBadge.classList.add(state);
        }
        syncBackupSource(state === "leader");
        updateBreadcrumb();
    }

    // --- Tabs ---

    var tabs = document.querySelectorAll(".tab");
    var tabContents = document.querySelectorAll(".tab-content");
    var homeLink = document.getElementById("home-link");
    var nodeInfoBtn = document.getElementById("node-info");
    var MONITORING_SEEN_KEY = "rqlite_monitoring_seen";
    var MONITORING_BADGE_EXPIRY_KEY = "rqlite_monitoring_badge_expiry";
    var monitoringBadge = document.getElementById("monitoring-new-badge");

    function updateMonitoringBadge() {
        if (readSetting(MONITORING_SEEN_KEY) === "1") {
            monitoringBadge.hidden = true;
            return;
        }
        var day = 24 * 60 * 60 * 1000;
        var now = Date.now();
        var expiry = Number(readSetting(MONITORING_BADGE_EXPIRY_KEY));
        if (!expiry) {
            expiry = now + 30 * day;
            writeSetting(MONITORING_BADGE_EXPIRY_KEY, String(expiry));
        }
        monitoringBadge.hidden = now >= expiry;
        if (!monitoringBadge.hidden) {
            // A single 30-day delay exceeds the browser's setTimeout limit.
            setTimeout(updateMonitoringBadge, Math.min(expiry - now, day));
        }
    }
    updateMonitoringBadge();

    function showStatus() {
        showTab("status");
    }

    homeLink.addEventListener("click", showStatus);
    if (breadcrumbRoot) {
        breadcrumbRoot.addEventListener("click", function () {
            if (!breadcrumbRoot.hidden) showStatus();
        });
    }
    if (nodeInfoBtn) {
        nodeInfoBtn.addEventListener("click", function () {
            showTab("node");
        });
    }
    document.addEventListener("rqlite:show-node", function () {
        showTab("node");
    });

    tabs.forEach(function (tab) {
        tab.addEventListener("click", function () {
            var target = tab.getAttribute("data-tab");
            showTab(target);
            if (target === "schema") {
                loadSchema();
            } else if (target === "restore") {
                // Refresh cluster topology so method auto-selection is current.
                loadStatus();
            }
        });
    });

    function showTab(target) {
        activeTab = target;
        if (target === "monitoring" && !monitoringBadge.hidden) {
            monitoringBadge.hidden = true;
            writeSetting(MONITORING_SEEN_KEY, "1");
        }
        tabs.forEach(function (t) {
            var selected = t.getAttribute("data-tab") === target;
            t.classList.toggle("active", selected);
            if (selected) t.setAttribute("aria-current", "page");
            else t.removeAttribute("aria-current");
        });
        tabContents.forEach(function (tc) {
            tc.classList.toggle("active", tc.id === target);
        });
        updateBreadcrumb();
        closeMobileSidebar();
        document.dispatchEvent(new CustomEvent("rqlite:tab-change"));
    }

    updateBreadcrumb();

    // --- Query Tab ---

    var sqlInput = document.getElementById("sql-input");
    var executeBtn = document.getElementById("execute-btn");
    var resultsDiv = document.getElementById("query-results");
    var queryLevel = document.getElementById("query-level");
    var queryTransaction = document.getElementById("query-transaction");
    var queryFreshness = document.getElementById("query-freshness");
    var queryFreshnessStrict = document.getElementById("query-freshness-strict");
    var queryActions = document.querySelector("#query .query-actions");

    var QUERY_LEVEL_KEY = "rqlite_query_level";
    var savedLevel = readSetting(QUERY_LEVEL_KEY);
    if (savedLevel) {
        queryLevel.value = savedLevel;
    }
    updateFreshnessVisibility();

    queryLevel.addEventListener("change", function () {
        writeSetting(QUERY_LEVEL_KEY, queryLevel.value);
        updateFreshnessVisibility();
    });

    function updateFreshnessVisibility() {
        if (queryLevel.value === "none") {
            queryActions.classList.add("show-freshness");
        } else {
            queryActions.classList.remove("show-freshness");
        }
    }

    executeBtn.addEventListener("click", executeQuery);

    sqlInput.addEventListener("keydown", function (e) {
        if ((e.ctrlKey || e.metaKey) && e.key === "Enter") {
            e.preventDefault();
            executeQuery();
        }
    });

    // --- Auto-grow textarea ---

    function autoGrow() {
        sqlInput.style.height = "auto";
        sqlInput.style.height = sqlInput.scrollHeight + "px";
    }

    sqlInput.addEventListener("input", autoGrow);

    // --- Query History ---

    var historyDiv = document.getElementById("query-history");
    var HISTORY_KEY = "rqlite_query_history";
    var MAX_HISTORY = 20;

    function getHistory() {
        try {
            var history = JSON.parse(readSetting(HISTORY_KEY));
            return Array.isArray(history) ? history.filter(function (q) { return typeof q === "string"; }) : [];
        } catch (e) {
            return [];
        }
    }

    function saveToHistory(sql) {
        var history = getHistory();
        // Remove duplicate if exists
        var idx = history.indexOf(sql);
        if (idx !== -1) history.splice(idx, 1);
        // Add to front
        history.unshift(sql);
        // Limit size
        if (history.length > MAX_HISTORY) history = history.slice(0, MAX_HISTORY);
        writeSetting(HISTORY_KEY, JSON.stringify(history));
        renderHistory();
    }

    function renderHistory() {
        var history = getHistory();
        if (history.length === 0) {
            historyDiv.innerHTML = "";
            return;
        }
        var html = '<div class="query-history-header">';
        html += '<span class="query-history-label">Recent queries</span>';
        html += '<button class="query-history-clear" id="clear-history-btn">Clear</button>';
        html += '</div>';
        html += '<ul class="query-history-list">';
        history.forEach(function (q, i) {
            html += '<li data-index="' + i + '" title="' + escapeHTML(q) + '">' + escapeHTML(q) + '</li>';
        });
        html += '</ul>';
        historyDiv.innerHTML = html;

        // Click to recall
        historyDiv.querySelectorAll(".query-history-list li").forEach(function (li) {
            li.addEventListener("click", function () {
                var i = parseInt(li.getAttribute("data-index"), 10);
                sqlInput.value = history[i];
                sqlInput.focus();
                autoGrow();
            });
        });

        // Clear button
        var clearBtn = document.getElementById("clear-history-btn");
        if (clearBtn) {
            clearBtn.addEventListener("click", function () {
                writeSetting(HISTORY_KEY, null);
                renderHistory();
            });
        }
    }

    renderHistory();

    function buildRequestURL() {
        var params = ["timings"];
        if (queryTransaction.checked) params.push("transaction");
        var level = queryLevel.value;
        if (level && level !== "weak") {
            params.push("level=" + encodeURIComponent(level));
        }
        if (level === "none") {
            var f = queryFreshness.value.trim();
            if (f) {
                params.push("freshness=" + encodeURIComponent(f));
            }
            if (queryFreshnessStrict.checked) {
                params.push("freshness_strict");
            }
        }
        return "/db/request?" + params.join("&");
    }

    // --- Last query results (for export) ---
    var lastQueryResults = null;

    function executeQuery() {
        // Keyboard shortcuts and schema previews bypass the disabled button.
        if (executeBtn.disabled) return;
        var sql = sqlInput.value.trim();
        if (!sql) return;

        var statements;
        try {
            statements = ConsoleUtils.requestBody(sql, "");
        } catch (err) {
            resultsDiv.innerHTML = '<div class="result-error">' + escapeHTML(err.message) + '</div>';
            return;
        }
        executeBtn.disabled = true;
        resultsDiv.innerHTML = "";

        saveToHistory(sql);

        apiRequest("POST", buildRequestURL(), statements)
            .then(function (resp) {
                lastQueryResults = resp.data;
                renderResults(resp.data);
            })
            .catch(function (err) {
                lastQueryResults = null;
                resultsDiv.innerHTML = '<div class="result-error">' + escapeHTML(err.message) + '</div>';
            })
            .finally(function () {
                executeBtn.disabled = false;
            });
    }

    function renderResults(data) {
        if (!data || !data.results) {
            resultsDiv.innerHTML = '<div class="result-error">No results returned</div>';
            return;
        }

        var html = "";
        data.results.forEach(function (result, idx) {
            if (result.error) {
                html += '<div class="result-error">' + escapeHTML(result.error) + '</div>';
            } else if (isQueryResult(result)) {
                html += renderTable(result);
                html += renderExportButtons(idx);
            } else {
                html += renderWriteResult(result);
            }
            if (result.time) {
                html += '<div class="result-timing">Query time: ' + result.time.toFixed(6) + 's</div>';
            }
        });
        resultsDiv.innerHTML = html;
    }

    // Event delegation for export buttons
    resultsDiv.addEventListener("click", function (e) {
        var btn = e.target;
        if (btn.classList.contains("export-csv") || btn.classList.contains("export-json")) {
            var format = btn.classList.contains("export-csv") ? "csv" : "json";
            var resultIndex = parseInt(btn.getAttribute("data-result-index"), 10);
            copyResultAs(format, resultIndex, btn);
        }
    });

    // Match the rqlite CLI logic: if columns, types, or values is present, it's a query result.
    function isQueryResult(result) {
        return result.columns != null || result.types != null || result.values != null;
    }

    function renderTable(result) {
        var columns = result.columns || [];
        var values = result.values || [];

        var html = '<div class="table-scroll"><table class="result-table"><thead><tr>';
        columns.forEach(function (col) {
            html += "<th>" + escapeHTML(col) + "</th>";
        });
        html += "</tr></thead><tbody>";

        if (values.length === 0) {
            html += '<tr><td colspan="' + columns.length + '" style="text-align:center;color:var(--text-muted);">No rows returned</td></tr>';
        } else {
            values.forEach(function (row) {
                html += "<tr>";
                row.forEach(function (val) {
                    if (val === null || val === undefined) {
                        html += '<td class="null-value">NULL</td>';
                    } else {
                        html += "<td>" + escapeHTML(ConsoleUtils.cellText(val)) + "</td>";
                    }
                });
                html += "</tr>";
            });
        }
        html += "</tbody></table></div>";
        return html;
    }

    function renderExportButtons(resultIndex) {
        return '<div class="result-export">' +
            '<button class="export-csv" data-result-index="' + resultIndex + '">Copy CSV</button>' +
            '<button class="export-json" data-result-index="' + resultIndex + '">Copy JSON</button>' +
            '</div>';
    }

    // Preserve each original name once, reserving even names that appear later
    // so a generated suffix never takes another column's name.
    function jsonColumnNames(columns) {
        var reserved = new Set(columns);
        var next = new Map();
        return columns.map(function (name) {
            if (!next.has(name)) {
                next.set(name, 2);
                return name;
            }
            var suffix = next.get(name);
            var key;
            do { key = name + "_" + suffix++; } while (reserved.has(key));
            next.set(name, suffix);
            reserved.add(key);
            return key;
        });
    }

    function copyResultAs(format, resultIndex, btn) {
        if (!lastQueryResults || !lastQueryResults.results || !lastQueryResults.results[resultIndex]) return;
        var result = lastQueryResults.results[resultIndex];
        var columns = result.columns || [];
        var values = result.values || [];
        var text;

        if (format === "csv") {
            var lines = [];
            lines.push(columns.map(csvEscape).join(","));
            values.forEach(function (row) {
                var cells = [];
                for (var j = 0; j < columns.length; j++) {
                    var val = j < row.length ? row[j] : null;
                    cells.push(val === null || val === undefined ? "NULL" : csvEscape(String(val)));
                }
                lines.push(cells.join(","));
            });
            text = lines.join("\n");
        } else {
            var rows = [];
            var keys = jsonColumnNames(columns);
            values.forEach(function (row) {
                var obj = Object.create(null);
                keys.forEach(function (col, j) {
                    obj[col] = j < row.length ? row[j] : null;
                });
                rows.push(obj);
            });
            text = ConsoleUtils.stringifyJSON(rows, true);
        }

        var orig = btn.textContent;
        copyToClipboard(text).then(function () {
            btn.textContent = "Copied!";
            setTimeout(function () { btn.textContent = orig; }, 1500);
        }, function () {
            btn.textContent = "Copy failed";
            setTimeout(function () { btn.textContent = orig; }, 1500);
        });
    }

    function csvEscape(val) {
        var s = String(val);
        if (s.indexOf(",") !== -1 || s.indexOf('"') !== -1 || s.indexOf("\n") !== -1) {
            return '"' + s.replace(/"/g, '""') + '"';
        }
        return s;
    }

    function renderWriteResult(result) {
        var parts = [];
        if (result.rows_affected !== undefined) {
            parts.push("Rows affected: " + ConsoleUtils.cellText(result.rows_affected));
        }
        if (result.last_insert_id !== undefined) {
            parts.push("Last insert ID: " + ConsoleUtils.cellText(result.last_insert_id));
        }
        if (parts.length === 0) {
            parts.push("OK");
        }
        return '<div class="result-message success">' + escapeHTML(parts.join(" | ")) + '</div>';
    }

    // --- Home: diagnostics for the node serving this console ---

    var nodeStats = document.getElementById("node-stats");
    var detailSections = document.getElementById("detail-sections");
    var rawJsonPre = document.getElementById("raw-json");
    var rawJsonBtn = document.getElementById("raw-json-btn");
    var lastStatusData = null;
    var lastStatusTime = null;
    var nodesStale = false;
    var lastNodesData = [];

    var rawJsonDialog = document.getElementById("raw-json-dialog");
    var copyJsonStatus = document.getElementById("json-copy-status");
    var jsonCopyGeneration = 0;

    function openJson(text, context) {
        if (rawJsonDialog.open) return;
        rawJsonPre.textContent = text;
        document.getElementById("raw-json-context").textContent = context;
        copyJsonStatus.textContent = "";
        jsonCopyGeneration++;
        rawJsonDialog.showModal();
        document.body.classList.add("json-dialog-open");
        rawJsonPre.scrollTop = 0;
        rawJsonPre.scrollLeft = 0;
    }

    rawJsonBtn.addEventListener("click", function () {
        if (!lastStatusData || rawJsonDialog.open) return;
        // Hold this observation steady while it is being read or copied.
        var nodeID = (lastStatusData.store || {}).node_id;
        openJson(ConsoleUtils.stringifyJSON(lastStatusData, true),
            (nodeID == null ? "This node" : "Node " + nodeID) + " · Snapshot from " + formatTimeOfDay(lastStatusTime) +
            (nodesStale ? " · Last successful observation" : ""));
    });

    var nodeFeedback = document.getElementById("node-action-feedback");
    var nodeFeedbackTimer;
    document.addEventListener("rqlite:node-action", function (event) {
        var action = event.detail;
        if (action.action === "backup") {
            backupNoLeader.checked = !backupNoLeader.disabled;
            showTab("backup");
            return;
        }
        if (action.action === "copy") {
            copyToClipboard(action.url).then(function () { feedback("Node URL copied."); },
                function () { feedback("Unable to copy node URL: " + action.url); });
            return;
        }
    });

    function feedback(text) {
        clearTimeout(nodeFeedbackTimer);
        nodeFeedback.textContent = text;
        nodeFeedback.hidden = false;
        nodeFeedbackTimer = setTimeout(function () { nodeFeedback.hidden = true; }, 6000);
    }

    document.getElementById("raw-json-close").addEventListener("click", function () {
        rawJsonDialog.close();
    });
    var jsonBackdropPressed = false;
    rawJsonDialog.addEventListener("pointerdown", function (event) {
        jsonBackdropPressed = event.target === rawJsonDialog;
    });
    rawJsonDialog.addEventListener("click", function (event) {
        if (jsonBackdropPressed && event.target === rawJsonDialog) rawJsonDialog.close();
        jsonBackdropPressed = false;
    });
    // Native dialog behavior handles Escape, focus containment and inert content.
    rawJsonDialog.addEventListener("close", function () {
        jsonCopyGeneration++;
        document.body.classList.remove("json-dialog-open");
        rawJsonBtn.focus({ preventScroll: true });
    });
    rawJsonDialog.querySelectorAll("[data-copy-json]").forEach(function (button) {
        button.addEventListener("click", function () {
            var generation = ++jsonCopyGeneration;
            copyJsonStatus.textContent = "Copying…";
            copyToClipboard(rawJsonPre.textContent, rawJsonDialog).then(function () {
                if (generation === jsonCopyGeneration) copyJsonStatus.textContent = "JSON copied to clipboard.";
            }, function () {
                if (generation === jsonCopyGeneration) copyJsonStatus.textContent = "Copy failed. Select the JSON and copy it manually.";
            });
        });
    });

    // The Home controller owns the shared /status and /nodes requests, including
    // refreshes requested by Restore. Keep full membership for restore routing.
    function loadStatus() {
        document.dispatchEvent(new CustomEvent("rqlite:cluster-refresh"));
    }

    document.addEventListener("rqlite:cluster-updated", function (event) {
        lastStatusData = event.detail.status;
        lastStatusTime = new Date();
        nodesStale = false;
        renderStatus(lastStatusData);
        updateNodeInfo(lastStatusData, event.detail.leadershipConflict);
        lastNodesData = event.detail.nodes;
    });

    document.addEventListener("rqlite:cluster-error", function () {
        nodesStale = true;
        // Do not leave a current-looking Raft badge after a failed refresh.
        raftStateBadge.textContent = "Unknown";
        raftStateBadge.className = "raft-state-badge";
        syncBackupSource(false);
    });

    function renderStatus(data) {
        rawJsonBtn.disabled = false;
        var store = data.store || {};
        var raft = store.raft || {};
        var node = data.node || {};
        var http = data.http || {};
        var mux = data.mux || {};
        var build = data.build || {};
        var sqlite = store.sqlite3 || {};
        // The panel always describes the node serving this console.
        nodeStats.innerHTML = [
            ["Version", build.version || "N/A"],
            ["Uptime", node.uptime ? node.uptime.replace(/(\d+\.\d)\d+s$/, "$1s") : "N/A"],
            ["DB size", sqlite.db_size_friendly || "N/A"],
            ["Ready", store.ready === true ? "Yes" : store.ready === false ? "No" : "N/A"]
        ].map(function (item) {
            return '<div><dt>' + escapeHTML(item[0]) + '</dt><dd>' + escapeHTML(item[1]) + '</dd></div>';
        }).join("");

        // --- Detail sections ---
        var connRO = (sqlite.conn_pool_stats && sqlite.conn_pool_stats.ro) || {};
        var connRW = (sqlite.conn_pool_stats && sqlite.conn_pool_stats.rw) || {};
        var oss = data.os || {};
        var rt = data.runtime || {};
        var snapStore = store.snapshot_store || {};

        var sections = [
            {
                title: "HTTP",
                rows: [
                    ["Bind Address", http.bind_addr],
                    ["Auth", http.auth],
                    ["TLS", http.tls ? http.tls.enabled : undefined]
                ]
            },
            {
                title: "Raft",
                rows: [
                    ["State", raft.state],
                    ["Term", raft.term],
                    ["Commit Index", raft.commit_index],
                    ["Applied Index", raft.applied_index],
                    ["Last Log Index", raft.last_log_index],
                    ["Last Log Term", raft.last_log_term],
                    ["Last Snapshot Index", raft.last_snapshot_index],
                    ["Last Snapshot Term", raft.last_snapshot_term],
                    ["Last Contact", raft.last_contact],
                    ["Num Peers", raft.num_peers],
                    ["Protocol Version", raft.protocol_version],
                    ["Voter", raft.voter],
                    ["Log Size", raft.log_size_friendly],
                    ["TLS", mux.tls]
                ]
            },
            {
                title: "SQLite",
                rows: [
                    ["Version", sqlite.version],
                    ["DB Size", sqlite.db_size_friendly],
                    ["WAL Size", sqlite.wal_size_friendly],
                    ["Path", sqlite.path],
                    ["Last Modified", sqlite.last_modified],
                    ["Page Size", sqlite.mem_stats ? sqlite.mem_stats.page_size : undefined],
                    ["Page Count", sqlite.mem_stats ? sqlite.mem_stats.page_count : undefined],
                    ["RW Connections (in-use / idle)", connRW.in_use !== undefined ? connRW.in_use + " / " + connRW.idle : undefined],
                    ["RO Connections (in-use / idle)", connRO.in_use !== undefined ? connRO.in_use + " / " + connRO.idle : undefined],
                    ["Extensions", Array.isArray(sqlite.extensions) ? (sqlite.extensions.length > 0 ? sqlite.extensions.join(", ") : "None") : undefined]
                ]
            },
            {
                title: "Store",
                rows: [
                    ["FSM Index", store.fsm_index],
                    ["FSM Term", store.fsm_term],
                    ["DB Applied Index", store.db_applied_index],
                    ["Ready", store.ready],
                    ["Apply Timeout", store.apply_timeout],
                    ["Election Timeout", store.election_timeout],
                    ["Heartbeat Timeout", store.heartbeat_timeout],
                    ["Snapshot Threshold", store.snapshot_threshold],
                    ["Snapshot Interval", store.snapshot_interval],
                    ["Trailing Logs", store.trailing_logs],
                    ["Data Directory", store.dir],
                    ["Directory Size", store.dir_size_friendly]
                ]
            },
            {
                title: "Snapshots",
                rows: [
                    ["Interval", store.snapshot_interval],
                    ["Threshold", store.snapshot_threshold],
                    ["Count", Array.isArray(snapStore.snapshots) ? snapStore.snapshots.length : undefined],
                    ["Snapshots", Array.isArray(snapStore.snapshots) ? (snapStore.snapshots.length > 0 ? snapStore.snapshots.join(", ") : "None") : undefined]
                ]
            },
            {
                title: "OS / Runtime",
                rows: [
                    ["Hostname", oss.hostname],
                    ["PID", oss.pid],
                    ["Executable", oss.executable],
                    ["Go Version", rt.version],
                    ["GOOS / GOARCH", rt.GOOS !== undefined ? rt.GOOS + " / " + rt.GOARCH : undefined],
                    ["GOMAXPROCS", rt.GOMAXPROCS],
                    ["Num CPU", rt.num_cpu],
                    ["Goroutines", rt.num_goroutine]
                ]
            }
        ];

        // Put the most useful node diagnostics first, followed by transport config.
        sections = sections.slice(2).concat(sections.slice(0, 2));
        var focusedSection = document.activeElement && document.activeElement.parentElement;
        var focusedTitle = focusedSection && focusedSection.getAttribute("data-section");
        var openSections = new Set(Array.from(detailSections.querySelectorAll("details[open]"), function (section) {
            return section.getAttribute("data-section");
        }));
        var html = "";
        sections.forEach(function (section) {
            html += '<details class="detail-section" data-section="' + escapeHTML(section.title) + '"' +
                (openSections.has(section.title) ? ' open' : '') + '>';
            html += '<summary class="detail-section-header">';
            html += '<span>' + escapeHTML(section.title) + '</span>';
            html += '<span class="arrow">&#9654;</span>';
            html += '</summary>';
            html += '<div class="detail-section-body"><table class="detail-table">';
            section.rows.forEach(function (row) {
                var val = row[1];
                var display;
                if (val === undefined || val === null) {
                    display = '<span style="color:var(--text-muted)">N/A</span>';
                } else if (typeof val === "boolean") {
                    display = escapeHTML(val ? "Yes" : "No");
                } else {
                    display = escapeHTML(String(val));
                }
                html += '<tr><td>' + escapeHTML(row[0]) + '</td><td>' + display + '</td></tr>';
            });
            html += '</table></div></details>';
        });
        detailSections.innerHTML = html;
        if (focusedTitle) {
            var focusedDetails = Array.from(detailSections.querySelectorAll("details")).find(function (section) {
                return section.getAttribute("data-section") === focusedTitle;
            });
            if (focusedDetails) focusedDetails.querySelector("summary").focus({ preventScroll: true });
        }
    }

    // --- Backup Tab ---

    var backupFormat = document.getElementById("backup-format");
    var backupTables = document.getElementById("backup-tables");
    var backupVacuum = document.getElementById("backup-vacuum");
    var backupCompress = document.getElementById("backup-compress");
    var backupNoLeader = document.getElementById("backup-noleader");
    var backupBtn = document.getElementById("backup-btn");
    var backupStatusDiv = document.getElementById("backup-status");

    function setBackupOption(option, disabled, title) {
        option.disabled = disabled;
        if (disabled) option.checked = false;
        option.parentNode.classList.toggle("disabled", disabled);
        option.parentNode.title = title;
    }

    function syncBackupSource(isLeader) {
        setBackupOption(backupNoLeader, isLeader, isLeader
            ? "This node is the leader and already serves backups directly."
            : "By default, backups come from the leader. Check this box to back up this node's database without forwarding the request.");
    }
    syncBackupSource(false);

    function openLinkedRoute() {
        var hashTab = window.location.hash.split("?")[0];
        if (hashTab === "#backup") {
            var params = new URLSearchParams(window.location.hash.split("?")[1] || "");
            backupNoLeader.checked = !backupNoLeader.disabled && params.get("noleader") === "1";
            showTab("backup");
        } else if (hashTab === "#node") {
            showTab("node");
        } else if (hashTab === "#monitoring") {
            showTab("monitoring");
        } else if (hashTab === "#home" || hashTab === "#status" || hashTab === "#topology" || hashTab === "#cluster") {
            showTab("status");
        }
    }
    openLinkedRoute();
    window.addEventListener("hashchange", openLinkedRoute);

    // Show/hide the tables field based on format selection, and disable
    // Vacuum for SQL text dumps, which do not support it.
    var tablesField = document.getElementById("tables-field");
    function syncBackupFormat() {
        var isSql = backupFormat.value === "sql";
        tablesField.style.display = isSql ? "" : "none";
        if (!isSql) backupTables.value = "";
        setBackupOption(backupVacuum, isSql, isSql ? "Vacuum of text dumps is not supported" : "");
    }
    backupFormat.addEventListener("change", syncBackupFormat);
    syncBackupFormat();

    backupBtn.addEventListener("click", function () {
        var params = [];
        var fmt = backupFormat.value;
        var filename = "backup";

        if (fmt) {
            params.push("fmt=" + fmt);
        }
        if (fmt === "sql") {
            filename += ".sql";
            var tables = backupTables.value.trim();
            if (tables) {
                params.push("tables=" + encodeURIComponent(tables));
            }
        } else {
            filename += ".sqlite3";
        }
        if (backupVacuum.checked) {
            params.push("vacuum");
        }
        if (backupCompress.checked) {
            params.push("compress");
            filename += ".gz";
        }
        if (backupNoLeader.checked) {
            params.push("noleader");
        }

        var url = "/db/backup";
        if (params.length > 0) {
            url += "?" + params.join("&");
        }

        backupBtn.disabled = true;
        backupStatusDiv.innerHTML = "";

        fetch(url)
            .then(function (resp) {
                if (!resp.ok) {
                    return resp.text().then(function (text) {
                        throw new Error(text || ("HTTP " + resp.status));
                    });
                }
                return resp.blob();
            })
            .then(function (blob) {
                var a = document.createElement("a");
                a.href = URL.createObjectURL(blob);
                a.download = filename;
                document.body.appendChild(a);
                a.click();
                document.body.removeChild(a);
                URL.revokeObjectURL(a.href);
                backupStatusDiv.innerHTML = '<span class="success">Backup downloaded successfully.</span>';
            })
            .catch(function (err) {
                backupStatusDiv.innerHTML = '<span class="error">Backup failed: ' + escapeHTML(err.message) + '</span>';
            })
            .finally(function () {
                backupBtn.disabled = false;
            });
    });

    // --- Restore Tab ---

    var restoreDropzone = document.getElementById("restore-dropzone");
    var restoreFileInput = document.getElementById("restore-file");
    var restorePickBtn = document.getElementById("restore-pick-btn");
    var restoreClearBtn = document.getElementById("restore-clear-btn");
    var restoreFileInfo = document.getElementById("restore-file-info");
    var restoreFileName = document.getElementById("restore-file-name");
    var restoreFileSize = document.getElementById("restore-file-size");
    var restoreFileType = document.getElementById("restore-file-type");
    var restoreMethodSpan = document.getElementById("restore-method");
    var restoreBtn = document.getElementById("restore-btn");
    var restoreProgress = document.getElementById("restore-progress");
    var restoreProgressFill = document.getElementById("restore-progress-fill");
    var restoreProgressText = document.getElementById("restore-progress-text");
    var restoreStatusDiv = document.getElementById("restore-status");

    var SQLITE_MAGIC = "SQLite format 3\x00";

    // Currently selected file and its detected attributes. Null when no file
    // is selected.
    var restoreSelection = null;
    var restoreGeneration = 0;
    var restoreBusy = false;
    var restoreCountdown = null;

    function cancelRestoreCountdown() {
        clearInterval(restoreCountdown);
        restoreCountdown = null;
    }

    function setRestoreBusy(busy) {
        restoreBusy = busy;
        restorePickBtn.disabled = busy;
        restoreFileInput.disabled = busy;
        restoreClearBtn.disabled = busy;
        restoreBtn.disabled = busy || !restoreSelection;
    }

    function formatBytes(n) {
        if (n < 1024) return n + " B";
        if (n < 1024 * 1024) return (n / 1024).toFixed(1) + " KB";
        if (n < 1024 * 1024 * 1024) return (n / (1024 * 1024)).toFixed(1) + " MB";
        return (n / (1024 * 1024 * 1024)).toFixed(2) + " GB";
    }

    function isSingleNodeCluster() {
        // This list includes non-voters. raft.num_peers counts only voting peers
        // and cannot establish whether /boot is allowed. Unknown uses /db/load.
        return !nodesStale && lastNodesData.length === 1;
    }

    async function prepareRestore(file) {
        var data = file;
        var bytes = new Uint8Array(await data.slice(0, SQLITE_MAGIC.length).arrayBuffer());
        var gzip = bytes[0] === 0x1f && bytes[1] === 0x8b;
        if (gzip) {
            if (typeof DecompressionStream === "undefined") {
                throw new Error("Decompress this gzip backup before selecting it in this browser.");
            }
            var stream = file.stream().pipeThrough(new DecompressionStream("gzip"));
            data = await new Response(stream).blob();
            bytes = new Uint8Array(await data.slice(0, SQLITE_MAGIC.length).arrayBuffer());
        }
        if (!bytes.length) throw new Error("The backup is empty.");
        var kind = String.fromCharCode.apply(null, bytes) === SQLITE_MAGIC ? "sqlite" : "sql";
        return { file: file, data: data, kind: kind, gzip: gzip };
    }

    function pickMethod(fileKind) {
        // SQL dumps always use /db/load (text/plain).
        if (fileKind === "sql") {
            return { endpoint: "/db/load", contentType: "text/plain", label: "load (SQL dump)" };
        }
        // SQLite binary: prefer /boot on a single-node cluster.
        if (isSingleNodeCluster()) {
            return { endpoint: "/boot", contentType: "application/octet-stream", label: "boot (single-node)" };
        }
        return { endpoint: "/db/load", contentType: "application/octet-stream", label: "load (cluster)" };
    }

    function clearRestoreSelection() {
        cancelRestoreCountdown();
        restoreGeneration++;
        restoreSelection = null;
        restoreFileInput.value = "";
        restoreDropzone.classList.remove("has-file");
        restoreFileInfo.classList.add("hidden");
        restoreBtn.disabled = true;
        restoreStatusDiv.innerHTML = "";
        restoreProgress.classList.add("hidden");
        restoreProgressFill.style.width = "0%";
        restoreProgressText.textContent = "0%";
    }

    function setRestoreFile(file) {
        if (restoreBusy) return;
        clearRestoreSelection();
        if (!file) return;
        // A later selection or Clear may win while the file header is being read.
        var generation = restoreGeneration;
        restoreStatusDiv.textContent = "Reading backup…";
        prepareRestore(file).then(function (selection) {
            if (generation !== restoreGeneration) return;
            restoreStatusDiv.textContent = "";
            restoreSelection = selection;
            selection.method = pickMethod(selection.kind);
            restoreFileName.textContent = file.name;
            restoreFileSize.textContent = "(" + formatBytes(file.size) + ")";
            restoreFileType.textContent = (selection.kind === "sqlite" ? "SQLite binary" : "SQL dump") +
                (selection.gzip ? " (gzip)" : "");
            restoreMethodSpan.textContent = selection.method.label;
            restoreDropzone.classList.add("has-file");
            restoreFileInfo.classList.remove("hidden");
            restoreBtn.disabled = false;
        }).catch(function (err) {
            if (generation !== restoreGeneration) return;
            restoreStatusDiv.innerHTML = '<span class="error">Could not read file: ' + escapeHTML(err.message) + '</span>';
        });
    }

    restorePickBtn.addEventListener("click", function () {
        restoreFileInput.click();
    });

    restoreFileInput.addEventListener("change", function () {
        if (restoreFileInput.files && restoreFileInput.files[0]) {
            setRestoreFile(restoreFileInput.files[0]);
        }
    });

    restoreClearBtn.addEventListener("click", function (e) {
        e.stopPropagation();
        clearRestoreSelection();
    });

    ["dragenter", "dragover"].forEach(function (ev) {
        restoreDropzone.addEventListener(ev, function (e) {
            e.preventDefault();
            e.stopPropagation();
            restoreDropzone.classList.add("dragover");
        });
    });
    ["dragleave", "drop"].forEach(function (ev) {
        restoreDropzone.addEventListener(ev, function (e) {
            e.preventDefault();
            e.stopPropagation();
            restoreDropzone.classList.remove("dragover");
        });
    });
    restoreDropzone.addEventListener("drop", function (e) {
        if (e.dataTransfer && e.dataTransfer.files && e.dataTransfer.files[0]) {
            setRestoreFile(e.dataTransfer.files[0]);
        }
    });

    restoreBtn.addEventListener("click", function () {
        if (restoreBusy || !restoreSelection) return;
        var sel = restoreSelection;
        // Membership may have refreshed since the file was selected.
        sel.method = pickMethod(sel.kind);
        restoreMethodSpan.textContent = sel.method.label;

        var confirmMsg = "Restore from \"" + sel.file.name + "\" via " + sel.method.label + "?\n\n" +
            "This replaces ALL existing data in the database. This action cannot be undone.";
        if (!window.confirm(confirmMsg)) return;

        cancelRestoreCountdown();
        setRestoreBusy(true);
        restoreStatusDiv.innerHTML = "";
        restoreProgress.classList.remove("hidden");
        restoreProgressFill.classList.remove("processing");
        restoreProgressFill.style.width = "0%";
        restoreProgressText.textContent = "0%";

        var processingTimer = null;
        var processingStart = 0;
        var inProcessingPhase = false;

        function stopProcessingTimer() {
            if (processingTimer !== null) {
                clearInterval(processingTimer);
                processingTimer = null;
            }
            restoreProgressFill.classList.remove("processing");
            inProcessingPhase = false;
        }

        function startProcessingPhase() {
            if (inProcessingPhase) return;
            inProcessingPhase = true;
            processingStart = Date.now();
            restoreProgressFill.style.width = "100%";
            restoreProgressFill.classList.add("processing");
            var updateText = function () {
                var secs = Math.floor((Date.now() - processingStart) / 1000);
                var mm = Math.floor(secs / 60);
                var ss = String(secs % 60).padStart(2, "0");
                restoreProgressText.textContent = "Processing… " + mm + ":" + ss;
            };
            updateText();
            processingTimer = setInterval(updateText, 1000);
        }

        var xhr = new XMLHttpRequest();
        xhr.open("POST", sel.method.endpoint);
        xhr.setRequestHeader("Content-Type", sel.method.contentType);

        xhr.upload.addEventListener("progress", function (e) {
            if (inProcessingPhase) return;
            if (e.lengthComputable) {
                var pct = Math.round((e.loaded / e.total) * 100);
                restoreProgressFill.style.width = pct + "%";
                restoreProgressText.textContent = pct + "%";
                if (e.loaded >= e.total) {
                    startProcessingPhase();
                }
            }
        });

        // Multiple events can signal upload completion; the guard flag in
        // startProcessingPhase ensures only the first one takes effect.
        xhr.upload.addEventListener("load", startProcessingPhase);
        xhr.upload.addEventListener("loadend", startProcessingPhase);

        xhr.addEventListener("load", function () {
            stopProcessingTimer();
            setRestoreBusy(false);

            var responseError = xhr.status === 200 ? ConsoleAPI.restoreError(sel.method.endpoint, xhr.responseText) : null;
            if (xhr.status === 200 && !responseError) {
                restoreProgressFill.style.width = "100%";
                restoreProgressText.textContent = "100%";
                var methodLabel = escapeHTML(sel.method.label);
                var secs = 10;
                var renderCountdown = function () {
                    restoreStatusDiv.innerHTML = '<span class="success">Restore completed successfully via ' + methodLabel +
                        '. <span class="restore-countdown">Returning to console home in ' + secs + '…</span></span>';
                };
                renderCountdown();
                restoreCountdown = setInterval(function () {
                    secs--;
                    if (secs <= 0) {
                        cancelRestoreCountdown();
                        // Only auto-navigate if the user is still on the
                        // Restore tab; otherwise leave them where they are.
                        var restoreSection = document.getElementById("restore");
                        if (restoreSection && restoreSection.classList.contains("active")) {
                            clearRestoreSelection();
                            showStatus();
                        }
                        return;
                    }
                    renderCountdown();
                }, 1000);
                return;
            }

            var msg;
            if (responseError) {
                msg = responseError;
            } else if (xhr.status === 400) {
                msg = "bad file (server rejected the upload as not a valid SQLite database or SQL dump)";
            } else {
                msg = xhr.responseText || ("HTTP " + xhr.status);
            }
            clearRestoreSelection();
            restoreStatusDiv.innerHTML = '<span class="error">Restore failed: ' + escapeHTML(msg) + '</span>';
        });

        xhr.addEventListener("error", function () {
            stopProcessingTimer();
            setRestoreBusy(false);
            clearRestoreSelection();
            restoreStatusDiv.innerHTML = '<span class="error">Restore failed: network error</span>';
        });

        xhr.addEventListener("abort", function () {
            stopProcessingTimer();
            setRestoreBusy(false);
            clearRestoreSelection();
            restoreStatusDiv.innerHTML = '<span class="error">Restore aborted</span>';
        });

        xhr.send(sel.data);
    });

    // --- Schema Tab ---

    var schemaContent = document.getElementById("schema-content");
    var schemaRefreshBtn = document.getElementById("schema-refresh-btn");
    var schemaLastUpdated = document.getElementById("schema-last-updated");

    // table_xinfo includes generated columns (2 and 3). Exclude only the
    // hidden columns of virtual tables (1), which SELECT * also omits.
    var SCHEMA_TABLES_QUERY = "SELECT m.name AS table_name, m.sql AS table_sql, p.name AS column_name, " +
        "p.type, p.\"notnull\" AS not_null, p.dflt_value, p.pk, p.hidden " +
        "FROM sqlite_master m JOIN pragma_table_xinfo(m.name) p " +
        "WHERE m.type = 'table' AND p.hidden <> 1 ORDER BY m.name, p.cid";
    var SCHEMA_OBJECTS_QUERY = "SELECT name, type, tbl_name, sql FROM sqlite_master WHERE type IN ('index', 'trigger') AND sql IS NOT NULL ORDER BY type, tbl_name, name";
    var SCHEMA_COUNT_ROWS_KEY = "rqlite_schema_count_rows";

    function shouldCountRows() {
        return readSetting(SCHEMA_COUNT_ROWS_KEY) === "true";
    }

    schemaRefreshBtn.addEventListener("click", loadSchema);

    function slugify(s) {
        return String(s).toLowerCase().replace(/[^a-z0-9]+/g, "-").replace(/^-+|-+$/g, "");
    }

    function captureSchemaOpenStates() {
        var states = {};
        schemaContent.querySelectorAll(".schema-section").forEach(function (sec) {
            if (sec.id) {
                states[sec.id] = sec.classList.contains("open");
            }
        });
        return states;
    }

    function loadSchema() {
        schemaRefreshBtn.disabled = true;
        var openStates = captureSchemaOpenStates();
        schemaContent.innerHTML = '<div class="schema-loading">Loading schema...</div>';

        apiRequest("POST", "/db/query?associative", [SCHEMA_TABLES_QUERY, SCHEMA_OBJECTS_QUERY])
            .then(function (resp) {
                var tableNames = ConsoleSchema.tableNames(resp.data);
                if (tableNames.length === 0 || !shouldCountRows()) {
                    renderSchema(resp.data, new Map(), openStates);
                    schemaLastUpdated.textContent = "Last updated: " + formatTimeOfDay();
                    return;
                }
                var countQueries = tableNames.map(function (n) {
                    return "SELECT COUNT(*) FROM " + sqlQuoteIdent(n);
                });
                return apiRequest("POST", "/db/query?level=none", countQueries)
                    .then(function (cresp) {
                        var results = (cresp.data && cresp.data.results) || [];
                        renderSchema(resp.data, ConsoleSchema.rowCounts(tableNames, results), openStates);
                        schemaLastUpdated.textContent = "Last updated: " + formatTimeOfDay();
                    }, function () {
                        renderSchema(resp.data, new Map(), openStates);
                        schemaLastUpdated.textContent = "Last updated: " + formatTimeOfDay();
                    });
            })
            .catch(function (err) {
                schemaContent.innerHTML = '<div class="result-error">' + escapeHTML(err.message) + '</div>';
            })
            .finally(function () {
                schemaRefreshBtn.disabled = false;
            });
    }

    // rowCounts is a Map from table name to row count.
    function renderSchema(data, rowCounts, openStates) {
        rowCounts = rowCounts || new Map();
        openStates = openStates || {};
        function openClass(anchor, defaultOpen) {
            var isOpen = Object.prototype.hasOwnProperty.call(openStates, anchor)
                ? openStates[anchor]
                : defaultOpen;
            return isOpen ? " open" : "";
        }
        if (!data || !data.results || data.results.length === 0) {
            schemaContent.innerHTML = '<div class="result-error">No results returned</div>';
            return;
        }
        var tableResult = data.results[0] || {};
        var objectResult = data.results[1] || {};
        if (tableResult.error) {
            schemaContent.innerHTML = '<div class="result-error">' + escapeHTML(tableResult.error) + '</div>';
            return;
        }

        var tables = ConsoleSchema.tables(tableResult.rows);

        // Group indexes and triggers by type.
        var indexes = [];
        var triggers = [];
        (objectResult.rows || []).forEach(function (row) {
            if (row.type === "index") indexes.push(row);
            else if (row.type === "trigger") triggers.push(row);
        });

        if (tables.length === 0 && indexes.length === 0 && triggers.length === 0) {
            schemaContent.innerHTML = '<div class="schema-empty">No tables, indexes, or triggers found.</div>';
            return;
        }

        var html = "";

        html += '<div class="schema-actions">';
        html += '<button type="button" class="schema-expand-all">Expand all</button>';
        html += '<button type="button" class="schema-collapse-all">Collapse all</button>';
        html += '<label class="schema-count-toggle" title="Run COUNT(*) on every table when loading the schema">';
        html += '<input type="checkbox" class="schema-count-rows"' + (shouldCountRows() ? ' checked' : '') + '> Count rows';
        html += '</label>';
        html += '</div>';

        // Tables.
        tables.forEach(function (t) {
            var tableName = t.name;
            var anchor = "schema-table-" + slugify(tableName);
            html += '<div class="detail-section schema-section' + openClass(anchor, true) + '" id="' + escapeHTML(anchor) + '">';
            html += '<div class="detail-section-header">';
            html += '<span class="schema-table-heading"><span><span class="schema-kind">table</span> ' + escapeHTML(tableName);
            var columnsStr = t.columns.length + ' column' + (t.columns.length === 1 ? '' : 's');
            html += ' <span class="schema-count">(' + escapeHTML(columnsStr);
            if (rowCounts.has(tableName)) {
                var rc = rowCounts.get(tableName);
                if (rc instanceof ConsoleUtils.ExactNumber) rc = BigInt(rc.literal);
                var rowsStr = rc.toLocaleString() + ' row' + (rc === 1 ? '' : 's');
                html += ', <span class="schema-rowcount-text" title="Row count read with &#39;none&#39; consistency &mdash; may be slightly stale">' + escapeHTML(rowsStr) + '</span>';
            }
            html += ')</span></span>';
            html += '<button class="schema-view-rows" type="button" data-table-name="' + escapeHTML(tableName) + '"';
            html += ' aria-label="Preview first 100 rows from ' + escapeHTML(tableName) + '" title="Preview first 100 rows">';
            html += '<svg viewBox="0 0 24 24" aria-hidden="true"><path d="M2 12s3.5-6 10-6 10 6 10 6-3.5 6-10 6S2 12 2 12Z"></path><circle cx="12" cy="12" r="2.5"></circle></svg>';
            html += '</button></span>';
            html += '<span class="arrow">&#9654;</span>';
            html += '</div>';
            html += '<div class="detail-section-body">';
            html += '<table class="result-table schema-columns"><thead><tr>';
            html += '<th>Column</th>';
            html += '<th>Type</th>';
            html += '<th class="schema-center">Not Null</th>';
            html += '<th class="schema-center">Default</th>';
            html += '</tr></thead><tbody>';
            t.columns.forEach(function (col) {
                html += '<tr' + (col.pk ? ' class="schema-pk-row"' : '') + '>';
                html += '<td>' + escapeHTML(col.column_name);
                if (col.pk) {
                    html += ' <span class="schema-pk-badge" title="Primary key">&#128273;</span>';
                }
                html += '</td>';
                html += '<td>' + escapeHTML(col.type) + '</td>';
                html += '<td class="schema-center">' + (col.not_null
                    ? '<span class="schema-check" title="Value may not be NULL">&#10003;</span>'
                    : '<span class="schema-dash" title="Value may be NULL">&mdash;</span>') + '</td>';
                if (col.hidden === 2 || col.hidden === 3) {
                    html += '<td class="schema-center">Generated (' + (col.hidden === 2 ? "virtual" : "stored") + ')</td>';
                } else if (col.dflt_value === null || col.dflt_value === undefined) {
                    if (col.not_null) {
                        html += '<td class="schema-center"><span class="schema-dash" title="No default; value required on insert">&mdash;</span></td>';
                    } else {
                        html += '<td class="schema-center null-value">NULL</td>';
                    }
                } else {
                    html += '<td class="schema-center">' + escapeHTML(col.dflt_value) + '</td>';
                }
                html += '</tr>';
            });
            html += '</tbody></table>';
            html += '<div class="schema-sql-block">';
            html += '<div class="schema-sql-actions">';
            if (t.sql) {
                html += '<button class="schema-sql-toggle" type="button">Show CREATE TABLE</button>';
            } else {
                html += '<span></span>';
            }
            html += '<button class="schema-drop-table" type="button" data-table-name="' + escapeHTML(tableName) + '">Drop table</button>';
            html += '</div>';
            if (t.sql) {
                html += '<div class="schema-sql-wrapper hidden">';
                html += '<button type="button" class="schema-sql-copy" title="Copy to clipboard">&#x2398;</button>';
                html += '<pre class="schema-sql">' + escapeHTML(t.sql) + '</pre>';
                html += '</div>';
            }
            html += '</div>';
            html += '</div></div>';
        });

        // Indexes.
        indexes.forEach(function (idx) {
            var anchor = "schema-index-" + slugify(idx.name);
            html += '<div class="detail-section schema-section' + openClass(anchor, false) + '" id="' + escapeHTML(anchor) + '">';
            html += '<div class="detail-section-header">';
            html += '<span><span class="schema-kind">index</span> ' + escapeHTML(idx.name);
            html += ' <span class="schema-count">on ' + escapeHTML(idx.tbl_name) + '</span></span>';
            html += '<span class="arrow">&#9654;</span>';
            html += '</div>';
            html += '<div class="detail-section-body">';
            html += '<pre class="schema-sql">' + escapeHTML(idx.sql) + '</pre>';
            html += '<div class="schema-sql-block">';
            html += '<div class="schema-sql-actions">';
            html += '<span></span>';
            html += '<button class="schema-drop-index" type="button" data-index-name="' + escapeHTML(idx.name) + '">Drop index</button>';
            html += '</div>';
            html += '</div>';
            html += '</div></div>';
        });

        // Triggers.
        triggers.forEach(function (trg) {
            var anchor = "schema-trigger-" + slugify(trg.name);
            html += '<div class="detail-section schema-section' + openClass(anchor, false) + '" id="' + escapeHTML(anchor) + '">';
            html += '<div class="detail-section-header">';
            html += '<span><span class="schema-kind">trigger</span> ' + escapeHTML(trg.name);
            html += ' <span class="schema-count">on ' + escapeHTML(trg.tbl_name) + '</span></span>';
            html += '<span class="arrow">&#9654;</span>';
            html += '</div>';
            html += '<div class="detail-section-body">';
            html += '<pre class="schema-sql">' + escapeHTML(trg.sql) + '</pre>';
            html += '</div></div>';
        });

        schemaContent.innerHTML = html;
    }

    function sqlQuoteIdent(name) {
        return '"' + String(name).replace(/"/g, '""') + '"';
    }

    function viewFirstRows(tableName) {
        showTab("query");
        if (executeBtn.disabled) return;
        sqlInput.value = "SELECT *\nFROM " + sqlQuoteIdent(tableName) + "\nLIMIT 100;";
        autoGrow();
        executeQuery();
        window.scrollTo(0, 0);
    }

    function dropTable(tableName, btn) {
        btn.disabled = true;
        var sql = "DROP TABLE " + sqlQuoteIdent(tableName);
        apiRequest("POST", "/db/execute", [sql])
            .then(function (resp) {
                var results = (resp.data && resp.data.results) || [];
                var err = results[0] && results[0].error;
                if (err) {
                    window.alert("Failed to drop table \"" + tableName + "\": " + err);
                    btn.disabled = false;
                    return;
                }
                loadSchema();
            })
            .catch(function (err) {
                window.alert("Failed to drop table \"" + tableName + "\": " + err.message);
                btn.disabled = false;
            });
    }

    function dropIndex(indexName, btn) {
        btn.disabled = true;
        var sql = "DROP INDEX " + sqlQuoteIdent(indexName);
        apiRequest("POST", "/db/execute", [sql])
            .then(function (resp) {
                var results = (resp.data && resp.data.results) || [];
                var err = results[0] && results[0].error;
                if (err) {
                    window.alert("Failed to drop index \"" + indexName + "\": " + err);
                    btn.disabled = false;
                    return;
                }
                loadSchema();
            })
            .catch(function (err) {
                window.alert("Failed to drop index \"" + indexName + "\": " + err.message);
                btn.disabled = false;
            });
    }

    schemaContent.addEventListener("change", function (e) {
        var t = e.target;
        if (t && t.classList && t.classList.contains("schema-count-rows")) {
            writeSetting(SCHEMA_COUNT_ROWS_KEY, t.checked ? "true" : "false");
            loadSchema();
        }
    });

    schemaContent.addEventListener("click", function (e) {
        var btn = e.target.closest && e.target.closest("button");
        if (btn && btn.classList.contains("schema-view-rows")) {
            var browseTableName = btn.getAttribute("data-table-name");
            if (!browseTableName) return;
            viewFirstRows(browseTableName);
            return;
        }

        var header = e.target.closest && e.target.closest(".detail-section-header");
        if (header && schemaContent.contains(header)) {
            header.parentElement.classList.toggle("open");
            return;
        }

        if (!btn || !schemaContent.contains(btn)) return;

        if (btn.classList.contains("schema-sql-toggle")) {
            var block = btn.closest(".schema-sql-block");
            var wrapper = block ? block.querySelector(".schema-sql-wrapper") : null;
            if (!wrapper) return;
            if (wrapper.classList.contains("hidden")) {
                wrapper.classList.remove("hidden");
                btn.textContent = "Hide CREATE TABLE";
            } else {
                wrapper.classList.add("hidden");
                btn.textContent = "Show CREATE TABLE";
            }
            return;
        }

        if (btn.classList.contains("schema-sql-copy")) {
            var wrap = btn.closest(".schema-sql-wrapper");
            var preEl = wrap ? wrap.querySelector(".schema-sql") : null;
            if (!preEl) return;
            copyToClipboard(preEl.textContent).then(function () {
                btn.textContent = "✔";
                setTimeout(function () { btn.innerHTML = "⎘"; }, 1500);
            }, function () {
                btn.title = "Copy not supported in this context";
                btn.textContent = "✘";
                setTimeout(function () { btn.innerHTML = "⎘"; }, 1500);
            });
            return;
        }

        if (btn.classList.contains("schema-drop-table")) {
            var tableName = btn.getAttribute("data-table-name");
            if (!tableName) return;
            var ok = window.confirm("Drop table \"" + tableName + "\"?\n\nThis permanently deletes the table and all its data. This action cannot be undone.");
            if (!ok) return;
            dropTable(tableName, btn);
            return;
        }

        if (btn.classList.contains("schema-drop-index")) {
            var indexName = btn.getAttribute("data-index-name");
            if (!indexName) return;
            var okIdx = window.confirm("Drop index \"" + indexName + "\"?\n\nThis action cannot be undone.");
            if (!okIdx) return;
            dropIndex(indexName, btn);
            return;
        }


        if (btn.classList.contains("schema-expand-all")) {
            schemaContent.querySelectorAll(".schema-section").forEach(function (s) {
                s.classList.add("open");
            });
            return;
        }

        if (btn.classList.contains("schema-collapse-all")) {
            schemaContent.querySelectorAll(".schema-section").forEach(function (s) {
                s.classList.remove("open");
            });
            return;
        }
    });
})();
