/* Export a monitoring chart from the same sample window and SVG the console displays. */
(function (root) {
    "use strict";

    var units = { rate: "per second", bytesRate: "bytes/s", bytes: "bytes", count: "count", us: "µs", ms: "ms" };

    function csv(plot, kind) {
        var headers = plot.series.map(function (s) {
            var label = s.def.label.replace(/\/s$/, "").replace(/"/g, '""');
            return '"' + label + " (" + units[kind] + ')"';
        });
        var rows = ["timestamp," + headers.join(",")];
        for (var i = plot.first; i < plot.samples.length; i++) {
            var sample = plot.samples[i];
            // Preserve RFC 3339 precision but normalize other parseable date strings.
            var timestamp = /^\d{4}-\d\d-\d\dT[\d:.+-]+Z?$/.test(sample.rawTimestamp)
                ? sample.rawTimestamp : new Date(sample.t).toISOString();
            var values = plot.series.map(function (s) { return s.points[i].v; });
            // Array.join leaves missing measurements blank and preserves zeroes.
            rows.push([timestamp].concat(values).join(","));
        }
        return rows.join("\r\n") + "\r\n";
    }

    // A standalone SVG cannot inherit the console stylesheet or its theme variables.
    function svg(card, nodeId, format) {
        var source = card.plot.svg;
        var chart = source.cloneNode(true);
        var elements = source.querySelectorAll("*");
        chart.querySelectorAll("*").forEach(function (el, i) {
            var style = getComputedStyle(elements[i]);
            el.removeAttribute("style");
            if (el.matches(".mon-hover-layer, .mon-hover-dot, .mon-crosshair")) {
                el.remove();
            } else if (el.matches("stop")) {
                el.setAttribute("stop-color", style.stopColor);
            } else if (el.matches("line, path, circle, text")) {
                // Keep the local gradient reference on the filled area.
                if (!el.matches(".mon-area")) el.setAttribute("fill", style.fill);
                ["stroke", "stroke-width", "stroke-dasharray", "stroke-linecap", "stroke-linejoin"].forEach(function (key) {
                    el.setAttribute(key, style.getPropertyValue(key));
                });
                if (el.matches("text")) {
                    el.setAttribute("font-size", style.fontSize);
                    el.setAttribute("text-anchor", style.textAnchor);
                }
            }
        });

        var theme = getComputedStyle(card.el);
        var width = source.viewBox.baseVal.width;
        var height = source.viewBox.baseVal.height;
        var totalHeight = height + 60 + Math.ceil(card.plot.series.length / 2) * 17;
        var output = document.createElementNS(source.namespaceURI, "svg");
        function add(tag, attrs, text, parent) {
            var el = document.createElementNS(source.namespaceURI, tag);
            Object.keys(attrs).forEach(function (key) { el.setAttribute(key, attrs[key]); });
            if (text !== undefined) el.textContent = text;
            (parent || output).appendChild(el);
            return el;
        }
        output.setAttribute("viewBox", "0 0 " + width + " " + totalHeight);
        output.setAttribute("width", width * 2);
        output.setAttribute("height", totalHeight * 2);
        output.setAttribute("font-family", "Arial, sans-serif");
        output.setAttribute("fill", theme.color);
        add("title", {}, card.def.title);
        add("rect", { width: width, height: totalHeight, fill: theme.backgroundColor });
        add("text", { x: 15, y: 20, "font-size": 14, "font-weight": 600 }, card.def.title);
        var samples = card.plot.samples;
        var latest = samples[samples.length - 1];
        var label = nodeId ? "Node " + nodeId : "rqlite";
        var tz = Intl.DateTimeFormat().resolvedOptions().timeZone;
        if (latest) label += " · " + new Date(latest.t).toLocaleString() + (tz ? " · " + tz : "");
        add("text", { x: 15, y: 36, "font-size": 10 }, label);
        chart.setAttribute("y", 45);
        chart.setAttribute("width", width);
        chart.setAttribute("height", height);
        chart.setAttribute("overflow", "visible");
        output.appendChild(chart);
        var swatches = card.legend.querySelectorAll('[aria-pressed="true"] .mon-swatch');
        card.plot.series.forEach(function (s, i) {
            var x = 15 + (i % 2) * width / 2;
            var y = height + 62 + Math.floor(i / 2) * 17;
            var value = latest ? format(s.points[s.points.length - 1].v) : "—";
            add("rect", { x: x, y: y - 8, width: 8, height: 8, rx: 2, fill: getComputedStyle(swatches[i]).backgroundColor });
            var entry = add("text", { x: x + 13, y: y, "font-size": 11 });
            add("tspan", {}, s.def.label, entry);
            add("tspan", { dx: 6, "font-weight": 600 }, value, entry);
        });
        return new Blob([new XMLSerializer().serializeToString(output)], { type: "image/svg+xml" });
    }

    function download(blob, filename) {
        var link = document.createElement("a");
        link.download = filename;
        link.href = URL.createObjectURL(blob);
        link.click();
        setTimeout(function () { URL.revokeObjectURL(link.href); }, 60000);
    }

    async function png(blob) {
        var image = new Image();
        image.src = URL.createObjectURL(blob);
        try {
            await image.decode();
            var canvas = document.createElement("canvas");
            canvas.width = image.naturalWidth;
            canvas.height = image.naturalHeight;
            canvas.getContext("2d").drawImage(image, 0, 0);
            return await new Promise(function (resolve, reject) {
                canvas.toBlob(function (result) {
                    if (result) resolve(result);
                    else reject(new Error("Unable to encode chart"));
                }, "image/png");
            });
        } finally {
            URL.revokeObjectURL(image.src);
        }
    }

    var api = { csv: csv, svg: svg, download: download, png: png };
    if (typeof module !== "undefined" && module.exports) module.exports = api;
    else root.MonitoringExport = api;
})(typeof window !== "undefined" ? window : this);
