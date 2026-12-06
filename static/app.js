/* Hearthwise web UI — vanilla JS, no dependencies, no build step.
 *
 * The pages are server-rendered; this script adds:
 *   - dashboard: 5s polling of /v1/entities, click-to-toggle controls
 *   - energy:    per-entity /v1/history charts + /v1/metrics rollup chart,
 *                rendered as inline SVG (no chart library)
 *   - automations: "Run now" buttons hitting /v1/automations/{name}/run
 *
 * Auth: the browser session cookie (HttpOnly, set by /login) is sent
 * automatically on same-origin requests; the API accepts it like a bearer
 * token. Nothing secret lives in this file.
 */
(function () {
  "use strict";

  var page = document.body.getAttribute("data-page");
  if (page === "dashboard") initDashboard();
  else if (page === "energy") initEnergy();
  else if (page === "automations") initAutomations();

  // ---------- shared helpers ----------

  function esc(s) {
    return String(s == null ? "" : s)
      .replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;")
      .replace(/"/g, "&quot;").replace(/'/g, "&#39;");
  }

  function fetchJson(url, opts) {
    return fetch(url, opts).then(function (r) {
      if (!r.ok) throw new Error("HTTP " + r.status);
      return r.json();
    });
  }

  function setConn(online) {
    var el = document.getElementById("conn");
    if (!el) return;
    el.className = "conn " + (online ? "online" : "offline");
    var label = document.getElementById("conn-label");
    if (label) label.textContent = online ? "live" : "offline";
  }

  function domainOf(entityId) {
    var i = String(entityId).indexOf(".");
    return i > 0 ? String(entityId).slice(0, i) : "other";
  }

  // Human-readable state for a card. Mirrors the server-side labeling.
  function stateLabel(e) {
    var d = domainOf(e.entity_id);
    var st = e.state;
    if (d === "lock") return st === "on" ? "unlocked" : st === "off" ? "locked" : st;
    if (d === "cover") return st === "on" ? "open" : st === "off" ? "closed" : st;
    if (e.value != null) {
      var v = e.value;
      var num = Math.abs(v) >= 100 ? String(Math.round(v)) : String(Math.round(v * 100) / 100);
      return e.unit ? num + " " + e.unit : num;
    }
    return st;
  }

  // Value to send when a control is clicked (mirrors Entities::set vocabulary:
  // on/1/true/open/unlock -> on ; off/0/false/closed/lock -> off).
  function toggleValue(e) {
    var d = domainOf(e.entity_id);
    var on = e.state === "on";
    if (d === "cover") return on ? "closed" : "open";
    if (d === "lock") return on ? "lock" : "unlock";
    return on ? "off" : "on";
  }

  function isControl(e) {
    var d = domainOf(e.entity_id);
    return d === "light" || d === "switch" || d === "cover" || d === "lock";
  }

  // ---------- dashboard ----------

  var DOMAIN_ORDER = ["light", "switch", "cover", "lock", "binary_sensor", "sensor"];
  var DOMAIN_LABEL = {
    light: "Lights", switch: "Switches", cover: "Covers", lock: "Locks",
    binary_sensor: "Binary sensors", sensor: "Sensors"
  };

  function initDashboard() {
    var grid = document.getElementById("entity-grid");

    function poll() {
      fetchJson("/v1/entities")
        .then(function (data) {
          setConn(true);
          render(grid, data.entities || []);
        })
        .catch(function () { setConn(false); });
    }

    grid.addEventListener("click", function (ev) {
      var card = ev.target.closest ? ev.target.closest("button.card[data-entity-id]") : null;
      if (!card || card.disabled) return;
      var id = card.getAttribute("data-entity-id");
      var value = card.getAttribute("data-toggle-value");
      card.disabled = true;
      fetchJson("/v1/entities/" + encodeURIComponent(id) + "/command", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ value: value })
      }).then(function () {
        poll(); // refresh from the source of truth instead of guessing
      }).catch(function () { /* next poll will retry the view */ })
        .then(function () { card.disabled = false; });
    });

    poll();
    setInterval(poll, 5000);
  }

  function render(grid, entities) {
    var groups = {};
    entities.forEach(function (e) {
      var d = domainOf(e.entity_id);
      (groups[d] = groups[d] || []).push(e);
    });
    var domains = DOMAIN_ORDER.filter(function (d) { return groups[d]; })
      .concat(Object.keys(groups).filter(function (d) {
        return DOMAIN_ORDER.indexOf(d) < 0;
      }).sort());

    if (!domains.length) {
      grid.innerHTML = '<p class="empty">No entities registered yet. They appear ' +
        "as MQTT discovery or module entities arrive.</p>";
      return;
    }

    var html = "";
    domains.forEach(function (d) {
      var list = groups[d].slice().sort(function (a, b) {
        return (a.display_name || a.entity_id).localeCompare(b.display_name || b.entity_id);
      });
      html += '<section class="domain-group"><h2>' + esc(DOMAIN_LABEL[d] || d) +
        ' <span class="muted">(' + list.length + ")</span></h2><div class=\"cards\">";
      list.forEach(function (e) {
        var label = stateLabel(e);
        var on = e.state === "on";
        if (isControl(e)) {
          html += '<button class="card' + (on ? " is-on" : "") +
            '" data-entity-id="' + esc(e.entity_id) +
            '" data-toggle-value="' + esc(toggleValue(e)) + '">' +
            '<span class="card-name">' + esc(e.display_name || e.entity_id) + "</span>" +
            '<span class="card-state">' + esc(label) + "</span></button>";
        } else {
          html += '<div class="card readonly' + (on ? " is-on" : "") +
            '" data-entity-id="' + esc(e.entity_id) + '">' +
            '<span class="card-name">' + esc(e.display_name || e.entity_id) + "</span>" +
            '<span class="card-state">' + esc(label) + "</span></div>";
        }
      });
      html += "</div></section>";
    });
    grid.innerHTML = html;
  }

  // ---------- energy ----------

  var RANGES = {
    "1h": { seconds: 3600, granularity: "raw" },
    "6h": { seconds: 21600, granularity: "raw" },
    "24h": { seconds: 86400, granularity: "raw" },
    "7d": { seconds: 604800, granularity: "hour" },
    "30d": { seconds: 2592000, granularity: "day" }
  };

  function initEnergy() {
    var entitySelect = document.getElementById("entity-select");
    var rangeSelect = document.getElementById("range-select");
    var metricSelect = document.getElementById("metric-select");
    var charts = document.getElementById("charts");
    var chartCount = 0;

    fetchJson("/v1/entities")
      .then(function (data) {
        setConn(true);
        var entities = data.entities || [];
        updateStats(entities);
        var numeric = entities.filter(function (e) { return e.value != null; });
        numeric.forEach(function (e) {
          var opt = document.createElement("option");
          opt.value = e.entity_id;
          opt.textContent = (e.display_name || e.entity_id) +
            (e.unit ? " (" + e.unit + ")" : "");
          entitySelect.appendChild(opt);
        });
        if (!numeric.length) {
          entitySelect.innerHTML = '<option value="">no numeric entities</option>';
        }
      })
      .catch(function () { setConn(false); });

    document.getElementById("add-chart").addEventListener("click", function () {
      var id = entitySelect.value;
      if (!id) return;
      chartCount += 1;
      var box = document.createElement("div");
      box.className = "chart-box";
      box.innerHTML = '<h2>' + esc(id) +
        ' <button class="link-btn" data-remove="' + chartCount + '">remove</button></h2>' +
        '<div class="chart-slot"><div class="chart-msg">loading…</div></div>';
      charts.appendChild(box);
      box.querySelector("[data-remove]").addEventListener("click", function () {
        box.remove();
      });
      loadHistoryChart(box.querySelector(".chart-slot"), id, rangeSelect.value);
    });

    rangeSelect.addEventListener("change", function () {
      charts.querySelectorAll(".chart-box").forEach(function (box) {
        var slot = box.querySelector(".chart-slot");
        var title = box.querySelector("h2");
        var id = title.childNodes[0].textContent.trim();
        slot.innerHTML = '<div class="chart-msg">loading…</div>';
        loadHistoryChart(slot, id, rangeSelect.value);
      });
    });

    function loadMetricsChart() {
      var slot = document.getElementById("metrics-chart");
      var metric = metricSelect.value;
      var to = new Date();
      var from = new Date(to.getTime() - 24 * 3600 * 1000);
      slot.innerHTML = '<div class="chart-msg">loading…</div>';
      var url = "/v1/metrics?metric=" + encodeURIComponent(metric) +
        "&from=" + encodeURIComponent(from.toISOString()) +
        "&to=" + encodeURIComponent(to.toISOString());
      fetchJson(url)
        .then(function (data) { renderChart(slot, data.series || [], metric); })
        .catch(function () {
          slot.innerHTML = '<div class="chart-msg">metrics unavailable</div>';
        });
    }

    document.getElementById("load-metrics").addEventListener("click", loadMetricsChart);
    loadMetricsChart();
  }

  function updateStats(entities) {
    var totalW = 0;
    var count = 0;
    entities.forEach(function (e) {
      count += 1;
      if ((e.unit === "W" || e.unit === "w") && e.value != null) totalW += e.value;
    });
    document.getElementById("total-power").textContent =
      Math.round(totalW).toLocaleString();
    document.getElementById("entity-count").textContent = String(count);
  }

  // Minimal inline SVG line chart. series: [{ts, value}] (value numeric).
  function renderChart(slot, series, ylabel) {
    var pts = series.filter(function (p) { return typeof p.value === "number" && isFinite(p.value); });
    if (pts.length === 0) {
      slot.innerHTML = '<div class="chart-msg">No data for this range yet. ' +
        "History is recorded as entities report state.</div>";
      return;
    }
    var W = 640, H = 220, L = 46, R = 12, T = 14, B = 30;
    var vals = pts.map(function (p) { return p.value; });
    var min = Math.min.apply(null, vals);
    var max = Math.max.apply(null, vals);
    if (min === max) { min -= 1; max += 1; }
    var pad = (max - min) * 0.08;
    min -= pad; max += pad;

    function x(i) { return pts.length === 1 ? L + (W - L - R) / 2 : L + i * (W - L - R) / (pts.length - 1); }
    function y(v) { return T + (H - T - B) * (1 - (v - min) / (max - min)); }

    var path = pts.map(function (p, i) {
      return (i === 0 ? "M" : "L") + x(i).toFixed(1) + " " + y(p.value).toFixed(1);
    }).join(" ");

    function fmtTime(ts) {
      var d = new Date(ts);
      if (isNaN(d.getTime())) return String(ts);
      var days = Math.round((Date.now() - d.getTime()) / 86400000);
      var hm = ("0" + d.getHours()).slice(-2) + ":" + ("0" + d.getMinutes()).slice(-2);
      return days >= 1 ? (d.getMonth() + 1) + "/" + d.getDate() + " " + hm : hm;
    }

    var svg = '<svg viewBox="0 0 ' + W + " " + H + '" role="img" aria-label="' + esc(ylabel || "chart") + '">';
    // gridlines + y labels (min, mid, max)
    [min, (min + max) / 2, max].forEach(function (v) {
      var yy = y(v).toFixed(1);
      svg += '<line class="chart-axis" x1="' + L + '" y1="' + yy + '" x2="' + (W - R) + '" y2="' + yy + '"/>';
      svg += '<text class="chart-label" x="' + (L - 6) + '" y="' + (Number(yy) + 4) + '" text-anchor="end">' +
        esc(Math.abs(v) >= 100 ? String(Math.round(v)) : v.toFixed(1)) + "</text>";
    });
    svg += '<path class="chart-line" d="' + path + '"/>';
    // x labels: first, middle, last
    var idx = [0, Math.floor((pts.length - 1) / 2), pts.length - 1]
      .filter(function (v, i, a) { return a.indexOf(v) === i; });
    idx.forEach(function (i) {
      svg += '<text class="chart-label" x="' + x(i).toFixed(1) + '" y="' + (H - 8) +
        '" text-anchor="middle">' + esc(fmtTime(pts[i].ts)) + "</text>";
    });
    svg += "</svg>";
    slot.innerHTML = svg;
  }

  function loadHistoryChart(slot, entityId, rangeKey) {
    var range = RANGES[rangeKey] || RANGES["24h"];
    var url = "/v1/history/" + encodeURIComponent(entityId) +
      "?range=" + encodeURIComponent(rangeKey) +
      "&granularity=" + range.granularity;
    fetchJson(url)
      .then(function (data) { renderChart(slot, data.series || [], entityId); })
      .catch(function () {
        slot.innerHTML = '<div class="chart-msg">history unavailable for ' + esc(entityId) + "</div>";
      });
  }

  // ---------- automations ----------

  function initAutomations() {
    document.addEventListener("click", function (ev) {
      var btn = ev.target.closest ? ev.target.closest("button.run-btn") : null;
      if (!btn || btn.disabled) return;
      var name = btn.getAttribute("data-name");
      var out = document.querySelector('.run-result[data-for="' + CSS.escape(name) + '"]');
      btn.disabled = true;
      if (out) { out.textContent = "running…"; out.className = "run-result"; }
      fetchJson("/v1/automations/" + encodeURIComponent(name) + "/run", { method: "POST" })
        .then(function (res) { showOutcome(out, res); })
        .catch(function (err) {
          if (out) { out.textContent = "failed: " + err.message; out.className = "run-result bad"; }
        })
        .then(function () { btn.disabled = false; });
    });
  }

  function showOutcome(out, res) {
    if (!out) return;
    var outcome = res.outcome || "unknown";
    var cls = outcome === "ok" ? "good" : outcome === "conditions-not-met" ? "warn" : "bad";
    out.textContent = outcome + (res.detail ? " — " + res.detail : "");
    out.className = "run-result " + cls;
  }
})();
