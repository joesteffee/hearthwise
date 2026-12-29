/* Hearthwise web UI — vanilla JS, no dependencies, no build step.
 *
 * The pages are server-rendered; this script adds:
 *   - dashboard: 5s polling of /v1/entities, click-to-toggle controls
 *   - energy:    whole-house /v1/history charts with per-entity add/remove,
 *                rendered as inline SVG (no chart library)
 *   - automations: "Run now" buttons hitting /v1/automations/{name}/run
 *
 * Auth: the browser session cookie (HttpOnly, set by /login) is sent
 * automatically on same-origin requests; the API accepts it like a bearer
 * token. Nothing secret lives in this file.
 */
(function () {
  "use strict";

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

  var WHOLE_HOUSE_POWER_ID = "sensor.garage_power_meter_50_value_66049";
  var WHOLE_HOUSE_ENERGY_ID = "sensor.garage_power_meter_50_value_65537";

  var RANGES = {
    "1h": { granularity: "raw", gapMs: 15 * 60 * 1000 },
    "6h": { granularity: "raw", gapMs: 30 * 60 * 1000 },
    "24h": { granularity: "raw", gapMs: 2 * 3600 * 1000 },
    "7d": { granularity: "hour", gapMs: 6 * 3600 * 1000 },
    "30d": { granularity: "day", gapMs: 2 * 86400 * 1000 },
    "90d": { granularity: "day", gapMs: 3 * 86400 * 1000 },
    "365d": { granularity: "day", gapMs: 7 * 86400 * 1000 }
  };

  function initEnergy() {
    var entitySelect = document.getElementById("entity-select");
    var rangeSelect = document.getElementById("range-select");
    var charts = document.getElementById("charts");
    var entityById = {};
    var chartCount = 0;

    // The two whole-house boxes are rendered in the HTML. Load their history
    // right away, without waiting for /v1/entities to populate the dropdown.
    loadAllCharts();

    fetchJson("/v1/entities")
      .then(function (data) {
        setConn(true);
        var entities = data.entities || [];
        entities.forEach(function (e) { entityById[e.entity_id] = e; });
        updateStats(entities);
        var numeric = entities.filter(function (e) {
          return domainOf(e.entity_id) === "sensor" && e.value != null;
        }).sort(function (a, b) {
          return (a.display_name || a.entity_id).localeCompare(b.display_name || b.entity_id);
        });
        entitySelect.innerHTML = "";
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
      var ent = entityById[id];
      var title = ent ? ((ent.display_name || id) + (ent.unit ? " (" + ent.unit + ")" : "")) : id;
      chartCount += 1;
      var box = document.createElement("div");
      box.className = "chart-box";
      box.setAttribute("data-entity-id", id);
      box.setAttribute("data-title", title);
      box.innerHTML = '<h2>' + esc(title) +
        ' <button class="link-btn" data-remove="' + chartCount + '">remove</button></h2>' +
        '<div class="chart-slot"><div class="chart-msg">loading…</div></div>';
      charts.appendChild(box);
      box.querySelector("[data-remove]").addEventListener("click", function () {
        box.remove();
      });
      loadBox(box);
    });

    rangeSelect.addEventListener("change", loadAllCharts);

    function loadBox(box) {
      var slot = box.querySelector(".chart-slot");
      var id = box.getAttribute("data-entity-id");
      var title = box.getAttribute("data-title") || id;
      if (!slot || !id) return;
      slot.innerHTML = '<div class="chart-msg">loading…</div>';
      loadHistoryChart(slot, id, rangeSelect.value, title);
    }

    function loadAllCharts() {
      charts.querySelectorAll(".chart-box").forEach(loadBox);
    }
  }

  function updateStats(entities) {
    var byId = {};
    entities.forEach(function (e) { byId[e.entity_id] = e; });
    var power = byId[WHOLE_HOUSE_POWER_ID];
    var energy = byId[WHOLE_HOUSE_ENERGY_ID];
    var powerEl = document.getElementById("total-power");
    var energyEl = document.getElementById("total-energy");
    var countEl = document.getElementById("entity-count");

    powerEl.textContent = (power && power.value != null)
      ? Math.round(power.value).toLocaleString()
      : "–";
    energyEl.textContent = (energy && energy.value != null)
      ? Number(energy.value).toLocaleString(undefined, { minimumFractionDigits: 2, maximumFractionDigits: 2 })
      : "–";
    countEl.textContent = String(entities.length);
  }

  // Minimal inline SVG line chart. series: [{ts, value}] (value numeric).
  // Points are positioned by timestamp so real gaps stay visible, and the line
  // breaks rather than interpolating across missing intervals.
  function renderChart(slot, series, ylabel, gapMs, granularity) {
    var pts = (series || []).map(function (p) {
      return { t: new Date(p.ts).getTime(), value: p.value };
    }).filter(function (p) {
      return typeof p.value === "number" && isFinite(p.value) && isFinite(p.t);
    }).sort(function (a, b) { return a.t - b.t; });

    if (pts.length === 0) {
      slot.innerHTML = '<div class="chart-msg">No data for this range yet. ' +
        "History is recorded as entities report state.</div>";
      return;
    }

    var W = 640, H = 220, L = 54, R = 14, T = 14, B = 30;
    var vals = pts.map(function (p) { return p.value; });
    var min = Math.min.apply(null, vals);
    var max = Math.max.apply(null, vals);
    if (min === max) { min -= 1; max += 1; }
    var pad = (max - min) * 0.08;
    min -= pad; max += pad;

    var minT = pts[0].t;
    var maxT = pts[pts.length - 1].t;
    var spanT = maxT - minT;
    function x(p) {
      if (pts.length === 1 || spanT <= 0) return L + (W - L - R) / 2;
      return L + (p.t - minT) * (W - L - R) / spanT;
    }
    function y(v) { return T + (H - T - B) * (1 - (v - min) / (max - min)); }

    var gap = gapMs || 0;
    function brokeBefore(i) {
      return i > 0 && gap > 0 && (pts[i].t - pts[i - 1].t) > gap;
    }
    function brokeAfter(i) {
      return i < pts.length - 1 && gap > 0 && (pts[i + 1].t - pts[i].t) > gap;
    }

    var path = pts.map(function (p, i) {
      return ((i === 0 || brokeBefore(i)) ? "M" : "L") +
        x(p).toFixed(1) + " " + y(p.value).toFixed(1);
    }).join(" ");

    function fmtNum(v) {
      var abs = Math.abs(v);
      if (abs >= 1000) return Math.round(v).toLocaleString();
      if (abs >= 100) return String(Math.round(v));
      return v.toFixed(1);
    }

    function fmtTime(t) {
      var d = new Date(t);
      if (granularity === "day") {
        // Day buckets are keyed by UTC date (YYYY-MM-DD), so format their
        // date in UTC too; local conversion would shift labels back a day.
        return (d.getUTCMonth() + 1) + "/" + d.getUTCDate();
      }
      var hm = ("0" + d.getHours()).slice(-2) + ":" + ("0" + d.getMinutes()).slice(-2);
      var md = (d.getMonth() + 1) + "/" + d.getDate();
      if (spanT > 2 * 86400000) return md;
      if (spanT > 86400000) return md + " " + hm;
      return hm;
    }

    var svg = '<svg viewBox="0 0 ' + W + " " + H + '" role="img" aria-label="' + esc(ylabel || "chart") + '">';
    // gridlines + y labels (min, mid, max)
    [min, (min + max) / 2, max].forEach(function (v) {
      var yy = y(v).toFixed(1);
      svg += '<line class="chart-axis" x1="' + L + '" y1="' + yy + '" x2="' + (W - R) + '" y2="' + yy + '"/>';
      svg += '<text class="chart-label" x="' + (L - 6) + '" y="' + (Number(yy) + 4) + '" text-anchor="end">' +
        esc(fmtNum(v)) + "</text>";
    });
    svg += '<path class="chart-line" d="' + path + '"/>';
    // Dots keep isolated points (e.g. a single fresh reading after a gap)
    // visible and make sparse daily series easier to read.
    pts.forEach(function (p, i) {
      var showDot = pts.length <= 60 || i === 0 || i === pts.length - 1 ||
        (brokeBefore(i) && brokeAfter(i));
      if (showDot) {
        svg += '<circle class="chart-dot" cx="' + x(p).toFixed(1) + '" cy="' + y(p.value).toFixed(1) + '" r="2.5"/>';
      }
    });
    // x labels: first, middle, last
    var idx = [0, Math.floor((pts.length - 1) / 2), pts.length - 1]
      .filter(function (v, i, a) { return a.indexOf(v) === i; });
    idx.forEach(function (i) {
      svg += '<text class="chart-label" x="' + x(pts[i]).toFixed(1) + '" y="' + (H - 8) +
        '" text-anchor="middle">' + esc(fmtTime(pts[i].t)) + "</text>";
    });
    svg += "</svg>";
    slot.innerHTML = svg;
  }

  function loadHistoryChart(slot, entityId, rangeKey, title) {
    var range = RANGES[rangeKey] || RANGES["30d"];
    var url = "/v1/history/" + encodeURIComponent(entityId) +
      "?range=" + encodeURIComponent(rangeKey) +
      "&granularity=" + range.granularity;
    fetchJson(url)
      .then(function (data) { renderChart(slot, data.series || [], title || entityId, range.gapMs, range.granularity); })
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

  // Run after all module-level config (RANGES, DOMAIN_ORDER, etc.) exists;
  // initEnergy loads the default charts synchronously.
  var page = document.body.getAttribute("data-page");
  if (page === "dashboard") initDashboard();
  else if (page === "energy") initEnergy();
  else if (page === "automations") initAutomations();
})();
