"""A static HTML page that replays one chaos run: faults, lag and freshness over time."""

from __future__ import annotations

import html
import json
from pathlib import Path

PAGE = """<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>lakeshore chaos run, seed __SEED__</title>
<style>
.viz-root {
  color-scheme: light;
  --surface-1: #ffffff; --surface-2: #f6f6f4; --text-primary: #191919; --text-secondary: #666666;
  --grid: #e6e6e3; --axis: #b8b8b4; --fault: #8a8a86;
  --series-1: #257de0; --series-2: #f47230;
  --good: #008a17; --critical: #d42f2f;
}
@media (prefers-color-scheme: dark) {
  :root:where(:not([data-theme="light"])) .viz-root {
    color-scheme: dark;
    --surface-1: #191919; --surface-2: #222220; --text-primary: #efefef; --text-secondary: #9c9c9c;
    --grid: #2e2e2c; --axis: #4a4a47; --fault: #7a7a76;
    --series-1: #338ced; --series-2: #e76624; --good: #0aac23; --critical: #eb6263;
  }
}
:root[data-theme="dark"] .viz-root {
  color-scheme: dark;
  --surface-1: #191919; --surface-2: #222220; --text-primary: #efefef; --text-secondary: #9c9c9c;
  --grid: #2e2e2c; --axis: #4a4a47; --fault: #7a7a76;
  --series-1: #338ced; --series-2: #e76624; --good: #0aac23; --critical: #eb6263;
}
body { margin: 0; background: var(--surface-1); }
.viz-root { background: var(--surface-1); color: var(--text-primary); font: 14px/1.5 system-ui, -apple-system,
  "Segoe UI", sans-serif; max-width: 980px; margin: 0 auto; padding: 32px 24px 48px; }
h1 { font-size: 22px; font-weight: 600; margin: 0 0 4px; }
.sub { color: var(--text-secondary); margin: 0 0 24px; }
.tiles { display: grid; grid-template-columns: repeat(4, 1fr); gap: 12px; margin-bottom: 28px; }
.tile { background: var(--surface-2); border-radius: 10px; padding: 14px 16px; }
.tile .k { color: var(--text-secondary); font-size: 12px; }
.tile .v { font-size: 24px; font-weight: 600; font-variant-numeric: tabular-nums; }
.tile .v.ok::before { content: "\\2713  "; color: var(--good); }
.tile .v.bad::before { content: "\\2717  "; color: var(--critical); }
.chart { margin-bottom: 8px; position: relative; }
.chart h2 { font-size: 14px; font-weight: 600; margin: 0; }
.chart p { color: var(--text-secondary); font-size: 12px; margin: 0 0 4px; }
.legend { display: flex; gap: 16px; font-size: 12px; color: var(--text-secondary); margin: 2px 0 0; }
.legend i { display: inline-block; width: 14px; height: 2px; vertical-align: middle; margin-right: 6px; }
svg text { fill: var(--text-secondary); font-size: 11px; font-variant-numeric: tabular-nums; }
.tip { position: absolute; pointer-events: none; background: var(--surface-1); border: 1px solid var(--grid);
  border-radius: 8px; padding: 6px 10px; font-size: 12px; box-shadow: 0 2px 8px rgba(0,0,0,.12);
  white-space: nowrap; display: none; z-index: 2; }
.tip b { font-weight: 600; }
.faults { font-size: 12px; color: var(--text-secondary); columns: 3; margin: 20px 0; padding: 0; list-style: none; }
.faults b { color: var(--text-primary); font-variant-numeric: tabular-nums; }
details { margin-top: 20px; font-size: 12px; }
table { border-collapse: collapse; margin-top: 8px; font-variant-numeric: tabular-nums; }
td, th { padding: 2px 10px; text-align: right; border-bottom: 1px solid var(--grid); }
th { color: var(--text-secondary); font-weight: 500; }
.promises { font-size: 13px; margin: 24px 0 0; padding: 0; list-style: none; }
.promises li { padding: 3px 0; }
.promises .ok { color: var(--good); } .promises .bad { color: var(--critical); }
</style>
</head>
<body>
<div class="viz-root">
<h1>Chaos run, seed __SEED__</h1>
<p class="sub">Traffic with schema changes ran through Postgres, capture, Kafka, the lake writer and the mirrors while
the faults below hit them. Dashed lines mark each fault; gaps are moments a part could not be reached.</p>
<div class="tiles" id="tiles"></div>
<div id="charts"></div>
<ol class="faults" id="faults"></ol>
<ul class="promises" id="promises"></ul>
<details><summary>Every sample as a table</summary><div id="table"></div></details>
</div>
<script>
const RUN = __RUN__;
const S = RUN.samples;
const W = 932, H = 150, M = {l: 52, r: 96, t: 10, b: 22};
const tMax = Math.max(...S.map(s => s.t), RUN.traffic_end + RUN.catch_up_seconds);
const x = t => M.l + (t / tMax) * (W - M.l - M.r);
const mirrorsMax = s => {
  const v = ["customers", "orders", "payments"].map(k => s.fresh[k]).filter(v => v !== undefined && v !== null);
  return v.length ? Math.max(...v) : null;
};
const charts = [
  {title: "Capture: WAL Postgres has written that capture hasn't confirmed", unit: "KB",
   series: [{name: "capture", color: "--series-1", get: s => s.slot_kb}]},
  {title: "Writer: Kafka messages not yet committed to the lake", unit: "messages",
   series: [{name: "writer", color: "--series-1", get: s => s.writer_lag}]},
  {title: "Freshness: seconds behind the newest commit in Postgres", unit: "s",
   series: [{name: "changelog", color: "--series-1", get: s => s.fresh.changelog ?? null},
            {name: "slowest mirror", color: "--series-2", get: mirrorsMax}]},
];
const tiles = [
  ["Faults injected", RUN.faults.length, ""],
  ["Caught up after traffic", RUN.catch_up_seconds.toFixed(1) + " s", ""],
  ["Worst freshness", Math.max(0, ...S.map(s => Math.max(s.fresh.changelog ?? 0, mirrorsMax(s) ?? 0))).toFixed(1) + " s", ""],
  ["Verify", RUN.ok ? "every promise" : "broken", RUN.ok ? "ok" : "bad"],
];
document.getElementById("tiles").innerHTML = tiles.map(([k, v, c]) =>
  `<div class="tile"><div class="k">${k}</div><div class="v ${c}">${v}</div></div>`).join("");

const NS = "http://www.w3.org/2000/svg";
const el = (name, attrs, parent) => { const e = document.createElementNS(NS, name);
  for (const [k, v] of Object.entries(attrs)) e.setAttribute(k, v); parent && parent.appendChild(e); return e; };
const nice = m => { if (m <= 0) return 1; const p = 10 ** Math.floor(Math.log10(m)); const f = m / p;
  return (f <= 1 ? 1 : f <= 2 ? 2 : f <= 5 ? 5 : 10) * p; };
const fmt = v => v === null || v === undefined ? "n/a" : (Math.abs(v) >= 100 ? Math.round(v) : +v.toFixed(1));

charts.forEach((c, ci) => {
  const box = document.createElement("div"); box.className = "chart";
  box.innerHTML = `<h2>${c.title}</h2>`;
  if (c.series.length > 1) box.innerHTML += `<div class="legend">${c.series.map(s =>
    `<span><i style="background:var(${s.color})"></i>${s.name}</span>`).join("")}</div>`;
  const svg = el("svg", {viewBox: `0 0 ${W} ${H}`, width: "100%", role: "img",
    "aria-label": c.title}, box);
  const vals = S.flatMap(s => c.series.map(se => se.get(s))).filter(v => v !== null && v !== undefined);
  const yMax = nice(Math.max(1, ...vals));
  const y = v => H - M.b - (v / yMax) * (H - M.t - M.b);
  for (let i = 0; i <= 4; i++) {
    const v = yMax * i / 4;
    el("line", {x1: M.l, x2: W - M.r, y1: y(v), y2: y(v), stroke: "var(--grid)", "stroke-width": 1}, svg);
    el("text", {x: M.l - 8, y: y(v) + 4, "text-anchor": "end"}, svg).textContent = fmt(v);
  }
  for (let t = 0; t <= tMax; t += 10) {
    el("text", {x: x(t), y: H - 6, "text-anchor": "middle"}, svg).textContent = t + "s";
  }
  RUN.faults.forEach((f, i) => {
    el("line", {x1: x(f.t), x2: x(f.t), y1: M.t, y2: H - M.b, stroke: "var(--fault)", "stroke-width": 1,
      "stroke-dasharray": "3 3"}, svg);
    if (ci === 0) {
      const tx = el("text", {x: x(f.t) + 3, y: M.t + 9}, svg); tx.textContent = i + 1;
    }
  });
  el("line", {x1: x(RUN.traffic_end), x2: x(RUN.traffic_end), y1: M.t, y2: H - M.b,
    stroke: "var(--text-secondary)", "stroke-width": 1}, svg);
  if (ci === 0) el("text", {x: x(RUN.traffic_end) + 4, y: M.t + 9}, svg).textContent = "traffic stops";
  c.series.forEach((se, si) => {
    let d = "", pen = false;
    S.forEach(s => { const v = se.get(s);
      if (v === null || v === undefined) { pen = false; return; }
      d += (pen ? "L" : "M") + x(s.t).toFixed(1) + "," + y(v).toFixed(1); pen = true; });
    el("path", {d, fill: "none", stroke: `var(${se.color})`, "stroke-width": 2, "stroke-linejoin": "round",
      "stroke-linecap": "round"}, svg);
    if (c.series.length > 1) {
      const last = [...S].reverse().find(s => se.get(s) !== null && se.get(s) !== undefined);
      if (last) el("text", {x: W - M.r + 8, y: y(se.get(last)) + 4 + si * 13}, svg).textContent = se.name;
    }
  });
  const cross = el("line", {y1: M.t, y2: H - M.b, stroke: "var(--axis)", "stroke-width": 1, visibility: "hidden"}, svg);
  const tip = document.createElement("div"); tip.className = "tip"; box.appendChild(tip);
  const hit = el("rect", {x: M.l, y: 0, width: W - M.l - M.r, height: H, fill: "transparent"}, svg);
  hit.addEventListener("mousemove", ev => {
    const r = svg.getBoundingClientRect();
    const t = ((ev.clientX - r.left) * (W / r.width) - M.l) / (W - M.l - M.r) * tMax;
    const s = S.reduce((a, b) => Math.abs(b.t - t) < Math.abs(a.t - t) ? b : a);
    cross.setAttribute("x1", x(s.t)); cross.setAttribute("x2", x(s.t)); cross.setAttribute("visibility", "visible");
    const near = RUN.faults.filter(f => Math.abs(f.t - s.t) < 1.5).map(f => f.kind).join(", ");
    tip.innerHTML = `<b>${s.t.toFixed(0)}s</b> ` + c.series.map(se => `${se.name} <b>${fmt(se.get(s))}</b> ${c.unit}`)
      .join(" &middot; ") + (near ? `<br>${near}` : "") + (s.unreachable.length ? `<br>unreachable: ${s.unreachable.join(", ")}` : "");
    tip.style.display = "block";
    const px = x(s.t) * r.width / W;
    tip.style.left = Math.min(px + 12, r.width - tip.offsetWidth) + "px"; tip.style.top = "36px";
  });
  hit.addEventListener("mouseleave", () => { tip.style.display = "none"; cross.setAttribute("visibility", "hidden"); });
  document.getElementById("charts").appendChild(box);
});
document.getElementById("faults").innerHTML = RUN.faults.map((f, i) =>
  `<li><b>${i + 1}</b> &nbsp;${f.t.toFixed(1)}s &nbsp;${f.kind}</li>`).join("");
document.getElementById("promises").innerHTML = RUN.promises.map(p =>
  `<li><span class="${p.ok ? "ok" : "bad"}">${p.ok ? "&#10003;" : "&#10007;"}</span> <b>${p.name}</b>: ${p.detail}</li>`).join("");
document.getElementById("table").innerHTML = "<table><tr><th>t</th><th>capture KB</th><th>writer messages</th>" +
  "<th>changelog s</th><th>customers s</th><th>orders s</th><th>payments s</th></tr>" +
  S.map(s => `<tr><td>${s.t.toFixed(1)}</td><td>${fmt(s.slot_kb)}</td><td>${fmt(s.writer_lag)}</td>` +
    ["changelog", "customers", "orders", "payments"].map(k => `<td>${fmt(s.fresh[k])}</td>`).join("") + "</tr>")
    .join("") + "</table>";
</script>
</body>
</html>
"""


def render(run: dict) -> str:
    data = json.dumps(run, separators=(",", ":")).replace("</", "<\\/")
    return PAGE.replace("__RUN__", data).replace("__SEED__", html.escape(str(run["seed"])))


def write(run_path: str | Path, out: str | Path) -> Path:
    run = json.loads(Path(run_path).read_text())
    out = Path(out)
    out.mkdir(parents=True, exist_ok=True)
    page = out / "index.html"
    page.write_text(render(run))
    return page
