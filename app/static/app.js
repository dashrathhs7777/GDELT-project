// Civilization Pulse interface. No framework: state -> fetch -> render.
const $ = (id) => document.getElementById(id);
const el = (tag, attrs = {}, ...kids) => {
  const n = document.createElement(tag);
  for (const [k, v] of Object.entries(attrs)) {
    if (k === "class") n.className = v;
    else if (k === "text") n.textContent = v;
    else if (k.startsWith("on")) n.addEventListener(k.slice(2), v);
    else if (v !== null && v !== undefined && v !== false) n.setAttribute(k, v);
  }
  n.append(...kids.filter((k) => k !== null && k !== undefined));
  return n;
};
const svg = (tag, attrs = {}, text) => {
  const n = document.createElementNS("http://www.w3.org/2000/svg", tag);
  for (const [k, v] of Object.entries(attrs)) n.setAttribute(k, v);
  if (text !== undefined) n.textContent = text;
  return n;
};
const api = async (path) => {
  const r = await fetch(path);
  if (!r.ok) throw new Error(`${path}: ${r.status}`);
  return r.json();
};

const int = new Intl.NumberFormat("en-GB");
const pct = (x, d = 0) => (x === null || x === undefined ? "n/a" : `${(x * 100).toFixed(d)}%`);
const pct1 = (x) => pct(x, x < 0.1 ? 1 : 0);
const day = (iso, withYear = false) =>
  new Date(`${iso}T00:00:00Z`).toLocaleDateString("en-GB", {
    day: "numeric", month: withYear ? "long" : "short", year: withYear ? "numeric" : undefined, timeZone: "UTC" });
const NOUN = { conflict: "conflict", protest: "protest", cooperation: "cooperation" };
const LABEL = { conflict: "Conflict", protest: "Protest", cooperation: "Cooperation" };
// deviation class: how many usual-sized steps from the place's own median, capped at 3
const klass = (z) => (z === null || z === undefined ? "x" : Math.max(-3, Math.min(3, Math.trunc(z))));
const tone = (k) => (k === "x" || k === 0 ? "var(--mid)" : `var(--${k < 0 ? "lo" : "hi"}-${Math.abs(k)})`);
const versus = (share, base) => {
  if (!base) return "";
  const r = share / base;
  if (r >= 1.95) return `${r.toFixed(1)} times its usual ${pct1(base)}`;
  return `usually ${pct1(base)}`;
};

const state = { measure: "conflict", code: null, week: null, meta: null, pulse: null, place: null };
const tip = $("tip");

function showTip(html, x, y) {
  tip.innerHTML = html;
  tip.hidden = false;
  const r = tip.getBoundingClientRect();
  tip.style.left = `${Math.max(8, Math.min(x + 14, innerWidth - r.width - 8))}px`;
  tip.style.top = `${y + 18 + r.height > innerHeight ? y - r.height - 12 : y + 18}px`;
}
const hideTip = () => { tip.hidden = true; };

// ---------- masthead ----------
function renderMeasure() {
  const box = $("measure");
  box.replaceChildren(...state.meta.measures.slice().sort((a, b) => (a === "conflict" ? -1 : b === "conflict" ? 1 : 0))
    .map((m) => el("button", { type: "button", role: "radio", "aria-checked": String(m === state.measure), text: LABEL[m],
      onclick: () => { if (m !== state.measure) { state.measure = m; state.week = null; loadPulse(false); } } })));
}

// ---------- lede ----------
function renderLede() {
  const u = state.pulse.unusual[0];
  const m = NOUN[state.measure];
  if (!u) { $("headline").textContent = "No week stands out"; return; }
  const dir = u.z > 0 ? "rose to" : "fell to";
  $("headline").textContent = `${u.name}, week of ${day(u.week)}: ${m} ${dir} ${pct1(u.share)} of reported events`;
  const s = state.meta.span;
  const r = u.share / u.base;
  $("standfirst").textContent =
    `${r >= 1.95 || r <= 0.5 ? `That is ${r.toFixed(1)} times its usual ${pct1(u.base)}` : `Its usual level is ${pct1(u.base)}`}. ` +
    `No other place moved as far from its own normal in ` +
    `${int.format(s.events)} news-reported events across ${s.places} places. ` +
    `Choose a kind of event above, then a square or a place below.`;
}

// ---------- grid ----------
// Label the first week of each month; over long spans only every quarter, with the year on January.
function monthLabeller(nWeeks) {
  const every = nWeeks > 40 ? 3 : 1;
  let last = -1;
  return (week) => {
    const d = new Date(`${week}T00:00:00Z`), m = d.getUTCMonth();
    if (m === last) return "";
    last = m;
    if (m % every) return "";
    const mon = d.toLocaleDateString("en-GB", { month: "short", timeZone: "UTC" });
    return every > 1 && m === 0 ? String(d.getUTCFullYear()) : mon;
  };
}
function renderGrid(sweep) {
  const { weeks, rows } = state.pulse;
  const grid = $("grid");
  grid.style.setProperty("--weeks", weeks.length);
  grid.classList.toggle("sweep", sweep);
  const kids = [el("span")];
  const lab = monthLabeller(weeks.length);
  weeks.forEach((w) => kids.push(el("span", { class: "month", text: lab(w) })));
  rows.filter((r) => r.grid).forEach((r) => {
    kids.push(el("button", { class: "name", type: "button", title: r.name, text: r.name,
      "aria-current": String(r.code === state.code), onclick: () => select(r.code, null) }));
    weeks.forEach((w, i) => {
      const c = r.cells[w];
      const k = c ? klass(c[1]) : "x";
      const b = el("button", { class: "cell", type: "button", "data-k": k, style: `--i:${i}`,
        "aria-selected": String(r.code === state.code && w === state.week),
        "aria-label": c && k !== "x" ? `${r.name}, week of ${day(w)}: ${pct1(c[0])}, usually ${pct1(r.base)}` : `${r.name}, week of ${day(w)}: too few events`,
        tabindex: k === "x" ? -1 : 0 });
      if (k !== "x") {
        b.addEventListener("click", () => select(r.code, w));
        b.addEventListener("pointermove", (e) => showTip(
          `<b>${r.name}, week of ${day(w)}</b>${pct1(c[0])} ${NOUN[state.measure]}, usually ${pct1(r.base)}<br><span>${int.format(c[2])} reported events</span>`,
          e.clientX, e.clientY));
        b.addEventListener("pointerleave", hideTip);
      }
      kids.push(b);
    });
  });
  grid.replaceChildren(...kids);
  $("grid-title").textContent = `${LABEL[state.measure]}, week by week, against each place's own usual level`;
  $("grid-how").textContent =
    `Each row is a place, each square a week. Grey means an ordinary week for that place. ` +
    `Colour means ${NOUN[state.measure]} took an unusually large or small share of what was reported there.`;
  $("grid-note").textContent =
    `The ${rows.filter((r) => r.grid).length} places with the most reported events. Any other place can be found by name in the search box.`;
  $("legend").replaceChildren(
    el("span", { text: "Less than usual" }),
    el("span", { class: "steps" }, ...[-3, -2, -1, 0, 1, 2, 3].map((k) => el("i", { style: `background:${tone(k)}` }))),
    el("span", { text: "More than usual" }),
    el("span", { class: "blank" }, el("i"), el("span", { text: "Too few events to say" })));
}

function renderUnusual() {
  const { unusual, rows, weeks } = state.pulse;
  const byCode = Object.fromEntries(rows.map((r) => [r.code, r]));
  $("unusual").replaceChildren(...unusual.map((u) => {
    const row = byCode[u.code];
    const strip = el("span", { class: "strip", "aria-hidden": "true" },
      ...weeks.map((w) => el("i", { style: `background:${tone(row && row.cells[w] ? klass(row.cells[w][1]) : "x")}` })));
    return el("li", {}, el("button", { type: "button", onclick: () => select(u.code, u.week, true) },
      el("span", { class: "mark", style: `background:${tone(klass(u.z))}` }),
      el("span", {},
        el("b", { text: u.name }),
        el("span", { class: "what", text: `Week of ${day(u.week)}: ${pct1(u.share)} ${NOUN[state.measure]}, ${versus(u.share, u.base)}` })),
      strip));
  }));
}

// ---------- one place ----------
function niceMax(v) {
  const steps = [0.02, 0.04, 0.08, 0.12, 0.16, 0.2, 0.24, 0.32, 0.4, 0.48, 0.6, 0.8, 1]; // each splits into 4 clean ticks
  return steps.find((s) => s >= v) || 1;
}

function lineChart(host, p) {
  const m = state.measure;
  const W = host.clientWidth || 480, H = 230, L = 34, R = 8, T = 10, B = 24;
  const n = p.weekly.length;
  const worldBy = Object.fromEntries(p.world.map((w) => [w.week, w[`${m}_share`]]));
  const ys = p.weekly.map((w) => (w.scored ? w[`${m}_share`] : null));
  const ws = p.weekly.map((w) => worldBy[w.week]);
  const top = niceMax(Math.max(...ys.filter((v) => v !== null), ...ws, 0.01) * 1.08);
  const x = (i) => L + (n === 1 ? 0 : (i * (W - L - R)) / (n - 1));
  const y = (v) => T + (1 - v / top) * (H - T - B);
  const s = svg("svg", { viewBox: `0 0 ${W} ${H}`, role: "img",
    "aria-label": `${p.name}: weekly ${NOUN[m]} share compared with the world` });
  for (let i = 0; i <= 4; i++) {
    const v = (top * i) / 4;
    s.append(svg("line", { x1: L, x2: W - R, y1: y(v), y2: y(v), stroke: "var(--rule)", "stroke-width": 1 }));
    s.append(svg("text", { x: L - 6, y: y(v) + 4, "text-anchor": "end" }, pct(v, top <= 0.02 ? 1 : 0)));
  }
  const lab = monthLabeller(p.weekly.length);
  p.weekly.forEach((w, i) => {
    const t = lab(w.week);
    if (t) s.append(svg("text", { x: x(i), y: H - 6 }, t));
  });
  const path = (vals) => {
    let d = "", pen = false;
    vals.forEach((v, i) => {
      if (v === null || v === undefined) { pen = false; return; }
      d += `${pen ? "L" : "M"}${x(i).toFixed(1)},${y(v).toFixed(1)}`;
      pen = true;
    });
    return d;
  };
  const sel = p.weekly.findIndex((w) => w.week === state.week);
  if (sel >= 0) s.append(svg("line", { x1: x(sel), x2: x(sel), y1: T, y2: H - B, stroke: "var(--ink)", "stroke-width": 1 }));
  s.append(svg("path", { d: path(ws), fill: "none", stroke: "var(--world)", "stroke-width": 2, "stroke-linejoin": "round", "stroke-linecap": "round" }));
  s.append(svg("path", { d: path(ys), fill: "none", stroke: "var(--ink)", "stroke-width": 2, "stroke-linejoin": "round", "stroke-linecap": "round" }));
  p.weekly.forEach((w, i) => {
    const k = w.scored ? klass(w[`${m}_z`]) : "x";
    if (k === "x" || (Math.abs(k) < 2 && i !== sel)) return;
    s.append(svg("circle", { cx: x(i), cy: y(ys[i]), r: 4.5, fill: Math.abs(k) >= 2 ? tone(k) : "var(--ink)", stroke: "var(--paper)", "stroke-width": 2 }));
  });
  const hit = svg("rect", { x: L, y: T, width: W - L - R, height: H - T - B, fill: "transparent", style: "cursor:pointer" });
  const at = (e) => {
    const r = s.getBoundingClientRect();
    const px = ((e.clientX - r.left) / r.width) * W;
    return Math.max(0, Math.min(n - 1, Math.round(((px - L) / (W - L - R)) * (n - 1))));
  };
  hit.addEventListener("pointermove", (e) => {
    const i = at(e), w = p.weekly[i];
    showTip(`<b>Week of ${day(w.week)}</b>${p.name}: ${w.scored ? pct1(ys[i]) : "too few events"}<br>World: ${pct1(ws[i])}<br><span>${int.format(w.n)} reported events</span>`, e.clientX, e.clientY);
  });
  hit.addEventListener("pointerleave", hideTip);
  hit.addEventListener("click", (e) => select(p.code, p.weekly[at(e)].week));
  s.append(hit);
  const key = (color, text) => el("span", {}, el("i", { style: `background:${color}` }), text);
  host.replaceChildren(el("div", { class: "keys" }, key("var(--ink)", p.name), key("var(--world)", "World")), s);
}

function volumeChart(host, p) {
  const W = host.clientWidth || 480, H = 86, L = 34, R = 8, T = 6, B = 6;
  const n = p.weekly.length;
  const top = Math.max(...p.weekly.map((w) => w.n));
  const step = (W - L - R) / Math.max(1, n - 1);
  const bw = Math.min(24, Math.max(2, step - 2));
  const s = svg("svg", { viewBox: `0 0 ${W} ${H}`, role: "img", "aria-label": `${p.name}: reported events per week` });
  s.append(svg("line", { x1: L - bw / 2, x2: W - R + bw / 2, y1: H - B, y2: H - B, stroke: "var(--rule)" }));
  p.weekly.forEach((w, i) => {
    const h = Math.max(1, (w.n / top) * (H - T - B));
    const cx = L + i * step;
    const r = Math.min(3, bw / 2, h);
    const x0 = cx - bw / 2, y0 = H - B - h;
    const bar = svg("path", { d: `M${x0},${H - B}V${y0 + r}Q${x0},${y0} ${x0 + r},${y0}H${x0 + bw - r}Q${x0 + bw},${y0} ${x0 + bw},${y0 + r}V${H - B}Z`,
      fill: w.week === state.week ? "var(--ink)" : "var(--world)", style: "cursor:pointer" });
    bar.addEventListener("pointermove", (e) => showTip(`<b>Week of ${day(w.week)}</b>${int.format(w.n)} reported events${w.days < 7 ? `<br><span>${w.days} days of data</span>` : ""}`, e.clientX, e.clientY));
    bar.addEventListener("pointerleave", hideTip);
    bar.addEventListener("click", () => select(p.code, w.week));
    s.append(bar);
  });
  s.append(svg("text", { x: L - 6 - bw / 2, y: T + 8, "text-anchor": "end" }, top >= 10000 ? `${Math.round(top / 1000)}K` : int.format(top)));
  host.replaceChildren(s);
}

function titleFromUrl(u) {
  try {
    const url = new URL(u);
    const parts = url.pathname.split("/").filter(Boolean).map((s) => decodeURIComponent(s).replace(/\.(html?|php|aspx?|cms|ece)$/i, ""));
    const words = (s) => s.replace(/[-_+]+/g, " ").replace(/\b\d{5,}\b/g, "").replace(/\s+/g, " ").replace(/^[^\p{L}\p{N}]+/u, "").trim();
    const best = parts.map(words).filter((s) => s.split(" ").length >= 3).sort((a, b) => b.length - a.length)[0];
    const host = url.hostname.replace(/^www\./, "");
    if (!best) return { title: host, host };
    return { title: best.charAt(0).toUpperCase() + best.slice(1), host };
  } catch { return { title: u, host: "" }; }
}

async function renderReported() {
  const p = state.place, list = $("reported");
  const week = state.week;
  $("reported-title").textContent = `What was reported, week of ${day(week)}`;
  const items = await api(`/api/events?country=${p.code}&week=${week}`);
  if (state.place !== p || state.week !== week) return;
  if (!items.length) { list.replaceChildren(el("li", { class: "empty", text: "No source articles recorded for this week." })); return; }
  list.replaceChildren(...items.map((it) => {
    const t = titleFromUrl(it.url);
    const who = [it.actor1_name, it.actor2_name].filter(Boolean).map((s) => s.toLowerCase()).join(" and ");
    const meta = [day(it.date), t.host, it.action ? `coded as "${it.action.toLowerCase()}"${who ? ` between ${who}` : ""}` : null,
      `${int.format(it.mentions)} mentions`].filter(Boolean).join(", ");
    return el("li", {}, el("a", { href: it.url, target: "_blank", rel: "noopener noreferrer" },
      el("span", { class: "t", text: t.title }), el("span", { class: "m", text: meta })));
  }));
}

function renderPlace() {
  const p = state.place, m = state.measure;
  $("place-name").textContent = p.name;
  const worldAll = state.meta.world;
  const figs = ["conflict", "protest", "cooperation"].map((k) =>
    el("div", { class: k === m ? "on" : "" },
      el("dt", { text: LABEL[k] }),
      el("dd", {}, pct1(p.totals[`${k}_share`]),
        el("small", { text: worldAll[k] !== null ? `world ${pct1(worldAll[k])}` : `of ${int.format(p.totals.events)} events` }))));
  if (p.context) {
    const r = p.context.attention_ratio;
    figs.push(el("div", { class: "wide", title: "Reported events located here, per million residents per week, against the median place in the same UN region. Measures press attention, not activity." },
      el("dt", { text: "Coverage for its size" }),
      el("dd", {}, `${r >= 1 ? r.toFixed(1) : r.toFixed(2)}×`,
        el("small", { text: `${int.format(Math.round(p.context.per_million_week))} per million a week, vs ${p.context.subregion} median` }))));
  }
  $("figures").replaceChildren(...figs);
  $("chart-title").textContent = `${LABEL[m]} as a share of reported events, by week`;
  lineChart($("chart"), p);
  volumeChart($("volume"), p);
  renderReported();
  const wrap = $("partners-wrap");
  wrap.hidden = !p.partners.length;
  if (p.partners.length) {
    const top = Math.max(...p.partners.map((q) => q.events));
    $("partners").replaceChildren(
      el("tr", {}, el("th", { text: "Counterpart" }), el("th", { text: "Interactions" }), el("th", { class: "num", text: "" }), el("th", { text: "Hostile to cooperative" })),
      ...p.partners.slice(0, 8).map((q) => {
        const pos = 50 + Math.max(-10, Math.min(10, q.goldstein)) * 5;
        const k = Math.max(-3, Math.min(3, Math.round(q.goldstein / 1.2)));
        const dot = el("span", { class: "dot", style: `left:${pos}%;background:${k === 0 ? "var(--ink-3)" : `var(--${k > 0 ? "lo" : "hi"}-${Math.max(2, Math.abs(k))})`}`,
          title: `Average Goldstein score ${q.goldstein.toFixed(1)}` });
        return el("tr", {}, el("td", { text: q.name, title: q.name }),
          el("td", { style: "width:30%" }, el("div", { class: "bar", style: `width:${(q.events / top) * 100}%` })),
          el("td", { class: "num", text: int.format(q.events) }),
          el("td", { style: "width:32%" }, el("div", { class: "track" }, dot)));
      }));
  }
  document.querySelectorAll(".grid .name").forEach((b) => b.setAttribute("aria-current", String(b.textContent === p.name)));
}

// ---------- back matter ----------
function renderBack() {
  const { quality: q, engine_check: ec, benchmarks: bm, forecast: fc, min_week_events } = state.meta;
  $("min-n").textContent = int.format(min_week_events);
  if (q) {
    const steps = [["Rows read from the daily files", q.raw_rows], ["After removing repeated event IDs", q.after_dedupe],
      ["With a place and a valid date", q.with_country_and_date], ["Reported within 7 days of happening (kept)", q.kept]];
    $("funnel").replaceChildren(...steps.map(([k, v], i) => el("tr", {}, el("td", { text: k }),
      el("td", { class: `num${i === 3 ? " best" : ""}`, text: int.format(v) }))));
  }
  if (bm && bm.length) {
    $("engines").replaceChildren(
      el("tr", {}, el("th", { text: "Engine" }), el("th", { text: "What it did" }), el("th", { class: "num", text: "Seconds" })),
      ...bm.map((b) => el("tr", {}, el("td", { text: b.engine }), el("td", { text: b.task }), el("td", { class: "num", text: b.seconds.toFixed(0) }))));
  }
  if (ec) {
    $("engine-note").textContent = ec.mismatched_keys === 0
      ? `MapReduce and Spark agree on all ${int.format(ec.keys)} place, month and event-kind counts (${int.format(ec.spark_events)} events).`
      : `MapReduce and Spark differ on ${int.format(ec.mismatched_keys)} of ${int.format(ec.keys)} counts (${int.format(ec.mr_events)} against ${int.format(ec.spark_events)} events).`;
  }
  if (fc && fc.length) {
    const f0 = fc[0];
    $("forecast-how").textContent =
      `A check, not a forecast service. Each method guesses a place's share for the following week; the table shows how far off it was on average, ` +
      `in percentage points, over the ${f0.test_rows ? "last 8 weeks" : "test weeks"} (from ${day(f0.test_from, true)}), which no method saw while being fitted. Lower is better.`;
    const cols = [["persistence", "Same as this week"], ["mean4", "Average of last 4 weeks"], ["ridge", "Small regression model"]];
    $("forecast").replaceChildren(
      el("tr", {}, el("th", { text: "Kind of event" }), ...cols.map(([, l]) => el("th", { class: "num", text: l }))),
      ...fc.map((f) => {
        const best = Math.min(...cols.map(([k]) => f.mae[k]));
        return el("tr", {}, el("td", { text: LABEL[f.measure] }),
          ...cols.map(([k]) => el("td", { class: `num${f.mae[k] === best ? " best" : ""}`, text: (f.mae[k] * 100).toFixed(2) })));
      }));
  } else $("forecast-wrap").hidden = true;
}

// ---------- flow ----------
async function select(code, week, scroll = false) {
  hideTip();
  if (!state.place || state.place.code !== code) state.place = await api(`/api/country/${code}`);
  state.code = code;
  const scored = state.place.weekly.filter((w) => w.scored);
  if (!week) {
    const z = `${state.measure}_z`;
    const pool = scored.length ? scored : state.place.weekly;
    week = pool.reduce((a, w) => (Math.abs(w[z] || 0) > Math.abs(a[z] || 0) ? w : a), pool[0]).week;
  }
  state.week = week;
  document.querySelectorAll(".cell[aria-selected='true']").forEach((c) => c.setAttribute("aria-selected", "false"));
  renderPlace();
  markSelected();
  history.replaceState(null, "", `#${state.measure}/${code}/${week}`);
  if (scroll || matchMedia("(max-width: 920px)").matches) $("place").scrollIntoView({ behavior: "smooth", block: "start" });
}

function markSelected() {
  const { weeks, rows } = state.pulse;
  const r = rows.filter((x) => x.grid).findIndex((x) => x.code === state.code);
  const c = weeks.indexOf(state.week);
  if (r < 0 || c < 0) return;
  const cells = $("grid").querySelectorAll(".cell");
  const cell = cells[r * weeks.length + c];
  if (cell) cell.setAttribute("aria-selected", "true");
}

async function loadPulse(first) {
  const p = await api(`/api/pulse?measure=${state.measure}`);
  state.pulse = p;
  renderMeasure();
  renderLede();
  renderGrid(first);
  renderUnusual();
  const u = p.unusual[0];
  if (first && state.code) await select(state.code, state.week);
  else if (state.code && !first) await select(state.code, null);
  else if (u) await select(u.code, u.week);
}

async function start() {
  try {
    state.meta = await api("/api/meta");
  } catch (e) {
    $("headline").textContent = "No data yet";
    $("standfirst").textContent = "Run the pipeline first (see README), then reload this page.";
    return;
  }
  const s = state.meta.span;
  $("span").textContent = `Reported events, ${day(s.first, true)} to ${day(s.last, true)}`;
  $("places").replaceChildren(...state.meta.countries.map((c) => el("option", { value: c.name })));
  const byName = Object.fromEntries(state.meta.countries.map((c) => [c.name.toLowerCase(), c.code]));
  $("pick").addEventListener("change", (e) => {
    const code = byName[e.target.value.trim().toLowerCase()];
    if (code) { select(code, null); e.target.value = ""; e.target.blur(); }
  });
  const [m, code, week] = location.hash.slice(1).split("/");
  if (state.meta.measures.includes(m)) state.measure = m;
  if (code && state.meta.countries.some((c) => c.code === code)) { state.code = code; state.week = week || null; }
  renderBack();
  await loadPulse(true);
  let t;
  new ResizeObserver(() => { clearTimeout(t); t = setTimeout(() => { if (state.place) { lineChart($("chart"), state.place); volumeChart($("volume"), state.place); } }, 120); })
    .observe($("chart"));
}
start();
