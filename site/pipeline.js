"use strict";
const { meta, school, questions } = window.DEMO;
const $ = id => document.getElementById(id);
const esc = v => String(v).replace(/[&<>"]/g, c => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;" }[c]));
const num = n => Number(n).toLocaleString("en-GB");
const day = iso => new Date(iso + "T12:00").toLocaleDateString("en-GB", { day: "numeric", month: "long", year: "numeric" });
const calm = matchMedia("(prefers-reduced-motion: reduce)").matches;
$("asof").textContent = day(meta.fsaDate);

/* Arrow keys move between the tabs of a tab list. */
function arrows(list, pick) {
  list.addEventListener("keydown", e => {
    const tabs = [...list.children], i = tabs.indexOf(document.activeElement);
    const to = { ArrowRight: i + 1, ArrowLeft: i - 1, Home: 0, End: tabs.length - 1 }[e.key];
    if (to === undefined || i < 0) return;
    e.preventDefault();
    const n = (to + tabs.length) % tabs.length;
    pick(n);
    list.children[n].focus();
  });
}

/* ---------- The journey of one school ---------- */
const L = school.landed, G = school.gold, inspection = L["Inspection number of latest full inspection"];
const isoDate = L["Inspection start date"].split("/").reverse().join("-");
const grade = name => school.grades.rows.find(r => r[0] === name);
const core = school.grades.rows.filter(r => r[4]);
// rows: [field, value, mark] where mark is "" (unchanged), "new" or "new geo" (added by postcodes.io)
const layers = [
  { name: "Source", tool: "gov.uk, FSA API", title: "Three public sources, each with its own habits",
    text: "Ofsted publishes a monthly file. The FSA answers page by page, 200 venues at a time. Neither knows the other's identifiers.",
    guard: "The number of requests to the FSA is capped, whatever the number of downloaders.",
    caption: "The line published by Ofsted (8 of its " + school.columns + " columns)",
    rows: Object.entries(L).map(([k, v]) => [k, v, ""]) },
  { name: "Landing files", tool: "Python, Redis", title: "Saved to disk exactly as received",
    text: "Each run has its own folder. Nothing is typed, cleaned or filtered, so a later mistake can always be corrected from the original.",
    guard: "The manifest is written last. A folder without one is an unfinished run, and the loader refuses it.",
    caption: "What the manifest adds about the file",
    rows: [["file", "schools.csv", "new"], ["run_id", school.run, "new"], ["fetch_date", school.fetched, "new"],
           ["published_date", school.published, "new"], ["sample", "false", "new"], ["School name", L["School name"], ""], ["Local authority", L["Local authority"], ""]] },
  { name: "Raw store", tool: "MongoDB", title: "One document per record and per run",
    text: "The record is wrapped in an envelope that says where it came from and when. Each run adds its documents, which is how history builds up.",
    guard: "Loading the same run twice adds nothing. The run becomes readable only once its marker says that everything is in.",
    caption: "The document in raw_ofsted_schools",
    rows: [["source", "ofsted", "new"], ["dataset", "schools", "new"], ["run_id", school.run, ""], ["source_key", L.URN, "new"],
           ["payload.School name", L["School name"], ""], ["payload.Inspection start date", L["Inspection start date"], ""], ["payload.Inclusion", L.Inclusion, ""]] },
  { name: "Staging", tool: "PostgreSQL", title: "Typed, checked, and placed in the right district",
    text: `Text becomes dates and numbers. Ofsted files this school under ${L["Local authority"]}, a county the FSA does not use. Its postcode places it in ${school.district.name}, the authority that inspects the food nearby.`,
    guard: "A bad row goes to quarantine with its reason. A bad run is refused as a whole.",
    caption: "The school and its inspection, once staged",
    rows: [["urn", L.URN, ""], ["local_authority_name", L["Local authority"], ""], ["admin_district_code", school.district.code, "new geo"],
           ["la_code", `${G.local_authority} (${school.la})`, "new geo"], ["latitude, longitude", `${G.latitude}, ${G.longitude}`, "new geo"],
           ["inspection_start_date", isoDate, "new"], ["Inclusion", `${grade("Inclusion")[1]} = ${grade("Inclusion")[2]}`, "new"], ["Achievement", `${grade("Achievement")[1]} = ${grade("Achievement")[2]}`, "new"]] },
  { name: "Warehouse", tool: "DuckDB, dbt", title: "A star schema where both worlds share one scale",
    text: "Schools and venues become institutions in the same table, and each grade becomes one row of facts. Every scale, whatever its direction, is converted to 0-100.",
    guard: "The build stops on partial data. Each layer must pass its tests before the next one starts.",
    caption: "Core grades in fact_inspection_measure, on the 0-100 scale",
    rows: core.map(r => [r[0], `${r[1]} = ${num(r[3])}`, "new"]) },
  { name: "Answers", tool: "dbt marts", title: "One score per school, ready for the questions",
    text: "The six core grades are averaged into a score. The worst one sets the band. The five questions read this view and its twin for food venues.",
    guard: "Only the latest graded inspection of a school that is still open is used.",
    caption: "The row in v_school_latest",
    rows: [["urn", L.URN, ""], ["local_authority_name", school.la, ""], ["postcode", G.postcode, ""], ["inspection_date", isoDate, ""],
           ["score", num(school.score), "new"], ["band", school.band, "new"]] },
];
$("layers").innerHTML = layers.map((l, i) => `<button type="button" role="tab" id="layer-${i}" aria-controls="layer"><b>${l.name}</b>${l.tool}</button>`).join("");
function showLayer(i) {
  const l = layers[i];
  [...$("layers").children].forEach((b, j) => {
    b.setAttribute("aria-selected", j === i); b.tabIndex = j === i ? 0 : -1; b.classList.toggle("past", j < i);
  });
  $("layer").setAttribute("aria-labelledby", "layer-" + i);
  $("layer").innerHTML = `<div><h3>${l.title}</h3><p>${esc(l.text)}</p><h4>Safeguard</h4><p>${esc(l.guard)}</p>
    ${i < layers.length - 1 ? `<p style="margin-top:28px"><button type="button" class="go" id="onward">Next: ${l === layers[0] ? "landing files" : layers[i + 1].name.toLowerCase()}</button></p>` : `<p style="margin-top:28px"><a class="go" href="#questions">Run the five questions</a></p>`}</div>
    <table class="record"><caption>${esc(l.caption)}</caption><tbody>${l.rows.map(r => `<tr class="${r[2]}"><td>${esc(r[0])}</td><td>${esc(r[1])}</td></tr>`).join("")}</tbody></table>`;
  if ($("onward")) $("onward").onclick = () => { showLayer(i + 1); $("layers").children[i + 1].focus({ preventScroll: true }); };
}
[...$("layers").children].forEach((b, i) => b.onclick = () => showLayer(i));
arrows($("layers"), showLayer);
showLayer(0);

/* ---------- The five questions ---------- */
const about = {
  q1: { short: "Best combined score", ask: "Which five local authorities have the best combined score for schools and food hygiene?" },
  q2: { short: "Educational food deserts", ask: "Are there educational food deserts, with highly rated schools but no food venue rated 4 or 5?" },
  q3: { short: "Failing venues by weak schools", ask: "What share of failing food venues sits in the same postcode as an Inadequate school?" },
  q4: { short: "Longest since inspection", ask: "Which authorities have waited longest since their last inspections, for both schools and food?" },
  q5: { short: "Waiting venues near schools", ask: "Which regions have the most venues awaiting inspection around schools that require improvement?" },
};
const keys = Object.keys(questions);
const heads = { local_authority: "Authority", fsa_id: "FSA id", inspection_date: "Inspected", score: "Score", band: "Band", school: "School" };
const head = c => heads[c] || (c[0].toUpperCase() + c.slice(1).replaceAll("_", " ")).replace("fsa", "FSA");
// An identifier or a postcode is text: it keeps its digits as they are.
const cell = v => typeof v === "number" ? num(v) : /^\d{4}-\d\d-\d\d$/.test(v) ? new Date(v + "T12:00").toLocaleDateString("en-GB", { day: "numeric", month: "short", year: "numeric" }) : esc(v);
const table = t => `<table><thead><tr>${t.cols.map((c, i) => `<th${typeof t.rows[0][i] === "number" ? ' class="n"' : ""}>${head(c)}</th>`).join("")}</tr></thead>
  <tbody>${t.rows.map(r => `<tr>${r.map(v => `<td${typeof v === "number" ? ' class="n"' : String(v).length < 13 ? ' class="keep"' : ""}>${cell(v)}</td>`).join("")}</tr>`).join("")}</tbody></table>`;
const named = (t, names) => ({ cols: names, rows: t.rows });

function bars(rows, cls, label) {
  const max = Math.max(...rows.map(r => r[1]));
  return `<div class="hbar ${cls}" role="img" aria-label="${esc(label)}">` + rows.map(r =>
    `<div>${esc(r[0])}</div><div title="${esc(r[2] || "")}"><i style="width:${82 * r[1] / max}%"></i><span class="num">${num(r[1])}</span></div>`).join("") + "</div>";
}
function scatter(result) {
  const pts = result.points.rows, W = 560, H = 400, l = 52, b = 44, [mx, my] = result.medians;
  const xs = pts.map(p => p[1]), ys = pts.map(p => p[2]);
  const lo = (a, s) => Math.floor(Math.min(...a) / s) * s, hi = (a, s) => Math.ceil(Math.max(...a) / s) * s;
  const x0 = lo(xs, 100), x1 = hi(xs, 100), y0 = lo(ys, 500), y1 = hi(ys, 500);
  const X = v => l + (v - x0) / (x1 - x0) * (W - l - 8), Y = v => H - b - (v - y0) / (y1 - y0) * (H - b - 22);
  const range = (a, z, s) => Array.from({ length: (z - a) / s + 1 }, (_, i) => a + i * s);
  return `<div class="key"><span class="both"><i class="dot"></i>Above both medians</span><span style="--c:var(--soft)"><i class="dot"></i>Other authorities</span></div>
  <svg class="plot" viewBox="0 0 ${W} ${H}" role="img" aria-label="Average days since the last school and food inspection, one dot per authority. The table below lists every value.">
  ${range(y0, y1, 500).map(v => `<line class="grid" x1="${l}" x2="${W - 8}" y1="${Y(v)}" y2="${Y(v)}"/><text x="${l - 8}" y="${Y(v) + 4}" text-anchor="end">${num(v)}</text>`).join("")}
  ${range(x0, x1, x1 - x0 > 600 ? 200 : 100).map(v => `<text x="${X(v)}" y="${H - b + 20}" text-anchor="middle">${num(v)}</text>`).join("")}
  <line class="med" x1="${X(mx)}" x2="${X(mx)}" y1="12" y2="${H - b}"/>
  <line class="med" x1="${l}" x2="${W - 8}" y1="${Y(my)}" y2="${Y(my)}"/>
  ${[...pts].sort((a, c) => a[3] - c[3]).map(p => `<circle${p[3] ? ' class="hit"' : ""} cx="${X(p[1]).toFixed(1)}" cy="${Y(p[2]).toFixed(1)}" r="4.5" data-tip="${esc(p[0])}: schools ${num(p[1])} days, food ${num(p[2])} days"/>`).join("")}
  <text x="${X(mx) - 6}" y="16" text-anchor="end">Median ${num(mx)}</text><text x="${l + 6}" y="${Y(my) - 7}">Median ${num(my)}</text>
  <text x="${l}" y="${H - 4}">Days since school inspection (average)</text><text x="0" y="8">Days since food inspection</text></svg>`;
}
const answers = {
  q1: r => [`<h5>Answer</h5><p class="answer words">${esc(r.rows.rows[0][1])} leads, but on one school</p>
      <p>It scores ${r.rows.rows[0][4]} out of 100 with a single graded school. ${esc(r.rows.rows[1][1])}, second with ${r.rows.rows[1][4]}, is the first to rest on a solid number of schools.</p>
      <p class="caveat">Merton and Richmond-Upon-Thames share fourth place: ranks use scores rounded to one decimal.</p>`,
    table(named(r.rows, ["rank", "authority", "schools", "food", "combined", "graded_schools"]))],
  q2: r => [`<h5>Answer</h5><p class="answer">None</p><p>Every authority with a highly rated school also has venues rated 4 or 5, and always more than a hundred of them.</p>
      <p class="caveat">An authority is a large area. This does not rule out a smaller neighbourhood without good food venues.</p>`,
    `<h5>Closest to qualifying: fewest venues rated 4 or 5</h5>${bars(r.rows.rows, "venue", "Authorities with the fewest venues rated 4 or 5")}`],
  q3: r => [`<h5>Answer</h5><p class="answer">${r.pct}%</p><p>${r.same} of the ${num(r.failing)} failing venues share a postcode with an Inadequate school.</p>
      <p class="caveat">A postcode often covers a single street, and only ${r.inadequate} schools are Inadequate. Two matches neither show nor rule out a link.</p>`,
    `<h5>The two matches</h5>${table(questions.q3.steps.at(-1).sample)}`],
  q4: r => [`<h5>Answer</h5><p class="answer words">${r.both} authorities are late on both</p><p>${esc(r.rows.rows[0][0])} comes first: ${num(r.rows.rows[0][1])} days on average for schools, ${num(r.rows.rows[0][2])} for food.</p>
      <div style="margin-top:22px">${table(named(r.rows, ["authority", "days_schools", "days_food"]))}</div>
      <p class="caveat">Late means above the median of all authorities, not beyond a legal deadline.</p>`,
    scatter(r) + `<details><summary>All ${r.points.rows.length} authorities</summary><div>${table({ cols: ["authority", "days_schools", "days_food"], rows: r.points.rows.map(p => p.slice(0, 3)) })}</div></details>`],
  q5: r => [`<h5>Answer</h5><p class="answer words">${esc(r.rows.rows[0][0])}, far ahead</p><p>${num(r.rows.rows[0][3])} venues await inspection per school that requires improvement, against ${num(r.rows.rows[1][3])} in ${esc(r.rows.rows[1][0])}.</p>
      <p class="caveat">The figure is not adjusted for the number of venues in each region, so dense cities rank higher.</p>`,
    `<h5>Venues awaiting inspection within a mile, per school</h5>${bars(r.rows.rows.map(x => [x[0], x[3]]), "venue", "Venues awaiting inspection per school, by region")}
     <details><summary>Schools and venues behind each figure</summary><div>${table(named(r.rows, ["region", "schools", "venues_waiting", "per_school"]))}</div></details>`],
};

let q = 0, at = -1, timer = null; // at: -1 before the run, n = step n, steps.length = the answer
const steps = () => questions[keys[q]].steps;

$("tabs").innerHTML = keys.map((k, i) => `<button type="button" role="tab" id="${k}" aria-controls="player"><span class="disc">${i + 1}</span>${about[k].short}</button>`).join("");
[...$("tabs").children].forEach((b, i) => b.onclick = () => choose(i));
arrows($("tabs"), choose);

function choose(i) {
  stop(); q = i; at = -1;
  [...$("tabs").children].forEach((b, j) => { b.setAttribute("aria-selected", j === i); b.tabIndex = j === i ? 0 : -1; });
  $("player").setAttribute("aria-labelledby", keys[i]);
  $("ask").textContent = about[keys[i]].ask;
  drawThread(); render();
}

/* The thread: schools on the top line, venues on the bottom line, joined in the middle. */
const laneY = { school: 38, both: 102, venue: 166 };
function drawThread() {
  const s = steps(), W = $("thread").clientWidth, left = 170, right = W - 50;
  const X = i => left + (right - left) * i / s.length;
  const last = lane => s.findLastIndex(x => x.lane === lane), joint = s.findIndex(x => x.lane === "both");
  const links = [];
  for (const lane of ["school", "venue", "both"]) {
    const own = s.flatMap((x, i) => x.lane === lane ? [i] : []);
    own.slice(1).forEach((i, k) => links.push([own[k], i, lane]));
  }
  links.push([last("school"), joint, "school"], [last("venue"), joint, "venue"], [s.length - 1, s.length, "both"]);
  const y = i => laneY[i === s.length ? "both" : s[i].lane];
  $("thread").innerHTML = `<svg aria-hidden="true">${links.map(([a, b, lane]) => {
      const turn = Math.max(X(a) + 20, X(b) - 70);
      return `<path class="${lane}" data-to="${b}" d="M${X(a)} ${y(a)}${y(a) === y(b) ? "" : `H${turn}C${turn + 40} ${y(a)} ${X(b) - 45} ${y(b)} ${X(b)} ${y(b)}`}${y(a) === y(b) ? `H${X(b)}` : ""}"/>`;
    }).join("")}</svg>
    <span class="lane-name school" style="top:${laneY.school}px"><i class="dot"></i>Schools</span>
    <span class="lane-name venue" style="top:${laneY.venue}px"><i class="dot"></i>Food venues</span>` +
    s.map((x, i) => `<button type="button" class="node ${x.lane}" data-i="${i}" style="left:${X(i)}px;top:${y(i)}px" aria-label="Step ${i + 1}: ${esc(x.title)}">${i + 1}</button>
      <span class="count" data-c="${i}" style="left:${X(i)}px;top:${y(i) + 35}px" hidden>${num(x.kept)}</span>`).join("") +
    `<button type="button" class="node both" data-i="${s.length}" style="left:${X(s.length)}px;top:${laneY.both}px" aria-label="Answer">=</button>`;
  $("thread").querySelectorAll(".node").forEach(n => n.onclick = () => { stop(); go(+n.dataset.i); });
}

function go(i) { at = Math.max(-1, Math.min(i, steps().length)); render(); }
function stop() { clearTimeout(timer); timer = null; }
function tick() { timer = setTimeout(() => { go(at + 1); if (at < steps().length) tick(); else { stop(); buttons(); } }, 4200); }
function buttons() {
  const end = at === steps().length;
  $("play").textContent = timer ? "Pause" : at < 0 ? "Run query" : end ? "Run again" : "Resume";
  $("prev").disabled = at < 0; $("next").disabled = $("skip").disabled = end;
}
$("play").onclick = () => {
  if (timer) stop(); else { go(at === steps().length ? 0 : at + 1); if (at < steps().length) tick(); }
  buttons();
};
$("prev").onclick = () => { stop(); go(at - 1); };
$("next").onclick = () => { stop(); go(at + 1); };
$("skip").onclick = () => { stop(); go(steps().length); };

function render() {
  $("tip").hidden = true;
  const s = steps(), stage = $("stage");
  $("thread").querySelectorAll(".node").forEach(n => {
    n.classList.toggle("done", +n.dataset.i < at); n.classList.toggle("now", +n.dataset.i === at);
    if (+n.dataset.i === at) n.setAttribute("aria-current", "step"); else n.removeAttribute("aria-current");
  });
  $("thread").querySelectorAll("path").forEach(p => p.classList.toggle("on", +p.dataset.to <= at));
  $("thread").querySelectorAll(".count").forEach(c => c.hidden = +c.dataset.c > at);
  if (at < 0) {
    stage.innerHTML = `<p class="idle lead">This query takes ${s.length} steps. Run it, or select any step above.</p>`;
  } else if (at === s.length) {
    stage.innerHTML = answers[keys[q]](questions[keys[q]].result).map(h => `<div>${h}</div>`).join("");
  } else {
    const x = s[at];
    const out = x.dropped.map(d => `<li><span class="num">${num(d.n)}</span><span>${esc(d.why)}</span></li>`).join("");
    const lost = x.read - x.used;
    stage.innerHTML = `<div class="${x.lane}"><h5>Step ${at + 1} of ${s.length}</h5><h4>${esc(x.title)}</h4><p>${esc(x.text)}</p>
      <div class="flow"><div><b>${num(x.read)}</b><span>${x.unit} read</span></div><i aria-label="become">&rarr;</i><div><b id="kept">${num(x.kept)}</b><span>${x.keptUnit} ${x.grouped ? "obtained" : "kept"}</span></div></div>
      <div class="bar" aria-hidden="true"><div class="${x.used ? "" : "none"}" style="flex:${x.used}"></div><div class="${lost ? "" : "none"}" style="flex:${lost}"></div></div>
      <ul class="out"><li><span class="num">${num(x.used)}</span><span>${x.grouped ? "used: " + esc(x.grouped.replace(/^[\d,]+ /, "")) : "kept"}</span></li>${lost ? out : `<li><span class="num">0</span><span>left out</span></li>`}</ul></div>
      <div><h5>Tables read: ${x.tables.join(", ")}</h5><pre>${esc(x.sql)}</pre><p class="from">Excerpt from ${x.model.split("/").at(-1)}</p>
      ${x.sample ? `<h5>${x.kept ? "A few rows after this step" : "Fewest venues rated 4 or 5, by authority"}</h5>${table(x.sample)}` : ""}</div>`;
    countUp($("kept"), x.read, x.kept);
  }
  $("status").textContent = at < 0 ? "" : at === s.length ? "Answer: " + stage.querySelector(".answer").textContent : `Step ${at + 1}: ${s[at].title}. ${num(s[at].kept)} ${s[at].keptUnit}.`;
  stage.classList.remove("enter"); void stage.offsetWidth; stage.classList.add("enter");
  stage.querySelectorAll("[data-tip]").forEach(c => {
    c.onpointermove = e => { $("tip").textContent = c.dataset.tip; $("tip").hidden = false; $("tip").style.left = Math.min(e.clientX + 14, innerWidth - 290) + "px"; $("tip").style.top = e.clientY + 14 + "px"; };
    c.onpointerleave = () => $("tip").hidden = true;
  });
  buttons();
}
function countUp(el, from, to) {
  if (calm || document.hidden) return;
  const t0 = performance.now();
  (function frame(t) {
    if (!el.isConnected) return;
    const k = Math.min(1, Math.max(0, (t - t0) / 900)), e = 1 - (1 - k) ** 4;
    el.textContent = num(Math.round(from + (to - from) * e));
    if (k < 1) requestAnimationFrame(frame);
  })(t0);
}

/* pipeline.html#q3 opens that question. */
function fromHash() {
  const i = keys.indexOf(location.hash.slice(1));
  if (i >= 0) { choose(i); $("questions").scrollIntoView(); }
}
choose(0);
fromHash();
addEventListener("hashchange", fromHash);
addEventListener("resize", () => { drawThread(); render(); });
