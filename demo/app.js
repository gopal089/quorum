// The page side of the demo. All the Raft work happens in Go, compiled to
// quorum.wasm; this file only calls it and draws what it reports:
//
//   1. load quorum.wasm, which puts a global object named `quorum` here,
//   2. call quorum.step() TicksPerSecond times a second,
//   3. after each step, read quorum.state() (JSON) and draw it,
//   4. turn button clicks into calls such as quorum.killLeader().
"use strict";

const $ = (id) => document.getElementById(id);
const SVG = "http://www.w3.org/2000/svg";

function svg(tag, attrs = {}, text = "") {
  const el = document.createElementNS(SVG, tag);
  for (const [k, v] of Object.entries(attrs)) el.setAttribute(k, v);
  if (text) el.textContent = text;
  return el;
}

// Set text only when it changes, so screen readers are not told twice.
function setText(el, text) {
  if (el.textContent !== text) el.textContent = text;
}

// ---- term colours ----

const COLOURS = ["#1f5fbf", "#c2255c", "#19764a", "#b04f00", "#6d38b5", "#0b7285"];
const termColour = (term) => (term > 0 ? COLOURS[(term - 1) % COLOURS.length] : "#7b8894");

// ---- where things are ----

const CENTRE = { x: 340, y: 232 };
const RADIUS = 162;
const NODE_R = 40;
const place = (id) => {
  if (id === 0) return CENTRE; // the clients
  const angle = -Math.PI / 2 + ((id - 1) * 2 * Math.PI) / 5;
  return { x: CENTRE.x + RADIUS * Math.cos(angle), y: CENTRE.y + RADIUS * Math.sin(angle) };
};
const IDS = [1, 2, 3, 4, 5];

// The cut is a straight line between the two groups. `group` holds two
// nodes that sit next to each other, so it is at right angles to the
// direction from the centre to the point between them.
function cutGeometry(group) {
  const [a, b] = group.map(place);
  const dx = (a.x + b.x) / 2 - CENTRE.x;
  const dy = (a.y + b.y) / 2 - CENTRE.y;
  const len = Math.hypot(dx, dy);
  const dir = { x: dx / len, y: dy / len };
  return { dir, dist: RADIUS * 0.33 };
}
const side = (cut, p) => (p.x - CENTRE.x) * cut.dir.x + (p.y - CENTRE.y) * cut.dir.y - cut.dist;

// ---- one-time drawing ----

const edges = [];
const nodeEls = new Map();
const rows = new Map();

function build() {
  for (const a of IDS) {
    for (const b of IDS.filter((b) => b > a)) {
      const p = place(a), q = place(b);
      const el = svg("line", { x1: p.x, y1: p.y, x2: q.x, y2: q.y, class: "edge" });
      $("edges").append(el);
      edges.push({ a, b, el });
    }
  }
  for (const id of IDS) {
    const { x, y } = place(id);
    const g = svg("g", { class: "node", role: "button", tabindex: 0, transform: `translate(${x} ${y})` });
    // The label goes on the outer side, clear of the lines and of the cut.
    const role = svg("text", { class: "role", ...{
      1: { y: -56 }, 2: { x: 56, y: 5, style: "text-anchor:start" }, 3: { y: 66 }, 4: { y: 66 },
      5: { x: -56, y: 5, style: "text-anchor:end" },
    }[id] });
    const term = svg("text", { class: "term", y: 19 });
    g.append(svg("circle", { class: "halo", r: NODE_R + 9 }), svg("circle", { class: "disc", r: NODE_R }),
      svg("text", { class: "name", y: 2 }, `n${id}`), term, role);
    const toggle = () => { const n = state.nodes[id - 1]; act(n.up ? quorum.kill(id) : quorum.restart(id)); };
    g.addEventListener("click", toggle);
    g.addEventListener("keydown", (e) => {
      if (e.key === "Enter" || e.key === " ") { e.preventDefault(); toggle(); }
    });
    $("nodes").append(g);
    nodeEls.set(id, { g, role, term });

    const row = document.createElement("div");
    row.className = "row";
    const who = document.createElement("span");
    who.className = "who";
    who.textContent = `n${id}`;
    const cells = Array.from({ length: 24 }, () => {
      const c = document.createElement("span");
      c.className = "cell";
      return c;
    });
    row.append(who, ...cells);
    $("logs").append(row);
    rows.set(id, { row, cells });
  }
}

// ---- drawing one tick's state ----

let state = null;
let lastLeader = 0;
let drawnCut = "";

const ROLE_TEXT = { follower: "", leader: "leader", candidate: "wants votes", "pre-candidate": "wants votes", down: "down" };
const ROLE_CLASS = { candidate: "candidate", "pre-candidate": "candidate", leader: "leader", down: "down", follower: "" };

function drawState() {
  setText($("headline"), state.headline);
  setText($("detail"), state.detail);

  for (const n of state.nodes) {
    const { g, role, term } = nodeEls.get(n.id);
    const cls = `node ${ROLE_CLASS[n.role]}`;
    if (g.getAttribute("class") !== cls) g.setAttribute("class", cls);
    g.style.setProperty("--term", termColour(n.term));
    setText(role, ROLE_TEXT[n.role]);
    setText(term, `term ${n.term}`);
    const label = `n${n.id}, ${n.role}, term ${n.term}. ${n.up ? "Kill it" : "Restart it"}`;
    if (g.getAttribute("aria-label") !== label) g.setAttribute("aria-label", label);
    drawLog(n);
  }

  if (state.leader && state.leader !== lastLeader) {
    const { x, y } = place(state.leader);
    const ring = svg("circle", { cx: x, cy: y, class: "won" });
    ring.style.setProperty("--term", termColour(state.nodes[state.leader - 1].term));
    ring.addEventListener("animationend", () => ring.remove());
    $("pulse").replaceChildren(ring);
  }
  lastLeader = state.leader;

  drawCut();
  drawEvents();
  drawAnswer();

  $("kill").disabled = !state.leader;
  $("restart").disabled = state.nodes.every((n) => n.up);
  $("cut").disabled = Boolean(state.cut);
  $("heal").disabled = !state.cut;
  $("put").disabled = $("get").disabled = Boolean(state.op && !state.op.done);
}

function drawLog(n) {
  const { row, cells } = rows.get(n.id);
  row.className = n.up ? "row" : "row down";
  cells.forEach((el, i) => {
    const c = n.log[i];
    const cls = !c ? "cell" : c.snapshot ? "cell snapshot" : c.committed ? "cell entry committed" : "cell entry";
    if (el.className !== cls) el.className = cls;
    el.style.setProperty("--term", c ? termColour(c.term) : "transparent");
    const title = !c ? "" : c.snapshot ? `Entry ${c.index}: in the snapshot`
      : `Entry ${c.index}, term ${c.term}: ${c.command}${c.committed ? "" : " (not committed yet)"}`;
    if (el.title !== title) el.title = title;
  });
}

function drawCut() {
  const key = String(state.cut || "");
  if (key === drawnCut) return;
  drawnCut = key;
  const line = $("cutline");
  line.toggleAttribute("hidden", !state.cut);
  line.replaceChildren();
  for (const e of edges) {
    e.el.classList.toggle("broken", Boolean(state.cut) && state.cut.includes(e.a) !== state.cut.includes(e.b));
  }
  if (!state.cut) return;
  const { dir, dist } = cutGeometry(state.cut);
  const mid = { x: CENTRE.x + dir.x * dist, y: CENTRE.y + dir.y * dist };
  const half = 196;
  line.append(svg("line", {
    x1: mid.x - dir.y * half, y1: mid.y + dir.x * half, x2: mid.x + dir.y * half, y2: mid.y - dir.x * half,
  }));
}

function drawEvents() {
  const list = $("events");
  for (const e of state.events) {
    const li = document.createElement("li");
    li.className = e.kind;
    const tick = document.createElement("span");
    tick.className = "tick";
    tick.textContent = e.tick;
    const text = document.createElement("span");
    text.textContent = e.text;
    li.append(tick, text);
    list.prepend(li);
  }
  while (list.children.length > 400) list.lastChild.remove();
}

function drawAnswer() {
  const op = state.op;
  if (!op) return;
  let text;
  if (!op.done) {
    const waited = (state.tick - op.started) / quorum.ticksPerSecond;
    text = waited < 4 ? `${op.kind === "put" ? "Putting" : "Getting"} ${op.key}…`
      : `Still waiting for ${op.kind} ${op.key}. It will finish once a leader can reach a majority.`;
  } else if (op.kind === "put") {
    text = `Saved ${op.key} = ${op.value || "(empty)"} on a majority of the nodes.`;
  } else {
    text = op.found ? `${op.key} is ${op.output || "(empty)"}.` : `${op.key} has no value yet. Put one first.`;
  }
  setText($("answer"), text);
}

// ---- messages, drawn on every animation frame ----

const messageEls = new Map();
const reducedMotion = matchMedia("(prefers-reduced-motion: reduce)");

function messageShape(m) {
  const g = svg("g", { class: m.mine ? "mine" : "" });
  g.style.setProperty("--term", termColour(m.term));
  const cls = `m-${m.kind}`;
  switch (m.kind) {
    case "heartbeat": g.append(svg("circle", { r: 4.5, class: cls })); break;
    case "ack": g.append(svg("circle", { r: 3.5, class: cls })); break;
    case "entries": g.append(svg("rect", { x: -8, y: -8, width: 16, height: 16, rx: 2, class: cls })); break;
    case "snapshot": g.append(svg("rect", { x: -13, y: -11, width: 26, height: 22, rx: 3, class: cls })); break;
    case "vote-request":
      g.append(svg("circle", { r: 10, class: cls }), svg("text", { y: 5, class: "m-vote-request-mark" }, "?")); break;
    case "vote-yes": g.append(svg("circle", { r: 10, class: cls }), svg("path", { d: "M-4.5 .5l3 3 6-7", class: "m-mark" })); break;
    case "vote-no": g.append(svg("circle", { r: 10, class: cls }), svg("path", { d: "M-4-4l8 8M4-4l-8 8", class: "m-mark" })); break;
    default: g.append(svg("path", { d: m.mine ? "M0-11l11 11-11 11-11-11z" : "M0-7l7 7-7 7-7-7z", class: cls }));
  }
  return g;
}

function drawMessages(now) {
  const live = new Set();
  const cut = state.cut && cutGeometry(state.cut);
  for (const m of state.messages) {
    live.add(m.seq);
    let el = messageEls.get(m.seq);
    if (!el) {
      el = messageShape(m);
      messageEls.set(m.seq, el);
      $("messages").append(el);
    }
    const from = place(m.from), to = place(m.to);
    const len = Math.hypot(to.x - from.x, to.y - from.y);
    const ux = (to.x - from.x) / len, uy = (to.y - from.y) / len;
    // Start and end at the rims, and keep to the right-hand side of the
    // line so that both directions can be seen.
    const start = m.from ? NODE_R : 24, end = len - (m.to ? NODE_R : 24);
    let p = Math.min(1, Math.max(0, (now - m.sent) / (m.at - m.sent)));
    if (reducedMotion.matches) p = 0.5;
    let opacity = 1;
    if (m.blocked && cut) {
      // It gets as far as the cut and disappears there.
      const a = side(cut, from), b = side(cut, to);
      const stop = (a / (a - b) * len - start) / (end - start);
      if (p > stop) { opacity = Math.max(0, 1 - (p - stop) * 5); p = stop; }
    } else if (m.to && !state.nodes[m.to - 1].up && p > 0.8) {
      opacity = (1 - p) * 5; // nobody is there to receive it
    }
    const d = start + p * (end - start);
    el.setAttribute("transform", `translate(${from.x + ux * d - uy * 7} ${from.y + uy * d + ux * 7})`);
    el.style.opacity = opacity;
  }
  for (const [seq, el] of messageEls) {
    if (!live.has(seq)) { el.remove(); messageEls.delete(seq); }
  }
}

// ---- the linearizability check ----

let checkedOps = 0;
let nextCheck = 0;

function maybeCheck(now) {
  if (state.opsDone === checkedOps || now < nextCheck) return;
  checkedOps = state.opsDone;
  const began = performance.now();
  const r = JSON.parse(quorum.check());
  // At most once a second, and never more than 5% of the time.
  nextCheck = now + Math.max(1000, 20 * (performance.now() - began));

  const ok = r.pass && r.violations === 0;
  $("check").classList.toggle("fail", !ok);
  setText($("verdict"), ok ? "PASS" : "FAIL");
  if (!r.pass) {
    setText($("evidence"), `The answers for ${r.badKeys.join(", ")} can't be explained by one copy of the data. This is a bug.`);
  } else if (!ok) {
    setText($("evidence"), `The simulator saw ${r.violations} broken Raft safety rules. This is a bug.`);
  } else {
    const n = r.operations;
    setText($("evidence"), `All ${n} answered request${n === 1 ? "" : "s"} so far fit a single copy of the data that never failed. ` +
      (r.waiting ? `${r.waiting} more ${r.waiting === 1 ? "is" : "are"} waiting for an answer. ` : "") +
      `Raft safety rules broken: 0.`);
  }
}

// ---- controls ----

let hintTimer = 0;

// act shows why a control did nothing, or draws its effect at once.
function act(problem) {
  if (problem) {
    setText($("hint"), problem[0].toUpperCase() + problem.slice(1) + ".");
    clearTimeout(hintTimer);
    hintTimer = setTimeout(() => setText($("hint"), "Or click any node to kill it or bring it back."), 4000);
    return;
  }
  readState();
}

function wireControls() {
  $("kill").onclick = () => act(quorum.killLeader());
  $("restart").onclick = () => act(quorum.restart(0));
  $("cut").onclick = () => act(quorum.cut());
  $("heal").onclick = () => act(quorum.heal());
  $("kv").onsubmit = (e) => { e.preventDefault(); kv(quorum.put($("key").value.trim(), $("value").value)); };
  $("get").onclick = () => kv(quorum.get($("key").value.trim()));
  $("all").onchange = (e) => $("events").classList.toggle("all", e.target.checked);
  for (const r of document.getElementsByName("speed")) r.onchange = () => { speed = Number(r.value); };
}

function kv(problem) {
  if (problem) setText($("answer"), problem[0].toUpperCase() + problem.slice(1) + ".");
  else readState();
}

// ---- the main loop ----

let speed = 1;

function readState() {
  state = JSON.parse(quorum.state());
  drawState();
}

function run() {
  let last = performance.now();
  let owed = 0; // simulated ticks to catch up on, with a fraction
  const frame = (now) => {
    // A hidden tab gets no frames: carry on from where it stopped.
    owed += (Math.min(now - last, 250) / 1000) * quorum.ticksPerSecond * speed;
    last = now;
    while (owed >= 1) {
      quorum.step();
      readState();
      owed -= 1;
    }
    drawMessages(state.tick + owed);
    maybeCheck(now);
    requestAnimationFrame(frame);
  };
  requestAnimationFrame(frame);
}

async function load() {
  const go = new Go(); // from wasm_exec.js, which ships with Go
  const response = await fetch("quorum.wasm");
  if (!response.ok) throw new Error(`quorum.wasm: HTTP ${response.status}`);
  const { instance } = await WebAssembly.instantiate(await response.arrayBuffer(), go.importObject);
  go.run(instance); // returns once main() has set up the `quorum` object
}

load().then(() => {
  const seed = Number.parseInt(new URLSearchParams(location.search).get("seed"), 10);
  const problem = quorum.start(Number.isSafeInteger(seed) ? seed : quorum.defaultSeed);
  if (problem) throw new Error(problem);
  build();
  wireControls();
  readState();
  run();
}).catch((err) => {
  console.error(err);
  $("headline").textContent = "The demo could not start";
  $("detail").textContent = location.protocol === "file:"
    ? "Browsers don't load WebAssembly from a file. Run make demo-serve, then open http://localhost:8090."
    : "Reload the page to try again. It needs a browser with WebAssembly, which every current one has.";
});
