// PFC simulator dashboard. Polls /api/state and renders topology, queues,
// dependency graph, metrics, detections, flows and the event log.
const $ = (id) => document.getElementById(id);
const KB = (b) => (b / 1024).toFixed(1) + " KiB";
const MB = (b) => (b / 1048576).toFixed(2) + " MiB";
const TICK_US = 0.05;

let state = null;
let scenarios = [], profiles = [];
let pollTimer = null;

async function api(path, opts) {
  const r = await fetch(path, opts);
  if (!r.ok) throw new Error(await r.text());
  return r.json();
}

async function init() {
  scenarios = await api("/api/scenarios");
  profiles = await api("/api/profiles");
  fillSelect($("scenario"), scenarios.map((s) => [s.id, s.name]), "incast-storm");
  fillSelect($("profile"), profiles.map((p) => [p.name, p.name]), "balanced");

  $("apply").onclick = configure;
  $("run").onclick = () => control({ action: "run", speed: +$("speed").value });
  $("pause").onclick = () => control({ action: "pause" });
  $("step").onclick = () => control({ action: "step", steps: +$("speed").value });
  $("speed").onchange = (e) => control({ action: "speed", speed: +e.target.value });
  $("compare").onclick = compare;

  await configure();
  pollLoop();
}

function fillSelect(sel, pairs, def) {
  sel.innerHTML = "";
  for (const [v, label] of pairs) {
    const o = document.createElement("option");
    o.value = v; o.textContent = label;
    if (v === def) o.selected = true;
    sel.appendChild(o);
  }
}

async function configure() {
  await api("/api/control", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({
      action: "configure",
      scenario: $("scenario").value,
      profile: $("profile").value,
      seed: +$("seed").value || 42,
      ticks: 120000,
    }),
  });
  $("compareCard").style.display = "none";
  await refresh();
}

async function control(body) {
  await api("/api/control", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(body),
  });
  await refresh();
}

function pollLoop() {
  setInterval(async () => {
    if (state && !state.running) return;
    await refresh();
  }, 250);
}

async function refresh() {
  state = await api("/api/state");
  renderAll();
}

function renderAll() {
  $("clock").textContent = `tick ${state.tick} / ${state.maxTicks}` +
    (state.running ? " · 运行中" : " · 暂停");
  renderMetrics();
  drawTopology();
  drawChart();
  renderQueues();
  renderDetections();
  renderFlows();
  renderEvents();
}

function renderMetrics() {
  const t = state.totals;
  const items = [
    ["已接收吞吐", MB(t.rxBytes), "acc"],
    ["普通丢包", KB(t.lossyDrops), t.lossyDrops ? "warn" : "good"],
    ["无损违规", t.losslessDrops, t.losslessDrops ? "bad" : "good"],
    ["看门狗丢弃", KB(t.watchdogDrops), t.watchdogDrops ? "warn" : "good"],
    ["暂停队列数", t.pausedQueues, "warn"],
    ["被屏蔽队列", t.blockedQueues, "bad"],
    ["隔离端口", t.isolatedPorts, "bad"],
    ["无辜牵连(字节·tick)", t.innocentByteTicks.toExponential(1), "pur"],
  ];
  $("metrics").innerHTML = items.map(([k, v, c]) =>
    `<div class="metric"><div class="v ${c}">${v}</div><div class="k">${k}</div></div>`).join("");
}

// ---- topology + dependency graph on canvas ----
function devPos(id) {
  const d = state.devices.find((x) => x.id === id);
  return d ? d.xy : [0, 0];
}

function drawTopology() {
  const cv = $("topo");
  fitCanvas(cv);
  const ctx = cv.getContext("2d");
  const W = cv.width, H = cv.height;
  ctx.clearRect(0, 0, W, H);

  const isolatedSet = new Set();
  for (const l of state.links) if (l.isolated) {
    isolatedSet.add(l.aDev + "-" + l.aPort);
    isolatedSet.add(l.bDev + "-" + l.bPort);
  }
  const cycleEdges = new Set();
  for (const c of state.cycles) for (let i = 0; i < c.length - 1; i++)
    cycleEdges.add(c[i] + ">" + c[i + 1]);

  // links
  for (const l of state.links) {
    const [x1, y1] = devPos(l.aDev), [x2, y2] = devPos(l.bDev);
    ctx.beginPath();
    ctx.moveTo(x1, y1); ctx.lineTo(x2, y2);
    ctx.strokeStyle = l.isolated ? "#f85149" : "#30363d";
    ctx.lineWidth = l.isolated ? 3 : 2;
    if (l.inFlightAB + l.inFlightBA > 0) {
      ctx.strokeStyle = l.isolated ? "#f85149" : "#2f6f9f";
    }
    ctx.stroke();
    // link label: rate / length
    const mx = (x1 + x2) / 2, my = (y1 + y2) / 2;
    ctx.fillStyle = "#8b949e";
    ctx.font = "10px monospace";
    ctx.fillText(`${l.rateGbps}G/${l.lengthM}m`, mx - 18, my - 4);
  }

  // pause dependency edges (drawn on top, curved)
  for (const e of state.pauseEdges) {
    const a = keyToPort(e.from), b = keyToPort(e.to);
    if (!a || !b) continue;
    const [x1, y1] = devPos(a.dev), [x2, y2] = devPos(b.dev);
    const isCycle = cycleEdges.has(e.from + ">" + e.to);
    ctx.beginPath();
    const mx = (x1 + x2) / 2, my = (y1 + y2) / 2;
    ctx.moveTo(x1, y1);
    ctx.quadraticCurveTo(mx + 14, my - 14, x2, y2);
    ctx.strokeStyle = isCycle ? "#f85149" : (e.direct ? "#d29922" : "#bc8cff");
    ctx.lineWidth = 2.5;
    ctx.setLineDash(e.direct ? [] : [5, 4]);
    ctx.stroke();
    ctx.setLineDash([]);
    arrowHead(ctx, x1, y1, mx + 14, my - 14, x2, y2, ctx.strokeStyle);
    ctx.fillStyle = ctx.strokeStyle;
    ctx.font = "10px monospace";
    ctx.fillText("p" + e.pri, mx, my - 16);
  }

  // devices
  for (const d of state.devices) {
    const [x, y] = d.xy;
    const r = d.kind === "switch" ? 13 : 9;
    ctx.beginPath();
    ctx.arc(x, y, r, 0, Math.PI * 2);
    ctx.fillStyle = d.kind === "switch" ? "#1f6feb" :
      (d.pauseStorm ? "#f85149" : "#3fb950");
    ctx.fill();
    ctx.strokeStyle = "#0d1117"; ctx.lineWidth = 2; ctx.stroke();
    ctx.fillStyle = "#e6edf3";
    ctx.font = "11px sans-serif";
    ctx.textAlign = "center";
    ctx.fillText(d.name, x, y + r + 13);
    if (d.pauseStorm) {
      ctx.fillStyle = "#f85149";
      ctx.fillText("⚡风暴", x, y - r - 5);
    }
    ctx.textAlign = "left";
  }
}

function keyToPort(key) {
  const [dev, port] = key.split("/").map(Number);
  return { dev, port };
}

function arrowHead(ctx, x1, y1, cx, cy, x2, y2, color) {
  const ang = Math.atan2(y2 - cy, x2 - cx);
  const s = 7;
  ctx.fillStyle = color;
  ctx.beginPath();
  ctx.moveTo(x2, y2);
  ctx.lineTo(x2 - s * Math.cos(ang - 0.4), y2 - s * Math.sin(ang - 0.4));
  ctx.lineTo(x2 - s * Math.cos(ang + 0.4), y2 - s * Math.sin(ang + 0.4));
  ctx.closePath();
  ctx.fill();
}

function fitCanvas(cv) {
  const w = cv.parentElement.clientWidth - 24;
  const dpr = window.devicePixelRatio || 1;
  cv.style.width = w + "px";
  cv.width = w * dpr; cv.height = 460 * dpr;
  cv.getContext("2d").scale(dpr, dpr);
}

// ---- time-series chart ----
function drawChart() {
  const cv = $("chart");
  fitCanvas(cv);
  const ctx = cv.getContext("2d");
  const W = cv.width / (window.devicePixelRatio || 1);
  const H = 150;
  ctx.clearRect(0, 0, W, H);
  const s = state.samples;
  if (s.length < 2) return;
  const series = [
    (x) => x.rxBytes, "#58a6ff",
    (x) => x.txBytes, "#3fb950",
    (x) => x.lossyDrops, "#d29922",
    (x) => x.totalQueueBytes, "#bc8cff",
  ];
  const maxV = Math.max(1, ...s.map((x) => Math.max(x.rxBytes, x.txBytes, x.totalQueueBytes)));
  for (let k = 0; k < series.length; k += 2) {
    const [fn, color] = [series[k], series[k + 1]];
    ctx.beginPath();
    s.forEach((x, i) => {
      const px = (i / (s.length - 1)) * W;
      const py = H - (fn(x) / maxV) * (H - 20) - 6;
      i ? ctx.lineTo(px, py) : ctx.moveTo(px, py);
    });
    ctx.strokeStyle = color; ctx.lineWidth = 1.5; ctx.stroke();
  }
  ctx.fillStyle = "#8b949e"; ctx.font = "10px monospace";
  ctx.fillText("●接收 ●发送  ▲丢包 ■队列字节", 8, 14);
}

// ---- queue table ----
function renderQueues() {
  const rows = state.queues
    .filter((q) => q.bytes > 0 || q.paused || q.blocked || q.isolated || q.dropBytes > 0)
    .sort((a, b) => b.bytes - a.bytes)
    .slice(0, 60);
  $("queues").querySelector("tbody").innerHTML = rows.map((q) => {
    const status = q.isolated ? `<span class="tag isolated">已隔离</span>`
      : q.blocked ? `<span class="tag blocked">屏蔽中</span>`
      : q.paused ? `<span class="tag paused">暂停</span>`
      : `<span class="tag ok">正常</span>`;
    const cls = q.lossy ? "lossy" : "lossless";
    return `<tr>
      <td>${q.devName}/p${q.port}</td>
      <td class="small">${q.side === "ingress" ? "入向" : "出向"}</td>
      <td><span class="tag ${cls}">p${q.pri}${q.lossy ? " 普通" : " 无损"}</span></td>
      <td>${KB(q.bytes)} / ${KB(q.limit)}</td>
      <td><span class="bar ${q.lossy ? "lossy" : ""}"><i style="width:${Math.min(100, q.fillPct).toFixed(0)}%"></i></span>
        ${q.fillPct.toFixed(0)}%</td>
      <td>${status}</td>
      <td>${q.pauseHold}</td>
      <td class="${q.dropBytes ? "warn" : ""}">${KB(q.dropBytes)}</td>
    </tr>`;
  }).join("");
}

// ---- detections ----
function renderDetections() {
  const rows = state.detections.map((d) => {
    const active = d.clearedAt < 0;
    const kind = d.kind === "watchdog"
      ? `<span class="tag blocked">网卡看门狗</span>`
      : `<span class="tag isolated">端口死锁隔离</span>`;
    const dev = state.devices[d.dev];
    return `<tr>
      <td>${kind}</td>
      <td>${dev ? dev.name : d.dev}/p${d.port}</td>
      <td>p${d.pri}</td>
      <td>${d.detectedAt}</td>
      <td>${(d.detectedAt * TICK_US).toFixed(1)}</td>
      <td>${active ? `<span class="tag ${d.kind === "watchdog" ? "blocked" : "isolated"}">生效中</span>`
        : `<span class="tag ok">已恢复@${d.clearedAt}</span>`}</td>
    </tr>`;
  }).join("");
  $("detections").querySelector("tbody").innerHTML = rows ||
    `<tr><td colspan="6" class="small">暂无检测事件</td></tr>`;
}

// ---- flows / innocent traffic ----
function renderFlows() {
  $("flows").querySelector("tbody").innerHTML = state.flows.map((f) => {
    const innocent = f.innocentByteTicks;
    return `<tr>
      <td>${f.name}</td>
      <td class="small">${f.srcName}→${f.dstName}</td>
      <td><span class="tag ${f.pri >= 2 ? "lossless" : "lossy"}">p${f.pri}</span></td>
      <td>${KB(f.txBytes)}</td>
      <td>${KB(f.rxBytes)}</td>
      <td class="${f.dropBytes ? "warn" : ""}">${KB(f.dropBytes)}</td>
      <td>${f.blockedByteTicks.toExponential(1)}</td>
      <td class="${innocent ? "pur" : ""}">${innocent.toExponential(1)}</td>
    </tr>`;
  }).join("");
}

// ---- event log ----
const KIND_LABEL = {
  pause_on: ["暂停开始", "warn"], pause_off: ["暂停恢复", "ok"],
  watchdog_on: ["看门狗屏蔽", "bad"], watchdog_off: ["看门狗恢复", "ok"],
  isolate: ["死锁隔离", "bad"], drop: ["普通丢包", "warn"],
  lossless_drop: ["无损丢包!", "bad"], cycle: ["检测到环", "bad"],
};
function renderEvents() {
  const evs = state.events.slice(-80).reverse();
  $("events").innerHTML = evs.map((e) => {
    const [label, cls] = KIND_LABEL[e.kind] || [e.kind, ""];
    const dev = state.devices[e.dev];
    return `<div class="ev">
      <span class="tk">${e.tick}</span>
      <span class="${cls}" style="min-width:80px">${label}</span>
      <span>${dev ? dev.name : e.dev}/p${e.port} p${e.pri}</span>
      <span class="small">${e.detail || ""}${e.duration ? " 持续" + e.duration + "tick" : ""}</span>
    </div>`;
  }).join("");
}

// ---- profile comparison ----
async function compare() {
  const card = $("compareCard");
  card.style.display = "block";
  const rows = await api("/api/compare?scenario=" + encodeURIComponent($("scenario").value));
  const head = ["配置", "吞吐(Gbps)", "接收字节", "普通丢包", "无损违规", "看门狗丢弃",
    "总暂停tick", "最长暂停", "无辜牵连", "看门狗/死锁检测", "隔离端口"];
  $("compareTable").querySelector("thead").innerHTML =
    "<tr>" + head.map((h) => `<th>${h}</th>`).join("") + "</tr>";
  $("compareTable").querySelector("tbody").innerHTML = rows.map((r) => `<tr>
    <td><b>${r.profile}</b></td>
    <td class="acc">${r.throughputGbps.toFixed(2)}</td>
    <td>${MB(r.rxBytes)}</td>
    <td class="${r.lossyDrops ? "warn" : ""}">${KB(r.lossyDrops)}</td>
    <td class="${r.losslessDrops ? "bad" : "good"}">${r.losslessDrops}</td>
    <td>${KB(r.watchdogDrops)}</td>
    <td>${r.totalPauseTicks}</td>
    <td>${r.maxPauseHold}</td>
    <td class="pur">${r.innocentByteTicks.toExponential(1)}</td>
    <td>${r.watchdogDetections} / ${r.deadlockDetections}</td>
    <td class="${r.isolatedPorts ? "bad" : ""}">${r.isolatedPorts}</td>
  </tr>`).join("");
  card.scrollIntoView({ behavior: "smooth" });
}

init().catch((e) => {
  const t = $("toast");
  t.textContent = "初始化失败: " + e.message;
  t.style.display = "block";
});
