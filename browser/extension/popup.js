// The toolbar popup: ForgeDL's downloads, read live through the helper, with
// Pause and Resume, and the last hand-overs' results.
//
// Each row is three lines on one left edge: the name with its one button, a thin
// bar the row's full width, one grey details line. The bar's filled part is
// ForgeDL's green while downloading or completed, its red when failed, and the
// browser's grey otherwise (paused, queued, cancelled).

import { HOST, el, ext, formatBytes, formatEta, helperProblem } from "./common.js";

const FILL = { downloading: "success", completed: "success", verified: "success", failed: "error" };
// The words the popup gives ForgeDL's statuses; "pending" waits for a free slot.
const WORD = { pending: "queued" };
const NOTE = { pending: "waits for a free slot" };
const BUTTON = { pending: "Pause", downloading: "Pause", paused: "Resume", failed: "Resume", cancelled: "Resume" };

const list = document.getElementById("list");
const service = document.getElementById("service");
const notice = document.getElementById("notice");
const summary = document.getElementById("summary");

let port;
let nextId = 1;
let downloads = [];
// How many downloads ForgeDL holds: more than the rows when the oldest did not
// fit in the helper's message.
let total = 0;
// How many are being fetched, and their bytes a second added up, counted by the
// helper over every download, not only the rows that fit; null from a helper
// that does not count them, and the rows are counted instead.
let active = null;
let speed = null;
// The downloads whose Pause or Resume waits for its answer, and those requests.
const waiting = new Set();
const inflight = new Map();

function say(text) {
  notice.textContent = text || "";
  notice.hidden = !text;
}

function connect() {
  try {
    port = ext.runtime.connectNative(HOST);
  } catch (error) {
    stopped(helperProblem(error));
    return;
  }
  port.onMessage.addListener(received);
  port.onDisconnect.addListener((p) => {
    const error = p?.error ?? ext.runtime.lastError;
    stopped(error ? helperProblem(error) : "ForgeDL's helper stopped");
  });
  send("hello");
  send("watch");
}

function stopped(text) {
  service.textContent = "Not connected";
  say(text);
  port = undefined;
}

function send(cmd, params = {}) {
  const id = nextId++;
  port?.postMessage({ id, cmd, ...params });
  return id;
}

function received(message) {
  if (message.event === "downloads") {
    service.textContent = "Service running";
    downloads = message.downloads;
    total = message.total ?? downloads.length;
    active = message.active ?? null;
    speed = message.speed ?? null;
    draw();
  } else if (message.event === "service") {
    service.textContent = "Service stopped";
    if (message.error) say(message.error);
  } else if (message.version) {
    const mine = ext.runtime.getManifest().version;
    if (message.version !== mine && message.version !== "unknown") {
      say(`ForgeDL is ${message.version} and this extension ${mine}: run forgedl browser install to update it.`);
    }
  } else if (message.ok === false) {
    say(message.error);
  }
  if (inflight.has(message.id)) {
    waiting.delete(inflight.get(message.id));
    inflight.delete(message.id);
    draw();
  }
}

function details(d) {
  const facts = [WORD[d.status] ?? d.status, `${Math.floor(d.progress)}%`];
  if (d.total_bytes) {
    const done = ["completed", "verified"].includes(d.status);
    facts.push(done ? formatBytes(d.total_bytes) : `${formatBytes(d.downloaded_bytes)}/${formatBytes(d.total_bytes)}`);
  } else if (d.downloaded_bytes) {
    facts.push(formatBytes(d.downloaded_bytes));
  }
  if (d.status === "downloading" && d.speed > 0) {
    facts.push(`${formatBytes(d.speed)}/s`);
    if (d.total_bytes) facts.push(`${formatEta((d.total_bytes - d.downloaded_bytes) / d.speed)} left`);
  }
  if (NOTE[d.status]) facts.push(NOTE[d.status]);
  if (d.status === "failed" && d.error) facts.push(d.error);
  return facts.join(" · ");
}

function row(d) {
  const top = el("div", { class: "top" }, el("span", { class: "name", title: d.name }, d.name));
  const label = BUTTON[d.status];
  if (label) {
    const button = el("button", { type: "button", "data-id": d.id, disabled: waiting.has(d.id) }, label);
    button.addEventListener("click", () => {
      waiting.add(d.id);
      say("");
      inflight.set(send(label === "Pause" ? "pause" : "resume", { download_id: d.id }), d.id);
      draw();
    });
    top.append(button);
  }
  const fill = el("div", {
    class: `fill ${FILL[d.status] ?? ""}`.trim(),
    style: `width: ${Math.max(0, Math.min(100, d.progress))}%`,
  });
  return el("li", { "data-id": d.id, "data-status": d.status },
    top, el("div", { class: "track" }, fill), el("div", { class: "details" }, details(d)));
}

function draw() {
  // The newest first, as the browser's own downloads list.
  const rows = [...downloads].sort((a, b) => b.id - a.id).map(row);
  const left = total - downloads.length;
  if (left > 0) {
    rows.push(el("li", { class: "more" },
      `${left} older download${left === 1 ? " is" : "s are"} not shown: forgedl list shows them all.`));
  }
  list.replaceChildren(...rows);
  const fetching = downloads.filter((d) => d.status === "downloading");
  const count = active ?? fetching.length;
  const rate = speed ?? fetching.reduce((sum, d) => sum + (d.speed || 0), 0);
  const parts = [`${total} download${total === 1 ? "" : "s"}`, `${count} active`];
  if (rate > 0) parts.push(`${formatBytes(rate)}/s`);
  summary.textContent = parts.join(" · ");
}

// The last hand-overs: added, or the error.
function drawHandovers(handovers = []) {
  const section = document.getElementById("handovers");
  const lines = handovers.slice(0, 3).map((h) => {
    let text;
    if (h.error) {
      text = `${h.name}: not handed over: ${h.error}`;
      if (h.browserKeeps) text += ". The browser downloads it.";
    } else {
      text = `${h.name}: ${h.result === "active" ? "already in ForgeDL" : h.result}`;
    }
    return el("p", { class: h.error ? "failed" : "added" }, text);
  });
  section.replaceChildren(...lines);
  section.hidden = lines.length === 0;
}

document.getElementById("settings").addEventListener("click", (event) => {
  event.preventDefault();
  ext.runtime.openOptionsPage();
  window.close();
});

ext.storage.local.get("handovers").then(({ handovers }) => drawHandovers(handovers));
ext.storage.onChanged.addListener((changes, area) => {
  if (area === "local" && changes.handovers) drawHandovers(changes.handovers.newValue);
});

connect();
document.documentElement.dataset.ready = "1";
