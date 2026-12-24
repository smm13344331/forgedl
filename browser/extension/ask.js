// The "ask each time" window: where one hand-over is saved. ForgeDL's folder is
// filled in, the recent folders are a click away, and Choose... opens the
// desktop's folder dialog through the helper. Download hands it to ForgeDL;
// Cancel sends nothing to ForgeDL (a browser download the switch took over
// stays the browser's, which goes on with it).

import { askHelper, baseName, el, ext, formatBytes, getSettings, showFolder } from "./common.js";

const $ = (id) => document.getElementById(id);
const requestId = new URLSearchParams(location.search).get("request");
let home = "";

function problem(text) {
  $("problem").textContent = text || "";
  $("problem").hidden = !text;
}

// "~/x" as the full folder the helper takes; the helper reads "~" too.
function fullFolder(text) {
  const folder = text.trim();
  if (home && (folder === "~" || folder.startsWith("~/"))) return home + folder.slice(1);
  return folder;
}

async function answer(message) {
  const reply = await ext.runtime.sendMessage({ ...message, request: requestId });
  if (reply && reply.ok === false) {
    problem(reply.error);
    return false;
  }
  window.close();
  return true;
}

async function load() {
  const key = `pending:${requestId}`;
  const request = (await ext.storage.session.get(key))[key];
  if (!request) {
    $("name").textContent = "This download was handed over already.";
    $("download").disabled = true;
    return;
  }
  $("name").textContent = request.filename || baseName(request.url) || request.url;
  const about = [];
  if (request.expectSize) about.push(formatBytes(request.expectSize));
  try {
    about.push(`from ${new URL(request.url).host}`);
  } catch {
    // Not an address to name a host of.
  }
  $("about").textContent = about.join(" · ");

  const settings = await getSettings();
  try {
    const hello = await askHelper("hello");
    home = hello.home || "";
    $("dir").value = showFolder(hello.output_dir, home);
  } catch (error) {
    problem(error.message);
  }

  const recent = settings.recentFolders.map((folder) => {
    const link = el("a", { href: "#" }, showFolder(folder, home));
    link.addEventListener("click", (event) => {
      event.preventDefault();
      $("dir").value = showFolder(folder, home);
    });
    return link;
  });
  if (recent.length) {
    $("recent").append("Recent: ");
    recent.forEach((link, i) => {
      if (i) $("recent").append(" · ");
      $("recent").append(link);
    });
    $("recent").hidden = false;
  }
}

$("choose").addEventListener("click", async () => {
  problem("");
  try {
    const reply = await askHelper("choose_folder", { start: fullFolder($("dir").value) });
    if (reply.folder) $("dir").value = showFolder(reply.folder, home);
  } catch (error) {
    problem(error.message);
  }
});

$("form").addEventListener("submit", async (event) => {
  event.preventDefault();
  const folder = fullFolder($("dir").value);
  if (!folder.startsWith("/")) {
    problem("Give the folder's full path, or choose one.");
    return;
  }
  $("download").disabled = true;
  if (!(await answer({ type: "folder", folder }))) $("download").disabled = false;
});

$("cancel").addEventListener("click", () => answer({ type: "folder-cancelled" }));

load().finally(() => {
  document.documentElement.dataset.ready = "1";
});
