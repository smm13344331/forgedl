// The background: hands downloads over to ForgeDL through its native messaging
// helper. A right-click "Download with ForgeDL" on a link always does; with the
// settings' switch on, so do the browser's own downloads over the set size or
// of the set types, and when ForgeDL cannot take or fetch one, the browser
// downloads it as before.
//
// A hand-over that waits for the user (the one-time question about sites'
// logins, or the "ask each time" folder window) is kept in storage.session,
// which the browser holds in memory only, so it goes on when the background
// was stopped meanwhile.

import { HANDOVERS_KEPT, TYPE_GROUPS, askHelper, baseName, ext, getSettings, setSettings } from "./common.js";

const MENU_ID = "forgedl-download";
const RECENT_FOLDERS_KEPT = 5;
// How long to wait for the browser to name a download it just started, and to
// learn its size.
const DETAILS_WAIT_MS = 1500;

// -- the right-click entry -----------------------------------------------------------
async function createMenu() {
  await ext.contextMenus.removeAll();
  ext.contextMenus.create({ id: MENU_ID, title: "Download with ForgeDL", contexts: ["link"] });
}

ext.runtime.onInstalled.addListener(createMenu);
ext.runtime.onStartup.addListener(createMenu);

ext.contextMenus.onClicked.addListener((info, tab) => {
  if (info.menuItemId !== MENU_ID || !info.linkUrl) return;
  handOver({
    url: info.linkUrl,
    referer: info.frameUrl || info.pageUrl || tab?.url,
    tabId: tab?.id,
    cookieStoreId: tab?.cookieStoreId,
    source: "menu",
  });
});

// -- the browser's own downloads -----------------------------------------------------
ext.downloads.onCreated.addListener(async (item) => {
  const settings = await getSettings();
  // A private window's downloads stay out of ForgeDL's history.
  if (!settings.takeOver || item.incognito) return;
  const url = item.finalUrl || item.url;
  if (!/^https?:\/\//i.test(url) || (item.state && item.state !== "in_progress")) return;
  const named = await withDetails(item);
  if (!wanted(named, settings)) return;
  const size = sizeOf(named);
  handOver({
    url,
    referer: named.referrer,
    filename: baseName(named.filename) || undefined,
    // In the browser's folder ForgeDL saves at this very path, the browser's
    // name, and never removes a file there.
    browserPath: named.filename || undefined,
    browserDownload: named.id,
    expectSize: size > 0 ? size : undefined,
    cookieStoreId: named.cookieStoreId,
    source: "browser",
  });
});

function sizeOf(item) {
  if (item.totalBytes > 0) return item.totalBytes;
  if (item.fileSize > 0) return item.fileSize;
  return -1;
}

// The browser may name a download, and learn its size, a moment after it starts.
// A server that sends no size leaves it unknown: then only the types decide.
async function withDetails(item) {
  const until = Date.now() + DETAILS_WAIT_MS;
  while ((!item.filename || sizeOf(item) < 0) && item.state === "in_progress" && Date.now() < until) {
    await new Promise((resolve) => setTimeout(resolve, 150));
    const [found] = await ext.downloads.search({ id: item.id });
    if (!found) break;
    item = found;
  }
  return item;
}

// Whether the switch takes this download: over the size, or of a type picked.
export function wanted(item, settings) {
  const size = sizeOf(item);
  if (size >= 0 && size > Number(settings.minSizeMb) * 1024 * 1024) return true;
  const name = (baseName(item.filename) || baseName(item.finalUrl || item.url)).toLowerCase();
  const groups = settings.types.map((key) => TYPE_GROUPS[key]).filter(Boolean);
  const suffixes = [...groups.flatMap((g) => g.suffixes), ...otherSuffixes(settings.otherTypes)];
  if (suffixes.some((suffix) => name.endsWith(suffix))) return true;
  const mime = (item.mime || "").toLowerCase();
  return Boolean(mime) && groups.some((g) => g.mimes.includes(mime));
}

function otherSuffixes(text) {
  return String(text || "")
    .split(/[\s,;]+/)
    .map((t) => t.trim().toLowerCase())
    .filter(Boolean)
    .map((t) => (t.startsWith(".") ? t : `.${t}`));
}

// -- a hand-over -----------------------------------------------------------------------
// request: url, referer, filename, tabId, cookieStoreId, source ("menu" or
// "browser"), browserDownload (the browser's download id), browserPath (its
// file's full path) and expectSize.
async function handOver(request) {
  request.id ??= crypto.randomUUID();
  const settings = await getSettings();
  if (request.cookies === undefined) request.cookies = await siteCookies(request);

  if (request.cookies.length && settings.cookieConsent === null && !request.consentAsked) {
    await keep({ ...request, waitsFor: "consent" });
    await openConsentWindow();
    return { ok: true, waiting: "consent", request: request.id };
  }
  if (settings.folderMode === "ask" && request.folder === undefined) {
    await keep({ ...request, waitsFor: "folder" });
    const win = await ext.windows.create({
      url: ext.runtime.getURL(`ask.html?request=${encodeURIComponent(request.id)}`),
      type: "popup",
      width: 480,
      height: 300,
    });
    const waiting = await pending(request.id);
    if (waiting) await keep({ ...waiting, window: win.id });
    return { ok: true, waiting: "folder", request: request.id };
  }
  return send(request, settings);
}

async function send(request, settings) {
  const takenOver = request.browserDownload !== undefined;
  const site = {
    cookies: settings.cookieConsent === "yes" ? request.cookies.map(siteCookie) : [],
    referer: /^https?:\/\//i.test(request.referer || "") ? request.referer : undefined,
    user_agent: navigator.userAgent,
  };
  let reply;
  let error;
  try {
    reply = await askHelper("add", {
      url: request.url,
      filename: request.filename,
      folder: request.folder || undefined,
      site,
      confirm: takenOver,
      expect_size: request.expectSize,
      browser_path: request.browserPath,
    });
  } catch (problem) {
    error = problem.message;
  }
  if (reply && takenOver) await settle(request.browserDownload, reply);
  await record({
    time: Date.now(),
    name: reply?.name || request.filename || baseName(request.url),
    result: reply ? reply.result : "error",
    error,
    // The browser goes on with its own download.
    browserKeeps: Boolean(error) && takenOver,
  });
  return reply ? { ok: true, ...reply } : { ok: false, error };
}

// ForgeDL took the browser's download: the browser's stops and leaves its list,
// unless it was done first, when ForgeDL's copy is taken back instead: one the
// hand-over added is cancelled, an older one it resumed is paused again, and
// one that was running already is left alone. The browser's file is named, so
// the helper never removes it: it removes only a file ForgeDL began at another
// path.
async function settle(downloadId, reply) {
  const [item] = await ext.downloads.search({ id: downloadId });
  if (item?.state === "complete") {
    if (reply.result === "active") return;
    try {
      await askHelper("withdraw", {
        download_id: reply.download_id,
        result: reply.result,
        remove_file: reply.result === "added",
        browser_path: item.filename,
      });
    } catch (problem) {
      console.warn("ForgeDL: could not take its copy back:", problem.message);
    }
    return;
  }
  try {
    await ext.downloads.cancel(downloadId);
  } catch (problem) {
    console.warn("ForgeDL: could not stop the browser's download:", problem.message);
  }
  try {
    await ext.downloads.erase({ id: downloadId });
  } catch (problem) {
    console.warn("ForgeDL: could not take it off the browser's list:", problem.message);
  }
}

// The popup shows the last few results: the file's name and what became of it.
async function record(result) {
  const { handovers = [] } = await ext.storage.local.get("handovers");
  await ext.storage.local.set({ handovers: [result, ...handovers].slice(0, HANDOVERS_KEPT) });
}

function siteCookie(cookie) {
  return {
    name: cookie.name,
    value: cookie.value,
    domain: cookie.domain,
    path: cookie.path,
    secure: cookie.secure,
    host_only: cookie.hostOnly,
  };
}

// The cookies the browser would send to the address, from the tab's own store.
async function siteCookies({ url, cookieStoreId, tabId }) {
  const query = { url };
  const storeId = cookieStoreId ?? (await storeOfTab(tabId));
  if (storeId) query.storeId = storeId;
  try {
    return await ext.cookies.getAll(query);
  } catch {
    // Firefox with first-party isolation wants firstPartyDomain named.
    try {
      return await ext.cookies.getAll({ ...query, firstPartyDomain: null });
    } catch (problem) {
      console.warn("ForgeDL: the site's cookies could not be read:", problem.message);
      return [];
    }
  }
}

async function storeOfTab(tabId) {
  if (tabId === undefined) return undefined;
  const stores = await ext.cookies.getAllCookieStores();
  return stores.find((store) => store.tabIds.includes(tabId))?.id;
}

// -- hand-overs that wait for the user ---------------------------------------------
const PENDING = "pending:";

async function keep(request) {
  await ext.storage.session.set({ [PENDING + request.id]: request });
}

async function pending(id) {
  const key = PENDING + id;
  return (await ext.storage.session.get(key))[key];
}

async function take(id) {
  const request = await pending(id);
  if (request) await ext.storage.session.remove(PENDING + id);
  return request;
}

async function allPending() {
  const all = await ext.storage.session.get(null);
  return Object.entries(all)
    .filter(([key]) => key.startsWith(PENDING))
    .map(([, request]) => request);
}

async function openConsentWindow() {
  const { consentWindow } = await ext.storage.session.get("consentWindow");
  if (consentWindow !== undefined) {
    try {
      await ext.windows.update(consentWindow, { focused: true });
      return;
    } catch {
      // It was closed.
    }
  }
  const win = await ext.windows.create({
    url: ext.runtime.getURL("consent.html"),
    type: "popup",
    width: 520,
    height: 320,
  });
  await ext.storage.session.set({ consentWindow: win.id });
}

// The user answered the question about sites' logins: yes, no, or (the window
// closed) not now, when this time's hand-overs go without cookies.
async function consentAnswered(answer) {
  if (answer === "yes" || answer === "no") await setSettings({ cookieConsent: answer });
  await ext.storage.session.remove("consentWindow");
  for (const request of await allPending()) {
    if (request.waitsFor !== "consent") continue;
    await take(request.id);
    const next = { ...request, consentAsked: true, waitsFor: undefined };
    if (answer !== "yes") next.cookies = [];
    handOver(next);
  }
  return { ok: true };
}

async function folderChosen(id, folder) {
  const request = await take(id);
  if (!request) return { ok: false, error: "This download was handed over already" };
  const settings = await getSettings();
  const recent = [folder, ...settings.recentFolders.filter((f) => f !== folder)];
  await setSettings({ recentFolders: recent.slice(0, RECENT_FOLDERS_KEPT) });
  // The window closes at once; the popup shows how the hand-over went.
  send({ ...request, folder }, settings);
  return { ok: true };
}

// Cancel in the "ask each time" window: nothing goes to ForgeDL. A browser
// download the switch took over stays the browser's, which goes on with it.
async function folderCancelled(id) {
  await take(id);
  return { ok: true };
}

ext.windows.onRemoved.addListener(async (windowId) => {
  const { consentWindow } = await ext.storage.session.get("consentWindow");
  if (consentWindow === windowId) {
    await consentAnswered(null);
    return;
  }
  for (const request of await allPending()) {
    if (request.waitsFor === "folder" && request.window === windowId) {
      await folderCancelled(request.id);
    }
  }
});

// -- messages from the extension's own pages ------------------------------------------
// The consent and folder windows answer here. A page of the extension (its
// end-to-end test uses one) hands a link over as the right-click entry does.
function route(message, sender) {
  if (sender.id !== ext.runtime.id || !message) return null;
  switch (message.type) {
    case "handover":
      return handOver({ url: message.url, referer: message.pageUrl, source: "menu" });
    case "consent":
      return consentAnswered(message.answer);
    case "folder":
      return folderChosen(message.request, message.folder);
    case "folder-cancelled":
      return folderCancelled(message.request);
    default:
      return null;
  }
}

ext.runtime.onMessage.addListener((message, sender, sendResponse) => {
  const work = route(message, sender);
  if (!work) return false;
  work.then(sendResponse, (problem) => sendResponse({ ok: false, error: String(problem?.message ?? problem) }));
  return true;
});
