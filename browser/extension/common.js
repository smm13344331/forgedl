// What the background and the extension's pages share: the browser's API, the
// settings, the native messaging helper and the text the pages show.

// Firefox names the API `browser`, the Chrome family `chrome`; both return promises.
export const ext = globalThis.browser ?? globalThis.chrome;

// The native messaging helper's name (forgedl.browser.HOST_NAME).
export const HOST = "forgedl";

// The settings and what they are at install.
export const DEFAULTS = Object.freeze({
  // Send the browser's own downloads to ForgeDL (off at install).
  takeOver: false,
  // ... those larger than this many MB,
  minSizeMb: 5,
  // ... or, at any size, of these types (keys of TYPE_GROUPS),
  types: [],
  // ... or of these other suffixes (".pdf, .epub").
  otherTypes: "",
  // Where files are saved: "forgedl" (ForgeDL's own folder) or "ask".
  folderMode: "forgedl",
  // The folders picked last in the "ask" window, newest first.
  recentFolders: [],
  // Whether a site's login (its cookies) may go with a hand-over: "yes", "no",
  // or null while the user has not been asked.
  cookieConsent: null,
});

// The types the settings offer, as the settings page names them.
export const TYPE_GROUPS = Object.freeze({
  disk: { label: "Disk images (.iso, .img)", suffixes: [".iso", ".img"],
    mimes: ["application/x-iso9660-image", "application/x-cd-image"] },
  archive: { label: "Archives (.zip, .tar.gz, .tar.xz, .7z)",
    suffixes: [".zip", ".tar.gz", ".tgz", ".tar.xz", ".txz", ".7z"],
    mimes: ["application/zip", "application/x-7z-compressed", "application/gzip",
      "application/x-gzip", "application/x-xz", "application/x-tar"] },
  video: { label: "Videos (.mp4, .mkv, .webm)", suffixes: [".mp4", ".mkv", ".webm"],
    mimes: ["video/mp4", "video/x-matroska", "video/webm"] },
  package: { label: "Linux packages (.deb, .rpm, .AppImage)",
    suffixes: [".deb", ".rpm", ".appimage"],
    mimes: ["application/vnd.debian.binary-package", "application/x-debian-package",
      "application/x-rpm", "application/x-redhat-package-manager",
      "application/vnd.appimage"] },
});

// How many hand-over results the popup keeps.
export const HANDOVERS_KEPT = 5;

export async function getSettings() {
  const stored = await ext.storage.local.get(Object.keys(DEFAULTS));
  return { ...DEFAULTS, ...stored };
}

export async function setSettings(changes) {
  await ext.storage.local.set(changes);
}

// One request to the helper: it starts for this request and ends after it.
// Resolves to the reply; rejects with the helper's error, or with what keeps
// the browser from starting it.
export async function askHelper(cmd, params = {}) {
  let reply;
  try {
    reply = await ext.runtime.sendNativeMessage(HOST, { id: 1, cmd, ...params });
  } catch (error) {
    throw new Error(helperProblem(error));
  }
  if (!reply || !reply.ok) {
    throw new Error(reply?.error ?? "ForgeDL's helper sent no answer");
  }
  return reply;
}

// The browser's error when it cannot start the helper, in words for the user.
export function helperProblem(error) {
  const text = String(error?.message ?? error ?? "");
  if (/not found|no such native application|not registered|access to the specified native messaging host is forbidden/i.test(text)) {
    return "ForgeDL's helper is not installed: run forgedl browser install";
  }
  return text || "ForgeDL's helper did not answer";
}

// The last part of a path or an address.
export function baseName(text) {
  if (!text) return "";
  const path = String(text).split(/[?#]/)[0];
  return decodeURIComponent(path.replace(/\\/g, "/").split("/").pop() || "");
}

// A size, as ForgeDL's dashboard writes it: 1024-based, one decimal.
export function formatBytes(bytes) {
  let size = Number(bytes) || 0;
  if (size < 1024) return `${Math.round(size)} B`;
  for (const unit of ["KB", "MB", "GB", "TB"]) {
    size /= 1024;
    if (size < 1024 || unit === "TB") return `${size.toFixed(1)} ${unit}`;
  }
  return `${size.toFixed(1)} TB`;
}

// The time left, as "5m 47s", "1h 3m" or "12s".
export function formatEta(seconds) {
  const s = Math.max(0, Math.round(seconds));
  if (s >= 3600) return `${Math.floor(s / 3600)}h ${Math.floor((s % 3600) / 60)}m`;
  if (s >= 60) return `${Math.floor(s / 60)}m ${s % 60}s`;
  return `${s}s`;
}

// A folder as the user reads it: "~/Downloads" for one under the home folder.
export function showFolder(folder, home) {
  if (home && (folder === home || folder.startsWith(`${home}/`))) {
    return `~${folder.slice(home.length)}`;
  }
  return folder;
}

// Make an element: el("li", {class: "row"}, child, "text").
export function el(tag, attrs = {}, ...kids) {
  const node = document.createElement(tag);
  for (const [key, value] of Object.entries(attrs)) {
    if (value === undefined || value === null || value === false) continue;
    if (key === "style") node.style.cssText = value;
    else node.setAttribute(key, value === true ? "" : value);
  }
  for (const kid of kids) {
    if (kid !== undefined && kid !== null && kid !== false) node.append(kid);
  }
  return node;
}
