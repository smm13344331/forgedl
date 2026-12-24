// The settings page: the switch for the browser's own downloads and its size and
// types, where files are saved, and whether sites' logins go with a hand-over.
// Each change is saved at once.

import { TYPE_GROUPS, askHelper, el, getSettings, setSettings, showFolder } from "./common.js";

const $ = (id) => document.getElementById(id);

async function load() {
  const settings = await getSettings();

  $("take-over").checked = settings.takeOver;
  $("take-over").addEventListener("change", (e) => setSettings({ takeOver: e.target.checked }));

  $("size").value = settings.minSizeMb;
  $("size").addEventListener("change", (e) => {
    const value = Number(e.target.value);
    if (Number.isFinite(value) && value >= 0) setSettings({ minSizeMb: value });
  });

  const types = new Set(settings.types);
  for (const [key, group] of Object.entries(TYPE_GROUPS)) {
    const box = el("input", { type: "checkbox", value: key, checked: types.has(key) });
    box.addEventListener("change", async () => {
      const now = new Set((await getSettings()).types);
      if (box.checked) now.add(key);
      else now.delete(key);
      await setSettings({ types: [...now] });
    });
    $("types").append(el("label", {}, box, ` ${group.label}`));
  }

  $("other").value = settings.otherTypes;
  $("other").addEventListener("change", (e) => setSettings({ otherTypes: e.target.value }));

  $(settings.folderMode === "ask" ? "folder-ask" : "folder-forgedl").checked = true;
  for (const radio of document.querySelectorAll("input[name=folder]")) {
    radio.addEventListener("change", (e) => setSettings({ folderMode: e.target.value }));
  }

  $("cookies").checked = settings.cookieConsent === "yes";
  if (settings.cookieConsent === null) {
    $("cookies-hint").textContent += " You are asked before the first download that would pass one.";
  }
  $("cookies").addEventListener("change", (e) =>
    setSettings({ cookieConsent: e.target.checked ? "yes" : "no" }));
  // Every control shows its setting and saves a change from here on.
  document.documentElement.dataset.ready = "1";

  try {
    const hello = await askHelper("hello");
    $("forgedl-folder").textContent = showFolder(hello.output_dir, hello.home);
  } catch (problem) {
    $("problem").textContent = problem.message;
    $("problem").hidden = false;
  }
}

load();
