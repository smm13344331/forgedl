// The one-time question before the first hand-over that would pass a site's
// login: no cookie goes to ForgeDL without a yes. Closing the window answers
// nothing: that hand-over goes without cookies, and the question comes again.

import { ext } from "./common.js";

async function answer(value) {
  await ext.runtime.sendMessage({ type: "consent", answer: value });
  window.close();
}

document.getElementById("yes").addEventListener("click", () => answer("yes"));
document.getElementById("no").addEventListener("click", () => answer("no"));
document.documentElement.dataset.ready = "1";
