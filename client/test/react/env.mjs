// A DOM for React in Node, and a way to mount components. The sync client keeps
// Node's WebSocket. act() is not used: React schedules as it does in a browser.
import { JSDOM } from "jsdom";

const { window } = new JSDOM("<!doctype html><body></body>", { url: "http://app.test/" });
globalThis.window = window;
globalThis.document = window.document;

const { createElement, StrictMode, version } = await import("react");
const { createRoot } = await import("react-dom/client");

export { version, window };
export const h = createElement;

// Errors React reports instead of throwing, e.g. from a component without an error boundary.
export const problems = [];
const report = console.error;
console.error = (...a) => {
  problems.push(a.map(String).join(" "));
  report(...a);
};

export function mount(element, { strict = false } = {}) {
  const box = document.body.appendChild(document.createElement("div"));
  const root = createRoot(box);
  const render = (e) => root.render(strict ? h(StrictMode, null, e) : e);
  render(element);
  return {
    box,
    render,
    text: () => box.textContent,
    unmount() {
      root.unmount();
      box.remove();
    },
  };
}
