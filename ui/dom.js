// Tiny DOM builder. Text always goes through textContent: tool output is hostile input.

// Event strings can reach class names, so only safe characters survive and one value stays one class.
export const classToken = (value) => String(value ?? "").replace(/[^a-z0-9_-]/gi, "-");

const MAX_PRESS_TRAVEL_PX = 5;
const pressHandlers = new WeakMap();

export function onPress(node, handler) {
  pressHandlers.set(node, handler);
  node.addEventListener("click", handler);
}

// These lists redraw while a run plays. If the row under a press is replaced before the release, the
// browser never fires a click, so the press is honoured here. A row that survives gets its normal
// click instead, which is why this only acts on one that has left the page.
export function installPressRescue(root = document) {
  let pressed = null;
  root.addEventListener("pointerdown", (event) => {
    let node = event.target;
    while (node && !pressHandlers.has(node)) node = node.parentElement;
    pressed = node ? { node, x: event.clientX, y: event.clientY } : null;
  }, true);
  root.addEventListener("pointerup", (event) => {
    const press = pressed;
    pressed = null;
    if (!press || press.node.isConnected) return;
    if (Math.hypot(event.clientX - press.x, event.clientY - press.y) > MAX_PRESS_TRAVEL_PX) return;
    pressHandlers.get(press.node)(event);
  }, true);
}

export function el(tag, opts = {}, children = []) {
  const node = document.createElement(tag);
  if (opts.class) node.className = opts.class;
  if (opts.text !== undefined) node.textContent = String(opts.text);
  for (const [k, v] of Object.entries(opts.attrs ?? {})) node.setAttribute(k, String(v));
  if (opts.onclick) onPress(node, opts.onclick);
  for (const child of children) node.append(child);
  return node;
}

export function clear(node) {
  node.replaceChildren();
  return node;
}
