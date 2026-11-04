import { test } from "node:test";
import assert from "node:assert/strict";

// A DOM stub recording each node's tag, textContent, and children, so a test can read the tree.
function node(tag) {
  return {
    tag,
    className: "",
    textContent: "",
    children: [],
    attrs: {},
    append(...c) { this.children.push(...c); },
    replaceChildren() { this.children = []; },
    setAttribute(k, v) { this.attrs[k] = v; },
    addEventListener() {},
  };
}
const body = node("div");
globalThis.document = {
  getElementById: (id) => (id === "transcript-body" ? body : node("div")),
  createElement: (tag) => node(tag),
};

const { renderTranscriptPanel } = await import("./views.js");

function reset() { body.replaceChildren(); }

test("empty entries show a hint, not a crash", () => {
  reset();
  renderTranscriptPanel([]);
  assert.equal(body.children.length, 1);
  assert.match(body.children[0].textContent, /No transcript/);
});

test("each step renders as a closed details with a plain-text pre of the reasoning", () => {
  reset();
  renderTranscriptPanel([{ role: "recon", script_key: "k", step: 0, text: "I swept the DMZ." }]);
  assert.equal(body.children.length, 1);
  const details = body.children[0];
  assert.equal(details.tag, "details"); // native collapsible: closed by default is opt-in
  const [summary, pre] = details.children;
  assert.equal(summary.tag, "summary");
  assert.match(summary.textContent, /recon/);
  assert.match(summary.textContent, /step 0/);
  assert.equal(pre.tag, "pre");
  assert.equal(pre.textContent, "I swept the DMZ."); // the reasoning is set as text, not HTML
});

test("reasoning that looks like markup stays text (no HTML parsing)", () => {
  reset();
  renderTranscriptPanel([{ role: "specialist", script_key: "", step: 1, text: "<img src=x> & <b>" }]);
  const pre = body.children[0].children[1];
  assert.equal(pre.textContent, "<img src=x> & <b>"); // verbatim, via textContent
});
