// Runs the panels in assets/app.js as shipped: their functions, read out of the
// asset by name, and a minimal DOM to run them against.

import assert from "node:assert/strict";
import { readFileSync } from "node:fs";

export const source = readFileSync(
  new URL("../../crates/mobile-chat-extension/assets/app.js", import.meta.url),
  "utf8",
);

export function extract(name) {
  const start = source.indexOf(`function ${name}(`);
  assert.ok(start >= 0, `${name} is in app.js`);
  let depth = 0;
  let quote = null;
  for (let i = source.indexOf("{", source.indexOf(")", start)); ; i++) {
    const c = source[i];
    if (quote) {
      if (c === "\\") i++;
      else if (c === quote) quote = null;
    } else if (c === "/" && source[i + 1] === "/") {
      i = source.indexOf("\n", i);
    } else if (c === '"' || c === "'" || c === "`") {
      quote = c;
    } else if (c === "{") {
      depth++;
    } else if (c === "}" && --depth === 0) {
      const prefix = source.slice(start - 6, start) === "async " ? "async " : "";
      return prefix + source.slice(start, i + 1);
    }
  }
}

export class Node {
  children = [];
  attrs = {};
  dataset = {};
  style = {};
  textContent = "";
  className = "";
  constructor(tagName) {
    this.tagName = tagName.toUpperCase();
  }
  append(...nodes) {
    this.children.push(...nodes);
  }
  replaceChildren() {
    this.children = [];
  }
  setAttribute(key, value) {
    this.attrs[key] = value;
  }
  listeners = {};
  addEventListener(type, listener) {
    this.listeners[type] = listener;
  }
  contains(node) {
    return node === this || this.children.some((c) => c.contains(node));
  }
  get text() {
    return [this.textContent, ...this.children.map((c) => c.text)].join(" ");
  }
  find(className) {
    return [
      ...(this.className === className ? [this] : []),
      ...this.children.flatMap((c) => c.find(className)),
    ];
  }
  findTag(tagName) {
    return [
      ...(this.tagName === tagName ? [this] : []),
      ...this.children.flatMap((c) => c.findTag(tagName)),
    ];
  }
}
