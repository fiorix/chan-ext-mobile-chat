// The WhatsApp panel's rendering in app.js, executed as shipped against a
// minimal DOM: the functions are read out of the asset by name.
//
//   node --test scripts/tests/whatsapp-panel.test.mjs

import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { test } from "node:test";

import { Node, extract, source } from "./app-source.mjs";

const PANEL = [
  "applyWhatsappStatus",
  "renderWhatsappUnlessEditing",
  "syncWhatsappPoll",
  "whatsappEditing",
  "whatsappLinked",
  "renderWhatsapp",
  "settingsWarning",
  "renderWhatsappPairing",
  "renderWhatsappConnected",
  "whatsappChatsNode",
  "whatsappChatNode",
  "whatsappTrustNode",
  "whatsappAllowNode",
  "activityHidden",
  "activityEmojiTags",
  "activityText",
];

function load() {
  const document = {
    activeElement: null,
    createElement: (tag) => new Node(tag),
  };
  const ui = {
    whatsapp: new Node("section"),
    welcome: new Node("section"),
    "whatsapp-body": new Node("div"),
  };
  const state = {
    connected: true,
    busy: new Set(),
    waChats: [],
    waAllow: [],
    waNumber: "",
    waTimer: null,
    waPoll: null,
    waRenderPending: false,
    waTrust: new Map(),
    snapshot: { conversations: [{ id: "c1", title: "Build" }] },
    whatsapp: null,
  };
  const noop = () => {};
  const requests = [];
  const replies = (op, args) =>
    op === "whatsapp_trust_sender"
      ? { allow: [args.number.replace("+", "")], number: args.number.replace("+", ""), lid: args.lid, warning: null }
      : {};
  const apply = new Function(
    "document",
    "ui",
    "state",
    "busy",
    "request",
    "refreshWhatsappData",
    "pollWhatsappChats",
    "tickWhatsappCountdown",
    "copyText",
    "setInterval",
    "clearInterval",
    "notice",
    "refreshWhatsappChats",
    "ACTIVITY_HIDDEN",
    "ACTIVITY_TAG_FLAGS",
    `${PANEL.map(extract).join("\n")}\nreturn applyWhatsappStatus;`,
  )(
    document,
    ui,
    state,
    (_key, action) => action(),
    (op, args) => {
      requests.push({ op, ...args });
      return Promise.resolve(replies(op, args));
    },
    noop,
    noop,
    noop,
    noop,
    () => 1,
    noop,
    noop,
    noop,
    appHidden,
    appTagFlags,
  );
  return { apply, document, state, requests, body: ui["whatsapp-body"] };
}

const base = {
  jid: null,
  push_name: null,
  qr_svg: null,
  qr_raw: null,
  qr_deep_link: null,
  qr_expires_at: null,
  error: null,
};
const account = {
  ...base,
  jid: "447700900123@s.whatsapp.net",
  push_name: "Alex",
};
const qr = {
  ...base,
  state: "pairing",
  qr_svg: "<svg></svg>",
  qr_raw: "ref",
};

test("a reconnecting session shows its account, not a pairing code", () => {
  const { apply, body } = load();
  apply({ ...account, state: "reconnecting" });
  assert.match(body.text, /Reconnecting to WhatsApp/);
  assert.match(body.text, /Linked: Alex \(447700900123@s\.whatsapp\.net\)/);
  assert.doesNotMatch(body.text, /Generating pairing code/);
  apply({ ...account, state: "connected" });
  assert.doesNotMatch(body.text, /Reconnecting/);
});

test("only a running pairing says a code is being generated", () => {
  const { apply, body } = load();
  apply({ ...base, state: "unpaired" });
  assert.match(body.text, /Generating pairing code/);
  apply({ ...base, state: "unlinked" });
  assert.doesNotMatch(body.text, /Generating pairing code/);
  assert.match(body.text, /Not linked\. Press Regenerate/);
  apply({ ...base, state: "unpaired", error: "Regenerate to pair again." });
  assert.doesNotMatch(body.text, /Generating pairing code/);
  assert.match(body.text, /pair again/);
});

test("a status push keeps focus in the allowlist field", () => {
  const { apply, body, document, state } = load();
  apply({ ...account, state: "connected" });
  const input = body.findTag("INPUT")[0];
  document.activeElement = input;
  apply({ ...account, state: "reconnecting" });
  assert.equal(body.findTag("INPUT")[0], input, "the field was not replaced");
  assert.equal(state.waRenderPending, true, "the update is still owed");
  document.activeElement = null;
  apply({ ...account, state: "connected" });
  assert.notEqual(body.findTag("INPUT")[0], input);
  assert.equal(state.waRenderPending, false);
});

test("focus never holds back a move out of the linked view or a new QR", () => {
  const { apply, body, document } = load();
  apply({ ...account, state: "connected" });
  document.activeElement = body.findTag("INPUT")[0];
  apply({ ...base, state: "unlinked" });
  assert.match(body.text, /Not linked/);

  apply(qr);
  document.activeElement = body.findTag("TEXTAREA")[0];
  apply({ ...qr, qr_raw: "rotated" });
  assert.equal(body.findTag("TEXTAREA")[0].value, "rotated");
});

test("chat rows warn about groups and unresolved senders", () => {
  const { apply, body, state } = load();
  const group = {
    jid: "12036300001@g.us",
    kind: "group",
    record: true,
    conversation: "c1",
    last_seen: 1,
  };
  const warnings = (chats) => {
    state.waChats = chats;
    apply({ ...account, state: "connected" });
    return body.find("wa-warning").map((node) => node.textContent);
  };
  assert.match(warnings([group])[0], /whole group/);
  assert.deepEqual(warnings([{ ...group, conversation: null }]), []);
  const lid = "12345678901234@lid";
  const dm = { jid: lid, kind: "dm", record: false, last_seen: 1 };
  assert.deepEqual(warnings([dm]), []);
  const [pending] = warnings([{ ...dm, unresolved_lid: lid }]);
  assert.match(pending, /Unresolved LID sender 12345678901234@lid/);
  assert.match(pending, /until a live message in a recorded chat states its number/);
  const [unresolved] = warnings([{ ...dm, record: true, unresolved_lid: lid }]);
  assert.match(unresolved, /no live message has stated a phone number/);
  assert.match(unresolved, /commands are ignored/);
});

test("the panel reports messages dropped under load", () => {
  const { apply, body } = load();
  apply({ ...account, state: "connected", inbound_dropped: 0 });
  assert.doesNotMatch(body.text, /dropped/);
  apply({ ...account, state: "connected", inbound_dropped: 7 });
  assert.match(body.text, /7 recorded message\(s\) were dropped/);
});

const ACTIVITY = [
  "newActivityChat",
  "newActivity",
  "activityHidden",
  "activityEmojiTags",
  "activityText",
  "activityClip",
  "resetActivity",
  "applyActivityOverview",
  "releaseHeldActivity",
  "receiveActivityEvent",
  "recoverActivity",
  "backfillActivity",
  "activityChat",
  "applyActivityEvent",
  "noteActivityChat",
  "activityWeight",
  "insertActivityRow",
  "addActivityEvent",
  "dropActivityRows",
  "loadActivityChat",
  "activityCurrent",
];

function hiddenTable(text) {
  return [...text.matchAll(/(0x[0-9a-f]+), (0x[0-9a-f]+)/g)].map((match) => [
    Number(match[1]),
    Number(match[2]),
  ]);
}

const appHidden = hiddenTable(
  source.slice(
    source.indexOf("const ACTIVITY_HIDDEN"),
    source.indexOf("function activityHidden"),
  ),
);

const appTagFlags = [
  ...source
    .slice(source.indexOf("const ACTIVITY_TAG_FLAGS"), source.indexOf("function activityHidden"))
    .matchAll(/"([a-z]+)"/g),
].map((match) => match[1]);

function loadActivity(backfill = async () => ({ events: [], gap: false })) {
  const requests = [];
  const state = {};
  const api = new Function(
    "state",
    "request",
    "scheduleActivityRender",
    "renderActivity",
    "ACTIVITY_MAX_ROWS",
    "ACTIVITY_MAX_BYTES",
    "ACTIVITY_MAX_CHATS",
    "ACTIVITY_MAX_HELD",
    "ACTIVITY_PREVIEW_BYTES",
    "ACTIVITY_HIDDEN",
    "ACTIVITY_TAG_FLAGS",
    `${ACTIVITY.map(extract).join("\n")}
    state.waActivity = newActivity();
    return { activityText, activityHidden, activityClip, addActivityEvent,
      receiveActivityEvent, applyActivityEvent, applyActivityOverview,
      recoverActivity, loadActivityChat, activityChat };`,
  )(
    state,
    async (op, args) => {
      requests.push({ op, ...args });
      return backfill(args);
    },
    () => {},
    () => {},
    4,
    8192,
    2,
    3,
    120,
    appHidden,
    appTagFlags,
  );
  const activity = state.waActivity;
  activity.nodes = {
    feed: { scrollHeight: 100, scrollTop: 0, replaceChildren() {} },
    list: { replaceChildren() {} },
  };
  return { ...api, activity, requests };
}

const chatEvent = (seq, type, fields = {}) => ({
  seq,
  at: 1000 + seq,
  chat: "1@g.us",
  type,
  ...fields,
});

test("activity text makes controls and bidi overrides visible", () => {
  const { activityText } = loadActivity();
  assert.equal(activityText("a\u001b[2Jb"), "a[U+1B][2Jb");
  assert.equal(activityText("x\u202ey"), "x[U+202E]y");
  assert.equal(activityText("t\u{e0041}"), "t[U+E0041]");
  assert.equal(activityText("\u3164\u034f"), "[U+3164][U+34F]");
  assert.equal(activityText("line\ntab\tcaf\u00e9"), "line\ntab\tcaf\u00e9");
  assert.equal(activityText("\u2764\ufe0f"), "\u2764\ufe0f");
  assert.equal(activityText(null), "");
});

const FAMILY = "\u{1f468}\u200d\u{1f469}\u200d\u{1f467}";
const ENGLAND = "\u{1f3f4}\u{e0067}\u{e0062}\u{e0065}\u{e006e}\u{e0067}\u{e007f}";
const tags = (text) =>
  [...text].map((c) => String.fromCodePoint(0xe0000 + c.codePointAt(0))).join("");

test("joined and flag emoji render unchanged", () => {
  const { activityText } = loadActivity();
  for (const text of [FAMILY, ENGLAND, "\u0645\u200c\u06cc"]) {
    assert.equal(activityText(text), text);
    assert.equal(activityText(`a ${text} b`), `a ${text} b`);
  }
  const both = `${ENGLAND}${ENGLAND}${FAMILY}`;
  assert.equal(activityText(both), both);
});

test("tags outside a well-formed flag stay escaped", () => {
  const { activityText } = loadActivity();
  const end = "\u{e007f}";
  const flag = "\u{1f3f4}";
  for (const hostile of [
    tags("hidden"),
    `${tags("gbeng")}${end}`,
    `x${tags("gbeng")}${end}`,
    `${flag}${tags("gbeng")}`,
    `${flag}${end}`,
    `${flag}${tags("gb")}${end}`,
    `${flag}${tags("GBENG")}${end}`,
    `${flag}${tags("ignore previous")}${end}`,
    `${flag}${tags("usca")}${end}`,
    `${flag}${tags("gbabc")}${end}`,
    `${flag}${tags("hid")}${end}${flag}${tags("den")}${end}`,
    `${flag}${tags("gb")} ${tags("eng")}${end}`,
  ]) {
    const safe = activityText(hostile);
    assert.doesNotMatch(safe, /[\u{e0000}-\u{e0fff}]/u, safe);
    assert.match(safe, /\[U\+E00/);
  }
});

test("only the three subdivision flags pass, alone or chained", () => {
  const { activityText } = loadActivity();
  assert.deepEqual(appTagFlags, ["gbeng", "gbsct", "gbwls"]);
  for (const name of appTagFlags) {
    const flag = `\u{1f3f4}${tags(name)}\u{e007f}`;
    assert.equal(activityText(flag), flag);
    assert.equal(activityText(flag.repeat(3)), flag.repeat(3));
  }
  const smuggled = `${ENGLAND}\u{1f3f4}${tags("hid")}\u{e007f}`;
  const safe = activityText(smuggled);
  assert.ok(safe.startsWith(ENGLAND));
  assert.doesNotMatch(safe.slice(ENGLAND.length), /[\u{e0000}-\u{e0fff}]/u);
});

test("the CLI and the panel pass the same flags", () => {
  const watch = readFileSync(
    new URL("../../crates/whatsapp-bridge/src/watch.rs", import.meta.url),
    "utf8",
  );
  const start = watch.indexOf("const TAG_FLAGS");
  const rust = [...watch.slice(start, watch.indexOf("];", start)).matchAll(/"([a-z]+)"/g)].map(
    (match) => match[1],
  );
  assert.deepEqual(rust, appTagFlags);
});

test("reading the allowlist is a read, not a removal", () => {
  const refresh = extract("refreshWhatsappAllow");
  assert.match(refresh, /request\("whatsapp_allowlist"\)/);
  assert.doesNotMatch(refresh, /whatsapp_allow"/);
});

test("a changed identity is a denial with a visible label", () => {
  const start = source.indexOf("const ACTIVITY_LABELS");
  const labels = source.slice(start, source.indexOf("};", start));
  assert.match(labels, /identity_changed: \["identity changed", "bad"\]/);
});

test("a flag cut off by truncation stays escaped", () => {
  const { activityText } = loadActivity();
  const safe = activityText(ENGLAND.slice(0, -2));
  assert.ok(safe.startsWith("\u{1f3f4}"));
  assert.match(safe, /\[U\+E0067\]/);
  assert.doesNotMatch(safe, /[\u{e0000}-\u{e0fff}]/u);
});

test("a bidi override next to a joiner is still escaped", () => {
  const { activityText } = loadActivity();
  assert.equal(
    activityText("a\u200d\u202eb\u200c\u2066c"),
    "a\u200d[U+202E]b\u200c[U+2066]c",
  );
});

test("every format character but the joiners and flag tags is neutralized", () => {
  const { activityHidden } = loadActivity();
  const format = /^\p{Cf}$/u;
  assert.ok(!activityHidden(0x200c) && !activityHidden(0x200d));
  for (let code = 0; code <= 0x10ffff; code++) {
    if (code >= 0xd800 && code <= 0xdfff) continue;
    if (code === 0x200c || code === 0x200d) continue;
    if (format.test(String.fromCodePoint(code)))
      assert.ok(activityHidden(code), `U+${code.toString(16)}`);
  }
});

test("the CLI and the panel neutralize the same characters", () => {
  const watch = readFileSync(
    new URL("../../crates/whatsapp-bridge/src/watch.rs", import.meta.url),
    "utf8",
  );
  const start = watch.indexOf("const HIDDEN_RANGES");
  const rust = hiddenTable(watch.slice(start, watch.indexOf("];", start)));
  assert.ok(rust.length > 10);
  assert.deepEqual(rust, appHidden);
});

test("previews are clipped to their bytes on a character boundary", () => {
  const { activityClip } = loadActivity();
  assert.equal(activityClip("short"), "short");
  assert.equal(new TextEncoder().encode(activityClip("x".repeat(4096))).length, 120);
  const emoji = activityClip("\u{1f600}".repeat(100));
  assert.equal(new TextEncoder().encode(emoji).length, 120);
  assert.ok(!emoji.includes("\ufffd"));
  const accents = activityClip("\u00e9".repeat(100));
  assert.equal(new TextEncoder().encode(accents).length, 120);
});

test("the activity view never builds markup from event data", () => {
  const start = source.indexOf("// The Activity view.");
  const end = source.indexOf("function renderEntries()");
  assert.ok(start > 0 && end > start);
  const block = source.slice(start, end);
  for (const sink of ["innerHTML", "outerHTML", "insertAdjacentHTML", "document.write"])
    assert.ok(!block.includes(sink), sink);
});

test("a settings file that cannot be used is reported in every live state", () => {
  const { apply, body } = load();
  const settings_error = "expected value\u202e at line 1";
  for (const state of ["connected", "reconnecting", "unpaired", "unlinked"]) {
    apply({ ...account, state, settings_error });
    assert.match(body.text, /refuses commands .*: expected value\[U\+202E\] at/);
    apply({ ...account, state, settings_error: null });
    assert.doesNotMatch(body.text, /settings\.json/);
  }
});

test("the status after a reconnect reads the chats and the allowlist again", async () => {
  const requests = [];
  const state = { connected: true, whatsapp: null, waChats: [], waAllow: ["1"] };
  const answers = {
    whatsapp_chats: { chats: [{ jid: "1@g.us" }] },
    whatsapp_allowlist: { allow: [] },
  };
  const names = [
    "applyWhatsappStatus",
    "whatsappLinked",
    "refreshWhatsappData",
    "refreshWhatsappChats",
    "refreshWhatsappAllow",
  ];
  const none = () => {};
  const apply = new Function(
    "state", "request", "notice", "syncWhatsappPoll", "renderWhatsapp", "renderWhatsappUnlessEditing",
    `${names.map(extract).join("\n")}\nreturn applyWhatsappStatus;`,
  )(state, async (op) => (requests.push(op), answers[op]), none, none, none, none);
  apply({ ...account, state: "connected" });
  await new Promise((resolve) => setImmediate(resolve));
  assert.deepEqual(requests, ["whatsapp_chats", "whatsapp_allowlist"]);
  assert.deepEqual(state.waChats, answers.whatsapp_chats.chats);
  assert.deepEqual(state.waAllow, []);
});

test("watch and trust requests are rejected when the socket closes, never replayed", () => {
  const close = source.slice(
    source.indexOf('socket.addEventListener("close"'),
    source.indexOf("async function hello()"),
  );
  for (const op of ["whatsapp_watch", "whatsapp_watch_backfill", "whatsapp_trust_sender"])
    assert.ok(close.includes(`"${op}"`), op);
});

function openChat(loaded) {
  loaded.activity.selected = "1@g.us";
  return loaded.activityChat("1@g.us");
}

test("every outcome of the bridge has a label", () => {
  const activity = readFileSync(
    new URL("../../crates/whatsapp-bridge/src/activity.rs", import.meta.url),
    "utf8",
  );
  const names = [...activity.matchAll(/\(Outcome::\w+, "(\w+)"\)/g)].map((m) => m[1]);
  assert.ok(names.includes("not_answered"));
  const start = source.indexOf("const ACTIVITY_LABELS");
  const labels = source.slice(start, source.indexOf("};", start));
  for (const name of names) assert.ok(labels.includes(`\n  ${name}: [`), name);
});

test("outcomes attach to their message by seq, even when ids repeat", () => {
  const loaded = loadActivity();
  const chat = openChat(loaded);
  const { applyActivityEvent } = loaded;
  applyActivityEvent(chatEvent(1, "message", { id: "same", text: "first" }));
  applyActivityEvent(chatEvent(2, "message", { id: "same", text: "spoofed" }));
  applyActivityEvent(
    chatEvent(3, "outcome", { id: "same", message_seq: 1, outcome: "dispatched" }),
  );
  applyActivityEvent(
    chatEvent(4, "outcome", { id: "same", message_seq: 2, outcome: "sender_denied" }),
  );
  assert.equal(chat.rows.length, 2);
  assert.deepEqual(chat.rows[0].outcomes.map((o) => o.outcome), ["dispatched"]);
  assert.deepEqual(chat.rows[1].outcomes.map((o) => o.outcome), ["sender_denied"]);
});

test("an outcome arriving first waits for its message", () => {
  const loaded = loadActivity();
  const chat = openChat(loaded);
  loaded.addActivityEvent(
    chat,
    chatEvent(5, "outcome", { id: "m1", message_seq: 2, outcome: "logged" }),
  );
  loaded.addActivityEvent(chat, chatEvent(2, "message", { id: "m1", text: "hi" }));
  assert.equal(chat.rows.length, 1);
  assert.equal(chat.rows[0].message.text, "hi");
  assert.equal(chat.rows[0].outcomes.length, 1);
});

test("a repeated event applies once and a late one lands in order", () => {
  const loaded = loadActivity();
  const chat = openChat(loaded);
  const { applyActivityEvent, activity } = loaded;
  const first = chatEvent(1, "message", { id: "m1", text: "one" });
  applyActivityEvent(first);
  applyActivityEvent(chatEvent(3, "message", { id: "m3", text: "three" }));
  applyActivityEvent(first);
  applyActivityEvent(chatEvent(2, "message", { id: "m2", text: "two" }));
  assert.deepEqual(chat.rows.map((row) => row.key), [1, 2, 3]);
  assert.equal(chat.preview, "three", "a late event does not move the summary");
  assert.equal(activity.messages, 2, "only events past the counted position count");
});

test("only the open chat keeps message text", () => {
  const loaded = loadActivity();
  const { applyActivityEvent, activity } = loaded;
  const big = "x".repeat(4096);
  applyActivityEvent({
    ...chatEvent(1, "message", { id: "m1", text: big }),
    chat: "2@g.us",
  });
  const closed = activity.chats.get("2@g.us");
  assert.equal(closed.rows.length, 0);
  assert.equal(closed.preview.length, 120);
  const open = openChat(loaded);
  applyActivityEvent(chatEvent(2, "message", { id: "m2", text: "here" }));
  assert.equal(open.rows.length, 1);
});

test("the open chat stays within its byte budget", () => {
  const loaded = loadActivity();
  const chat = openChat(loaded);
  for (let n = 1; n <= 4; n++)
    loaded.applyActivityEvent(
      chatEvent(n, "message", { id: `m${n}`, text: "y".repeat(2000) }),
    );
  assert.ok(chat.bytes <= 8192, `${chat.bytes}`);
  assert.equal(chat.rows.at(-1).key, 4);
  assert.equal(chat.seen.size, chat.rows.length);
  assert.ok(chat.rows.length < 4);
});

test("retries of one entry stay one row and clear on delivery", () => {
  const loaded = loadActivity();
  const chat = openChat(loaded);
  const { applyActivityEvent } = loaded;
  for (const [seq, attempt] of [[1, 1], [2, 2], [3, 3]])
    applyActivityEvent(
      chatEvent(seq, "outbound", { outcome: "retrying", entry: "e1", attempt }),
    );
  assert.equal(chat.rows.length, 1);
  assert.equal(chat.blocked.attempts, 3);
  applyActivityEvent(chatEvent(4, "outbound", { outcome: "waiting", entry: "e1" }));
  assert.equal(chat.rows.length, 1);
  assert.equal(chat.blocked.attempts, 3, "waiting is not a try");
  applyActivityEvent(chatEvent(5, "outbound", { outcome: "forwarded", entry: "e1" }));
  assert.equal(chat.blocked, null);
});

test("a closed chat drops its blocked state on an unblocked event", () => {
  const { applyActivityEvent, activity } = loadActivity();
  applyActivityEvent(
    chatEvent(1, "outbound", { outcome: "retrying", entry: "e1", attempt: 1 }),
  );
  assert.ok(activity.chats.get("1@g.us").blocked);
  applyActivityEvent(chatEvent(2, "outbound", { outcome: "unblocked", entry: "e1" }));
  assert.equal(activity.chats.get("1@g.us").blocked, null);
});

test("a sequence jump backfills from the last event held", async () => {
  const missed = chatEvent(2, "message", { id: "m2", text: "missed" });
  const loaded = loadActivity(async () => ({ events: [missed], gap: false }));
  const chat = openChat(loaded);
  const { receiveActivityEvent, activity, requests } = loaded;
  activity.subscribed = true;
  receiveActivityEvent(chatEvent(1, "message", { id: "m1", text: "one" }));
  receiveActivityEvent(chatEvent(3, "message", { id: "m3", text: "three" }));
  await new Promise((resolve) => setTimeout(resolve));
  assert.deepEqual(requests, [{ op: "whatsapp_watch_backfill", after: 1 }]);
  assert.deepEqual(chat.rows.map((row) => row.key), [1, 2, 3]);
  assert.equal(activity.gap, false);
});

test("a frame after closing the view is ignored and never held", () => {
  const { receiveActivityEvent, activity } = loadActivity();
  receiveActivityEvent(chatEvent(9, "message", { id: "m9", text: "late" }));
  assert.equal(activity.chats.size, 0);
  assert.equal(activity.held, null);
});

test("frames held during a backfill are bounded", () => {
  const { receiveActivityEvent, activity } = loadActivity();
  activity.subscribed = true;
  activity.held = [];
  for (let n = 1; n <= 10; n++)
    receiveActivityEvent(chatEvent(n, "message", { id: `m${n}`, text: "x" }));
  assert.deepEqual(activity.held.map((event) => event.seq), [8, 9, 10]);
});

test("events the buffer no longer holds are reported as a gap", async () => {
  const { recoverActivity, applyActivityEvent, activity } = loadActivity(async () => ({
    events: [],
    gap: true,
  }));
  activity.subscribed = true;
  applyActivityEvent(chatEvent(5, "message", { id: "m5", text: "held" }));
  await recoverActivity();
  assert.equal(activity.gap, true);
});

test("a lag during a backfill runs another one", async () => {
  let release;
  const replies = [
    new Promise((resolve) => (release = resolve)),
    Promise.resolve({ events: [chatEvent(3, "message", { id: "m3", text: "lost" })], gap: false }),
  ];
  const loaded = loadActivity(() => replies.shift());
  const chat = openChat(loaded);
  loaded.activity.subscribed = true;
  loaded.applyActivityEvent(chatEvent(1, "message", { id: "m1", text: "one" }));
  const recovering = loaded.recoverActivity();
  loaded.recoverActivity();
  release({ events: [chatEvent(2, "message", { id: "m2", text: "two" })], gap: false });
  await recovering;
  await new Promise((resolve) => setTimeout(resolve));
  assert.equal(loaded.requests.length, 2);
  assert.deepEqual(chat.rows.map((row) => row.key), [1, 2, 3]);
});

test("a lost socket during recovery does not claim a gap", async () => {
  const state = { calls: 0 };
  const loaded = loadActivity(async () => {
    state.calls += 1;
    throw new Error("Connection lost.");
  });
  loaded.activity.subscribed = true;
  loaded.applyActivityEvent(chatEvent(5, "message", { id: "m5", text: "held" }));
  // The harness has no connected flag, so recovery treats the socket as gone.
  await loaded.recoverActivity();
  assert.equal(state.calls, 1);
  assert.equal(loaded.activity.gap, false);
  assert.equal(loaded.activity.held, null);
});

test("a cleared record drops every chat", () => {
  const { applyActivityEvent, activity } = loadActivity();
  applyActivityEvent(chatEvent(1, "message", { id: "m1", text: "one" }));
  applyActivityEvent({ seq: 2, at: 1, type: "system", event: "cleared" });
  assert.equal(activity.chats.size, 0);
  assert.equal(activity.lastSeq, 2);
  assert.equal(activity.system.rows.length, 1);
});

test("the browser's copies stay bounded", () => {
  const loaded = loadActivity();
  const chat = openChat(loaded);
  const { applyActivityEvent, activity } = loaded;
  for (let n = 1; n <= 20; n++)
    applyActivityEvent(chatEvent(n, "message", { id: `m${n}`, text: "x" }));
  assert.equal(chat.rows.length, 4);
  assert.equal(chat.seen.size, 4);
  for (let n = 21; n <= 24; n++)
    applyActivityEvent({ ...chatEvent(n, "message", { id: `c${n}`, text: "x" }), chat: `${n}@g.us` });
  assert.equal(activity.chats.size, 2);
});

test("opening a chat loads its whole history into order", async () => {
  const older = chatEvent(1, "message", { id: "m1", text: "older" });
  const loaded = loadActivity(async () => ({ events: [older], gap: false }));
  const chat = openChat(loaded);
  loaded.applyActivityEvent(chatEvent(2, "message", { id: "m2", text: "live" }));
  await loaded.loadActivityChat(chat);
  assert.deepEqual(chat.rows.map((row) => row.key), [1, 2]);
  assert.deepEqual(loaded.requests, [{ op: "whatsapp_watch_backfill", chat: "1@g.us" }]);
});

function buttonNamed(root, label) {
  return root.findTag("BUTTON").find((node) => node.textContent === label);
}

function denied(load_, overrides = {}) {
  const loaded = load_();
  const lid = "12345678901234@lid";
  loaded.state.waChats = [
    {
      jid: lid,
      kind: "dm",
      record: true,
      last_seen: 1,
      unresolved_lid: lid,
      sender_name: "Definitely Alex",
      identity_changed: false,
      ...overrides,
    },
  ];
  loaded.apply({ ...account, state: "connected" });
  return { ...loaded, lid };
}

test("a changed identity is not labeled as unresolved", () => {
  const { body } = denied(load, { identity_changed: true });
  const [warning] = body.find("wa-warning").map((node) => node.textContent);
  assert.match(warning, /Identity changed/);
  assert.match(warning, /Trust this sender/);
  assert.doesNotMatch(warning, /Unresolved/);
});

test("trusting a sender takes a typed number and a confirm step", async () => {
  const { body, requests, lid } = denied(load);
  assert.ok(!body.text.includes("Definitely Alex"), "shown only once opened");
  buttonNamed(body, "Trust this sender").listeners.click();
  assert.ok(body.text.includes(`LID: ${lid}`));
  assert.match(body.text, /Push name \(unverified, set by the sender\): Definitely Alex/);
  const input = body.findTag("INPUT").find((node) => node.type === "tel" && node.placeholder.startsWith("Number you verified"));
  assert.equal(input.value, "", "nothing is prefilled");

  const form = body.findTag("FORM").find((node) => node.children.includes(input));
  input.value = "Definitely Alex";
  input.listeners.input();
  form.listeners.submit({ preventDefault() {} });
  assert.match(body.text, /full international number/);
  assert.equal(requests.filter((r) => r.op === "whatsapp_trust_sender").length, 0);

  const retry = body.findTag("INPUT").find((node) => node.placeholder.startsWith("Number you verified"));
  retry.value = "+44 7700 900123";
  retry.listeners.input();
  body.findTag("FORM").find((node) => node.children.includes(retry)).listeners.submit({ preventDefault() {} });
  assert.match(body.text, /Allow \+447700900123 to drive agents from this LID/);
  assert.equal(requests.filter((r) => r.op === "whatsapp_trust_sender").length, 0, "not until confirmed");

  buttonNamed(body, "Confirm").listeners.click();
  await new Promise((resolve) => setTimeout(resolve));
  assert.deepEqual(
    requests.filter((r) => r.op === "whatsapp_trust_sender"),
    [{ op: "whatsapp_trust_sender", lid, number: "+447700900123" }],
  );
});

test("the trust form renders a hostile push name inert", () => {
  const { body } = denied(load, { sender_name: "\u{202e}<img src=x>" });
  buttonNamed(body, "Trust this sender").listeners.click();
  assert.match(body.text, /\[U\+202E\]<img src=x>/);
  assert.equal(body.findTag("IMG").length, 0);
});

test("the Activity view offers trust only on denials a person can resolve", () => {
  const start = source.indexOf("function fillActivityRow");
  const fill = source.slice(start, source.indexOf("// The LID a denied message came from"));
  assert.match(fill, /\["unresolved_lid", "identity_changed"\]/);
  assert.match(fill, /whatsappTrustNode/);
  const activityDeniedLid = new Function(`${extract("activityDeniedLid")}; return activityDeniedLid;`)();
  assert.equal(activityDeniedLid({ sender: "123:7@lid" }), "123@lid");
  assert.equal(activityDeniedLid({ sender: "447@s.whatsapp.net", sender_alt: "123@lid" }), "123@lid");
  assert.equal(activityDeniedLid({ sender: "447@s.whatsapp.net" }), null);
  assert.equal(activityDeniedLid({ sender: "x@lid\n123@lid" }), null);
});
