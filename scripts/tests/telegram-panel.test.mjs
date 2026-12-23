// The Telegram panel's rendering in app.js, executed as shipped against a
// minimal DOM.
//
//   node --test scripts/tests/telegram-panel.test.mjs

import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { mkdtempSync, readFileSync, rmSync, statSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";

import { Node, extract, source } from "./app-source.mjs";

const PANEL = [
  "applyTelegramStatus",
  "refreshTelegram",
  "receiveTelegramUsers",
  "telegramEditing",
  "renderTelegramUnlessEditing",
  "settingsWarning",
  "telegramText",
  "telegramFocus",
  "telegramButton",
  "telegramCopy",
  "renderTelegram",
  "telegramState",
  "telegramExtra",
  "telegramContent",
  "telegramSetup",
  "telegramStore",
  "telegramTokenCommand",
  "telegramPeople",
  "telegramPerson",
  "telegramLink",
  "telegramChats",
  "telegramChat",
  "telegramChange",
  "telegramConfirm",
  "telegramBinding",
  "activityHidden",
  "activityEmojiTags",
  "activityText",
];

const tables = source.slice(
  source.indexOf("const ACTIVITY_HIDDEN"),
  source.indexOf("function activityHidden"),
);

const settled = () => new Promise((resolve) => setImmediate(resolve));

function load({ users = [], chats = [] } = {}) {
  const document = { activeElement: null };
  class Element extends Node {
    set innerHTML(_) {
      throw new Error("the panel builds nodes, not HTML");
    }
    replaceChildren(...nodes) {
      this.children = nodes;
    }
    querySelectorAll(selector) {
      assert.equal(selector, "[data-key]");
      return this.all().filter((node) => node.dataset.key);
    }
    all() {
      return this.children.flatMap((child) => [child, ...child.all()]);
    }
    focus() {
      if (!this.disabled) document.activeElement = this;
    }
    key(key) {
      return this.all().find((node) => node.dataset.key === key);
    }
  }
  document.createElement = (tag) => new Element(tag);
  const ui = {
    telegram: new Element("section"),
    "telegram-state": new Element("p"),
    "telegram-body": new Element("div"),
  };
  ui.telegram.append(ui["telegram-state"], ui["telegram-body"]);
  const state = {
    connected: true,
    snapshot: { conversations: [{ id: "c1", title: "Build" }] },
    telegram: null,
    tgUsers: null,
    tgChats: null,
    tgLink: null,
    tgNote: "",
    tgConfirm: null,
    tgTimer: null,
    tgLoading: false,
    tgReload: false,
    tgRenderPending: false,
  };
  const server = { users, chats };
  const requests = [];
  const notices = [];
  const clock = { now: 1_000_000 };
  let links = 0;
  const timers = new Map();
  const answers = {
    telegram_users: () => ({ users: server.users }),
    telegram_chats: () => ({ chats: server.chats }),
    telegram_enroll: () => ({
      url: "https://t.me/BridgeBot?start=c0de",
      enrollment_id: `link-${++links}`,
      expires_in: 600,
    }),
    telegram_cancel_enroll: () => ({ cancelled: true }),
    telegram_remove_user: ({ user_id }) => {
      server.users = server.users.filter((user) => user.id !== user_id);
      return { users: server.users };
    },
    telegram_acknowledge_bot: () => ({ ...connected, previous_bot_id: null }),
  };
  let render;
  const api = new Function(
    "document",
    "ui",
    "state",
    "busy",
    "request",
    "notice",
    "copyText",
    "setInterval",
    "clearInterval",
    "Date",
    `${tables}\n${PANEL.map(extract).join("\n")}
return { applyTelegramStatus, renderTelegram, refreshTelegram, telegramTokenCommand };`,
  )(
    document,
    ui,
    state,
    async (_key, action) => {
      render();
      await action();
      render();
    },
    async (op, args = {}) => {
      requests.push({ op, ...args });
      return answers[op]?.(args) ?? {};
    },
    (text) => notices.push(text),
    () => {},
    (tick) => {
      timers.set(timers.size + 1, tick);
      return timers.size;
    },
    (timer) => timers.delete(timer),
    class extends Date {
      static now() {
        return clock.now;
      }
    },
  );
  render = api.renderTelegram;
  const body = ui["telegram-body"];
  return {
    ...api,
    body,
    clock,
    document,
    requests,
    server,
    state,
    ui,
    async show(status) {
      api.applyTelegramStatus(status);
      await settled();
    },
    async press(key) {
      const node = body.key(key);
      assert.ok(node, `${key} is on the panel`);
      node.focus();
      node.listeners.click();
      await settled();
    },
    tick() {
      for (const tick of [...timers.values()]) tick();
    },
    get text() {
      return ui.telegram.text;
    },
  };
}

const connected = {
  type: "telegram_status",
  state: "connected",
  bot_id: 9,
  username: "BridgeBot",
  previous_bot_id: null,
  manageable: true,
  enrollment_id: null,
  token_file: "/home/a/telegram/token",
  platform: "unix",
};
const idle = (state, extra = {}) => ({
  type: "telegram_status",
  state,
  manageable: false,
  token_file: "/home/a/telegram/token",
  ...extra,
});
const ana = { id: 7, label: "Ana (@ana)", added: 1 };
const group = {
  id: -1001,
  kind: "group",
  name: "Ops",
  enabled: true,
  conversation: null,
  bound_elsewhere: false,
  last_seen: 1,
};

test("the section shows only once the bridge reports itself", async () => {
  const panel = load();
  panel.renderTelegram();
  assert.equal(panel.ui.telegram.hidden, true);
  await panel.show(idle("disabled"));
  assert.equal(panel.ui.telegram.hidden, false);
  assert.match(panel.text, /enabled = true under \[telegram\]/);
  assert.equal(panel.body.children.length, 0);
  await panel.show(idle("locked"));
  assert.match(panel.text, /holds the Telegram bridge lock/);
  assert.deepEqual(panel.requests, [], "nothing to list");
});

test("without a token it explains how to make a bot and store the token", async () => {
  const panel = load();
  await panel.show(idle("no_token", { manageable: true }));
  for (const step of [/@BotFather/, /umask 077/, /shell history/, /Restart Chan/])
    assert.match(panel.text, step);
  assert.equal(panel.body.key("enroll"), undefined);
});

test("the token command writes a private file at any path", () => {
  const dir = mkdtempSync(join(tmpdir(), "tg panel's "));
  try {
    const file = join(dir, "token");
    writeFileSync(file, "old", { mode: 0o644 });
    const command = load().telegramTokenCommand(file);
    execFileSync("bash", ["-c", command], {
      input: "123:a-b_c\n",
      stdio: ["pipe", "ignore", "ignore"],
    });
    assert.equal(readFileSync(file, "utf8"), "123:a-b_c\n");
    assert.equal(statSync(file).mode & 0o777, 0o600);
  } finally {
    rmSync(dir, { recursive: true });
  }
});

test("a link is counted down, cancelled, and gone once used", async () => {
  const panel = load();
  await panel.show(connected);
  assert.match(panel.text, /Connected as @BridgeBot/);
  assert.match(panel.text, /not end-to-end encrypted/);
  assert.match(panel.text, /Nobody is allowed yet/);

  await panel.press("enroll");
  assert.equal(panel.body.key("link").href, "https://t.me/BridgeBot?start=c0de");
  assert.match(panel.text, /10:00 more/);
  panel.clock.now += 541_000;
  panel.tick();
  assert.match(panel.text, /0:59 more/);
  await panel.press("cancel");
  assert.deepEqual(panel.requests.at(-1), {
    op: "telegram_cancel_enroll",
    enrollment_id: "link-1",
  });
  assert.equal(panel.body.key("link"), undefined);

  await panel.press("enroll");
  panel.clock.now += 600_000;
  panel.tick();
  assert.equal(panel.body.key("link"), undefined);
  assert.match(panel.text, /link expired/);

  await panel.press("enroll");
  panel.server.users = [ana];
  await panel.refreshTelegram();
  assert.equal(panel.body.key("link"), undefined, "a used link is not shown");
  assert.match(panel.text, /Added Ana \(@ana\)/);

  await panel.press("enroll");
  await panel.show(idle("stopped"));
  await panel.show(connected);
  assert.equal(panel.body.key("link"), undefined, "it ended with the bot");
});

test("a link is shown only while the server says it is the live one", async () => {
  const panel = load();
  await panel.show(connected);
  await panel.press("enroll");
  await panel.show({ ...connected, enrollment_id: "link-1" });
  assert.ok(panel.body.key("link"), "its own announcement");
  await panel.show({
    ...connected,
    state: "error",
    detail: "offline",
    retrying: true,
    enrollment_id: "link-1",
  });
  assert.ok(panel.body.key("link"), "a passing problem does not end it");
  await panel.show({ ...connected, enrollment_id: "another-tab" });
  assert.equal(panel.body.key("link"), undefined);
  assert.equal(panel.body.key("cancel"), undefined);
  assert.match(panel.text, /newer link replaced/);

  await panel.press("enroll");
  await panel.show({ ...connected, enrollment_id: null });
  assert.equal(panel.body.key("link"), undefined);
  assert.match(panel.text, /no longer works/);
  panel.server.users = [ana];
  await panel.refreshTelegram();
  assert.match(panel.text, /Added Ana/, "even when told after the link ended");
});

test("undoing another workspace's binding is asked about in place", async () => {
  const elsewhere = { ...group, bound_elsewhere: true, binding_id: "b1" };
  const panel = load({ users: [ana], chats: [elsewhere] });
  await panel.show(connected);
  const changes = () =>
    panel.requests.filter(({ op }) => !/_(users|chats)$/.test(op));
  const focused = () => panel.document.activeElement?.dataset.key;
  const choose = async (value) => {
    const select = panel.body.key("bind--1001");
    select.value = value;
    select.listeners.change();
    await settled();
  };
  await panel.press("enable--1001");
  assert.match(panel.text, /in another workspace\. Disabling it disconnects/);
  assert.equal(focused(), "keep--1001");
  await panel.press("keep--1001");
  assert.equal(panel.body.key("take--1001"), undefined);
  assert.equal(focused(), "enable--1001");
  assert.deepEqual(changes(), [], "nothing is sent until it is confirmed");

  for (const [ask, request] of [
    [() => panel.press("enable--1001"), { op: "telegram_set_chat", enabled: false }],
    [() => choose(""), { op: "telegram_unbind" }],
    [() => choose("c1"), { op: "telegram_bind", conversation_id: "c1" }],
  ]) {
    await ask();
    await panel.press("take--1001");
    assert.deepEqual(changes().at(-1), {
      ...request,
      chat_id: -1001,
      take_over: "b1",
    });
    assert.equal(panel.body.key("take--1001"), undefined);
  }
  assert.equal(changes().length, 3);

  await panel.press("enable--1001");
  panel.server.chats = [group];
  await panel.refreshTelegram();
  assert.equal(panel.body.key("take--1001"), undefined, "no longer in the way");
  panel.server.chats = [elsewhere];
  await panel.refreshTelegram();
  assert.equal(panel.body.key("take--1001"), undefined, "not asked again by itself");

  await panel.press("enable--1001");
  await panel.refreshTelegram();
  assert.ok(panel.body.key("take--1001"), "still about the same binding");
  panel.server.chats = [{ ...elsewhere, binding_id: "b2" }];
  await panel.refreshTelegram();
  assert.equal(panel.body.key("take--1001"), undefined, "a newer binding");
});

test("the panel says that disabling disconnects", async () => {
  const panel = load({ users: [ana], chats: [group] });
  await panel.show(connected);
  assert.match(panel.text, /Disabling a chat also disconnects it/);
});

test("on Windows it names the file instead of a shell command", async () => {
  const windows = { platform: "windows", token_file: "C:\\chan\\telegram\\token" };
  for (const status of [
    idle("no_token", windows),
    idle("error", { ...windows, detail: "bad token", retrying: false }),
  ]) {
    const panel = load();
    await panel.show(status);
    assert.doesNotMatch(panel.text, /umask|bash|platform/);
    assert.ok(panel.text.includes(windows.token_file));
    assert.match(panel.text, /does not check/);
  }
});

const REPLAYED = [
  "send",
  "telegram_users",
  "telegram_chats",
  "whatsapp_chats",
  "whatsapp_allowlist",
];
const DROPPED = [
  "whatsapp_allow",
  "whatsapp_trust_sender",
  "whatsapp_set_chat",
  "whatsapp_pair",
  "whatsapp_unpair",
  "telegram_set_chat",
  "telegram_bind",
  "telegram_unbind",
  "telegram_remove_user",
  "telegram_cancel_enroll",
];

test("a change cut off by a lost connection is reported, not sent again", async () => {
  const sockets = [];
  class WebSocket {
    listeners = {};
    sent = [];
    constructor() {
      sockets.push(this);
    }
    addEventListener(type, listener) {
      this.listeners[type] = listener;
    }
    send(text) {
      this.sent.push(JSON.parse(text).op);
    }
  }
  const state = {
    pending: new Map(),
    waActivity: {},
    connected: false,
    retryDelay: 500,
  };
  const statuses = [];
  const none = () => {};
  let ids = 0;
  const { connect, request } = new Function(
    "WebSocket", "state", "id", "setTimeout", "applyTelegramStatus",
    "controlUrl", "renderHeader", "renderTelegram", "hello", "syncWhatsappActivity",
    `${extract("request")}\n${extract("connect")}\nreturn { connect, request };`,
  )(
    WebSocket, state, () => `r${++ids}`, none, (status) => statuses.push(status),
    none, none, none, none, none,
  );
  connect();
  sockets[0].listeners.open();
  await settled();
  const failures = {};
  for (const op of [...REPLAYED, ...DROPPED])
    request(op).catch((error) => (failures[op] = error.message));
  sockets[0].listeners.close();
  await settled();
  assert.deepEqual(Object.keys(failures), DROPPED);
  for (const [op, message] of Object.entries(failures)) {
    const panel = op.startsWith("whatsapp") ? "WhatsApp" : "Telegram";
    assert.ok(message.includes("before this was confirmed"), op);
    assert.ok(message.includes(`${panel} panel`), message);
  }

  connect();
  sockets[1].listeners.open();
  await settled();
  assert.deepEqual(sockets[1].sent, REPLAYED);
  // The status every new socket starts with, which reads the lists again.
  sockets[1].listeners.message({ data: JSON.stringify(connected) });
  assert.deepEqual(statuses, [connected]);
});

test("a status reads the lists again, also after one was cut off", async () => {
  const panel = load({ users: [ana], chats: [group] });
  await panel.show(connected);
  panel.server.chats = [{ ...group, name: "Decided since" }];
  await panel.show(connected);
  assert.match(panel.text, /Decided since/);
});

test("people are listed by id and can be removed", async () => {
  const panel = load({ users: [ana] });
  await panel.show(connected);
  assert.match(panel.text, /Ana \(@ana\)/);
  assert.match(panel.text, /ID 7/);
  assert.match(panel.body.key("remove-7").attrs["aria-label"], /Ana.*ID 7/);
  await panel.press("remove-7");
  assert.deepEqual(
    panel.requests.find(({ op }) => op === "telegram_remove_user"),
    { op: "telegram_remove_user", user_id: 7 },
  );
  assert.match(panel.text, /Nobody is allowed yet/);
});

test("a group shows its id, who was seen there, and who will read it", async () => {
  const seen = { ...group, enabled: false };
  const panel = load({ users: [ana], chats: [seen] });
  await panel.show(connected);
  assert.match(panel.text, /Group · ID -1001/);
  assert.match(panel.text, /Everyone in a bound group sees/);
  assert.match(panel.text, /copied name/);
  assert.match(panel.text, /No allowed person seen here/);
  panel.server.chats = [{ ...seen, allowed_speaker: ana }];
  await panel.refreshTelegram();
  assert.match(panel.text, /Allowed person seen here: Ana \(@ana\) \(ID 7\)/);
  panel.server.chats = [group];
  await panel.refreshTelegram();
  assert.doesNotMatch(panel.text, /llowed person seen/, "not known once enabled");
  assert.match(panel.text, /copied name/);
});

test("chats are enabled, bound and unbound by id", async () => {
  const panel = load({ users: [ana], chats: [{ ...group, enabled: false }] });
  await panel.show(connected);
  assert.equal(panel.body.key("bind--1001").disabled, true, "enable it first");
  await panel.press("enable--1001");
  const sent = (op) => panel.requests.filter((request) => request.op === op);
  assert.deepEqual(sent("telegram_set_chat"), [
    { op: "telegram_set_chat", chat_id: -1001, enabled: true },
  ]);
  panel.server.chats = [group];
  await panel.refreshTelegram();
  const choose = async (value) => {
    const select = panel.body.key("bind--1001");
    select.value = value;
    select.listeners.change();
    await settled();
  };
  await choose("c1");
  await choose("");
  assert.deepEqual(sent("telegram_bind"), [
    { op: "telegram_bind", chat_id: -1001, conversation_id: "c1" },
  ]);
  assert.equal(sent("telegram_unbind").length, 1);

  panel.server.chats = [{ ...group, bound_elsewhere: true }];
  await panel.refreshTelegram();
  assert.match(panel.text, /Bound in another workspace/);
});

test("a removed person's closed chat is not offered", async () => {
  const chat = { ...group, id: 7, kind: "dm", name: "Ana", enabled: false };
  const panel = load({ users: [], chats: [chat] });
  await panel.show(connected);
  assert.equal(panel.body.key("enable-7"), undefined);
  panel.server.users = [ana];
  await panel.refreshTelegram();
  assert.ok(panel.body.key("enable-7"));
});

test("a changed bot is acknowledged by the id that was shown", async () => {
  const panel = load();
  await panel.show({ ...connected, previous_bot_id: 8 });
  assert.match(panel.text, /set up with bot 8 and now work with bot 9/);
  await panel.press("acknowledge");
  assert.deepEqual(
    panel.requests.find(({ op }) => op === "telegram_acknowledge_bot"),
    { op: "telegram_acknowledge_bot", bot_id: 9 },
  );
  assert.doesNotMatch(panel.text, /different bot/);
});

test("errors and anything unknown in a status are shown", async () => {
  const panel = load();
  await panel.show(idle("error", { detail: "offline", retrying: true }));
  assert.match(panel.text, /being retried: offline/);
  await panel.show(idle("error", { detail: "bad token", retrying: false }));
  assert.match(panel.text, /stopped with an error: bad token/);
  assert.match(panel.text, /umask 077/);
  await panel.show({
    ...connected,
    settings_error: "settings.json\u202e could not be read",
    nested: { why: "disk" },
  });
  assert.match(panel.text, /until you fix it: settings\.json\[U\+202E\] could not/);
  assert.match(panel.text, /nested: \{"why":"disk"\}/);
  await panel.show(idle("settings_unreadable", { reason: "disk" }));
  assert.match(panel.text, /Telegram: settings_unreadable/);
  assert.match(panel.text, /reason: disk/);
});

test("hostile names stay text and cannot hide or reorder anything", async () => {
  const name = '<img src=x onerror=alert(1)>\u202egnp.\u200b\u{e0041}';
  const shown = "<img src=x onerror=alert(1)>[U+202E]gnp.[U+200B][U+E0041]";
  const panel = load({
    users: [{ id: 7, label: name, added: 1 }],
    chats: [{ ...group, name, allowed_speaker: { id: 5, label: name } }],
  });
  await panel.show({ ...connected, username: name });
  const parts = panel.text.split(shown).length - 1;
  assert.equal(parts, 5, "the bot twice, the person, the group, who was seen");
  const strings = panel.ui.telegram
    .all()
    .flatMap((node) => [node.textContent, ...Object.values(node.attrs)]);
  for (const string of strings)
    assert.doesNotMatch(string, /[\u202a-\u202e\u200b]|\udb40/);
  assert.equal(panel.body.findTag("IMG").length, 0);
});

test("focus stays on the control that was pressed", async () => {
  const panel = load({ users: [ana], chats: [group] });
  await panel.show(connected);
  const focused = () => panel.document.activeElement?.dataset.key;
  await panel.press("enable--1001");
  assert.equal(focused(), "enable--1001");
  assert.equal(panel.document.activeElement, panel.body.key("enable--1001"));
  await panel.press("remove-7");
  assert.equal(focused(), "enroll", "its own control is gone");
});

test("an open picker is not replaced under the user", async () => {
  const panel = load({ users: [ana], chats: [group] });
  await panel.show(connected);
  const select = panel.body.key("bind--1001");
  select.focus();
  panel.server.chats = [{ ...group, name: "Renamed" }];
  await panel.refreshTelegram();
  assert.equal(panel.body.key("bind--1001"), select);
  assert.equal(panel.state.tgRenderPending, true);
  panel.document.activeElement = null;
  await panel.refreshTelegram();
  assert.match(panel.text, /Renamed/);
});

test("nothing can be pressed while disconnected", async () => {
  const panel = load({ users: [ana], chats: [group] });
  await panel.show(connected);
  panel.state.connected = false;
  panel.renderTelegram();
  for (const key of ["enroll", "remove-7", "enable--1001", "bind--1001"])
    assert.equal(panel.body.key(key).disabled, true, key);
});
