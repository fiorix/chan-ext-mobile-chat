// Opaque-origin iframe. Durable data belongs to the extension server.
const HOST_READY = "chan:extension-ready:v1";
const HOST_SESSION = "chan:extension-session-context:v1";
const MAX_BODY = 64 * 1024;
const el = (id) => document.getElementById(id);
const ui = Object.fromEntries(
  [
    "title",
    "status",
    "home",
    "peek",
    "actions",
    "stop",
    "interrupt",
    "resume",
    "notice",
    "welcome",
    "agent",
    "model",
    "model-field",
    "model-status",
    "retry-models",
    "session-model",
    "session-model-field",
    "first-message",
    "create",
    "create-form",
    "recent",
    "restore-note",
    "load-errors",
    "whatsapp",
    "whatsapp-body",
    "whatsapp-activity",
    "telegram",
    "telegram-state",
    "telegram-body",
    "chat",
    "detail",
    "connect-agent",
    "transcript",
    "messages",
    "older",
    "latest",
    "ended",
    "another",
    "composer",
    "text",
    "send",
    "saved",
  ].map((id) => [id, el(id)]),
);
const state = {
  socket: null,
  connected: false,
  context: null,
  active: null,
  home: true,
  snapshot: null,
  conversation: null,
  entries: new Map(),
  pending: new Map(),
  view: { draft: "", answers: {}, anchor: null, offset: 0, at_bottom: true },
  viewRevision: 0,
  dirty: false,
  saving: false,
  saveTimer: null,
  restoring: false,
  hasMore: false,
  loading: false,
  busy: new Set(),
  catalogs: new Map(),
  retryDelay: 500,
  whatsapp: null,
  waChats: null,
  waAllow: null,
  waNumber: "",
  waTimer: null,
  waPoll: null,
  waRenderPending: false,
  waChatsLoading: false,
  waAllowLoading: false,
  waTrust: new Map(),
  waActivity: newActivity(),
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
const phases = {
  starting: "Starting agent",
  connecting: "Connecting agent",
  ready: "Ready",
  working: "Working",
  waiting: "Waiting for you",
  stopping: "Stopping agent",
  stopped: "Agent stopped",
  failed: "Could not start agent",
};
const ended = (phase) => phase === "stopped" || phase === "failed";
const bytes = (text) => new TextEncoder().encode(text).length;
const id = () =>
  Array.from(crypto.getRandomValues(new Uint8Array(16)), (b) =>
    b.toString(16).padStart(2, "0"),
  ).join("");

// Function declarations hoist, so `state` above can call these.
function newActivityChat(jid) {
  return {
    jid,
    kind: "chat",
    name: null,
    preview: "",
    lastAt: 0,
    lastSeq: 0,
    blocked: null,
    rows: [],
    bySeq: new Map(),
    seen: new Set(),
    bytes: 0,
    scroll: null,
    listNode: null,
    listDirty: true,
  };
}

function newActivity() {
  return {
    open: false,
    subscribed: false,
    subscribing: false,
    recovering: false,
    recoverAgain: false,
    held: null,
    boot: null,
    chats: new Map(),
    system: newActivityChat("system"),
    lastSeq: 0,
    countedThrough: 0,
    gap: false,
    messages: 0,
    outcomes: {},
    selected: null,
    unseen: 0,
    frame: null,
    nodes: null,
  };
}

function notice(message = "") {
  ui.notice.textContent = message;
  ui.notice.hidden = !message;
}
function request(op, args = {}) {
  if (!state.connected)
    return Promise.reject(
      new Error("Connection lost. Your text is kept here until you reconnect."),
    );
  const payload = { id: id(), op, ...args };
  return new Promise((resolve, reject) => {
    state.pending.set(payload.id, { payload, resolve, reject });
    state.socket.send(JSON.stringify(payload));
  });
}

function controlUrl() {
  const url = new URL("control", window.location.href);
  url.protocol = url.protocol === "https:" ? "wss:" : "ws:";
  return url.toString();
}

function connect() {
  const socket = new WebSocket(controlUrl());
  state.socket = socket;
  socket.addEventListener("open", async () => {
    if (state.socket !== socket) return;
    state.connected = true;
    state.retryDelay = 500;
    renderHeader();
    const retries = [...state.pending.values()];
    try {
      await hello();
      for (const pending of retries) {
        if (state.pending.has(pending.payload.id))
          socket.send(JSON.stringify(pending.payload));
      }
      if (state.dirty && !state.saving) scheduleSave();
      syncWhatsappActivity();
    } catch (error) {
      notice(error.message);
    }
  });
  socket.addEventListener("message", ({ data }) => {
    if (state.socket !== socket) return;
    let message;
    try {
      message = JSON.parse(data);
    } catch {
      return;
    }
    if (message.type === "snapshot") applySnapshot(message);
    else if (message.type === "result") {
      const pending = state.pending.get(message.id);
      if (!pending) {
        if (!message.ok) notice(message.error);
        return;
      }
      state.pending.delete(message.id);
      if (message.ok) pending.resolve(message.result);
      else pending.reject(new Error(message.error));
    } else if (message.type === "telegram_status") {
      applyTelegramStatus(message);
    } else if (message.type === "telegram_changed") {
      refreshTelegram();
    } else if (typeof message.state === "string") {
      // WhatsApp status pushes carry no "type"; they are the whatsapp_status
      // payload itself.
      applyWhatsappStatus(message);
      syncWhatsappActivity();
    } else if (message.type === "whatsapp_watch") {
      receiveActivityEvent(message.event);
    } else if (message.type === "whatsapp_watch_lagged") {
      recoverActivity();
    }
  });
  socket.addEventListener("close", () => {
    if (state.socket !== socket) return;
    state.connected = false;
    // The server's feed died with this socket.
    state.waActivity.subscribed = false;
    state.waActivity.held = null;
    for (const [key, pending] of state.pending) {
      // A watch request belongs to this socket's feed, and replaying one on
      // the next socket would subscribe it behind the view's back. An
      // enrollment link is the operator's to ask for again.
      if (
        [
          "hello",
          "peek",
          "history",
          "models",
          "whatsapp_watch",
          "whatsapp_watch_backfill",
          "telegram_enroll",
          "telegram_acknowledge_bot",
        ].includes(pending.payload.op)
      ) {
        state.pending.delete(key);
        pending.reject(
          new Error("Connection lost. Please try again after reconnecting."),
        );
      }
      // Sent again by a phone that wakes up later, these would undo what was
      // decided in the meantime. The lists are read again after reconnecting.
      const changes = {
        Telegram: [
          "telegram_set_chat",
          "telegram_bind",
          "telegram_unbind",
          "telegram_remove_user",
          "telegram_cancel_enroll",
        ],
        WhatsApp: [
          "whatsapp_allow",
          "whatsapp_trust_sender",
          "whatsapp_set_chat",
          "whatsapp_pair",
          "whatsapp_unpair",
        ],
      };
      const panel = Object.keys(changes).find((name) =>
        changes[name].includes(pending.payload.op),
      );
      if (panel) {
        state.pending.delete(key);
        pending.reject(
          new Error(
            `Connection lost before this was confirmed. Check the ${panel} panel after reconnecting.`,
          ),
        );
      }
    }
    renderHeader();
    renderTelegram();
    setTimeout(connect, state.retryDelay);
    state.retryDelay = Math.min(state.retryDelay * 2, 8000);
  });
}

async function hello() {
  if (!state.context) return;
  const result = await request("hello", state.context);
  let restore = state.active;
  // window.name survives iframe reload; a restored Chan window needs host identity.
  if (!restore && !result.conversation_id) {
    const match = /^mobile-chat:([a-zA-Z0-9_-]+)$/.exec(window.name);
    if (match) restore = match[1];
  }
  if (restore && restore !== result.conversation_id)
    await request("attach", { conversation_id: restore });
}

function applySnapshot(snapshot) {
  state.snapshot = snapshot;
  const selectedAgent = ui.agent.value;
  if (ui.agent.dataset.roster !== JSON.stringify(snapshot.agents)) {
    ui.agent.replaceChildren(
      ...snapshot.agents.map((agent) => {
        const option = document.createElement("option");
        option.value = agent;
        option.textContent = agent;
        return option;
      }),
    );
    if (snapshot.agents.includes(selectedAgent)) ui.agent.value = selectedAgent;
    ui.agent.dataset.roster = JSON.stringify(snapshot.agents);
  }
  if (renderRecent(snapshot.conversations)) renderTelegramUnlessEditing();
  ui["restore-note"].hidden =
    snapshot.persistent_host && !!state.context?.tab_id;
  ui["load-errors"].hidden = snapshot.errors.length === 0;
  ui["load-errors"].textContent = snapshot.errors.join("\n");
  const conversation = snapshot.conversation;
  if (conversation) {
    const changed = state.active !== conversation.id;
    if (
      !changed &&
      state.conversation &&
      conversation.revision < state.conversation.revision
    )
      return;
    const oldCount = state.entries.size;
    const position = changed
      ? conversation.view
      : state.home
        ? state.view
        : capturePosition();
    if (changed) {
      clearTimeout(state.saveTimer);
      state.active = conversation.id;
      window.name = `mobile-chat:${conversation.id}`;
      state.home = false;
      state.entries.clear();
      ui.messages.replaceChildren();
      state.dirty = false;
      state.view = structuredClone(conversation.view);
      state.viewRevision = conversation.view_revision;
      state.hasMore = conversation.has_more;
      ui.text.value = state.view.draft;
    } else if (
      !state.dirty &&
      !state.saving &&
      conversation.view_revision >= state.viewRevision
    ) {
      state.view = structuredClone(conversation.view);
      ui.text.value = state.view.draft;
    }
    state.viewRevision = Math.max(
      state.viewRevision,
      conversation.view_revision,
    );
    state.conversation = conversation;
    for (const entry of conversation.entries)
      state.entries.set(entry.id, entry);
    for (const [key, question] of Object.entries(
      conversation.question_states,
    )) {
      if (state.entries.has(key)) state.entries.get(key).question = question;
    }
    renderEntries();
    if (changed) restorePosition(position);
    else applyPosition(position);
    if (!position.at_bottom && state.entries.size > oldCount)
      ui.latest.hidden = false;
  }
  renderHeader();
}

function renderHeader() {
  const conversation = state.conversation;
  const showChat = conversation && !state.home;
  ui.welcome.hidden = !!showChat;
  ui.chat.hidden = !showChat;
  ui.title.textContent = showChat ? conversation.title : "Mobile Chat";
  ui.status.textContent = !state.connected
    ? "Reconnecting..."
    : showChat
      ? `${conversation.agent} · ${phases[conversation.phase] || conversation.phase}`
      : "Your agents, one conversation at a time";
  ui.peek.hidden =
    !showChat || ended(conversation?.phase) || conversation?.structured;
  ui.peek.disabled = !state.connected;
  ui.actions.hidden = !showChat || ended(conversation?.phase);
  ui.stop.disabled = !state.connected || state.busy.has("stop");
  ui.interrupt.hidden = !conversation?.can_interrupt;
  ui.interrupt.disabled = !state.connected || state.busy.has("interrupt");
  ui.resume.hidden = !conversation?.can_resume;
  ui.resume.disabled = !state.connected || state.busy.has("resume");
  ui.create.disabled =
    !state.connected || !state.context || state.busy.has("create");
  if (showChat) {
    ui.detail.textContent = conversation.detail;
    ui.detail.hidden = !conversation.detail;
    ui["connect-agent"].hidden = !conversation.can_connect;
    ui["connect-agent"].disabled =
      !state.connected || state.busy.has("connect-agent");
    ui.composer.hidden = ended(conversation.phase);
    ui.ended.hidden = !ended(conversation.phase);
    ui.send.disabled =
      !state.connected ||
      state.busy.has("send") ||
      conversation.phase === "stopping";
    for (const entry of state.entries.values()) {
      if (entry.question)
        updateQuestion(document.getElementById(`message-${entry.id}`), entry);
    }
  }
  renderModels();
  renderSaved();
  syncWhatsappActivity();
}

function modelOptions(select, models, selected, defaultLabel) {
  const options = [{ id: "", label: defaultLabel }, ...models];
  if (selected && !options.some((option) => option.id === selected))
    options.push({ id: selected, label: selected });
  const encoded = JSON.stringify(options);
  if (select.dataset.options !== encoded) {
    select.replaceChildren(
      ...options.map((model) => {
        const option = document.createElement("option");
        option.value = model.id;
        option.textContent = model.label;
        option.title = model.description || "";
        return option;
      }),
    );
    select.dataset.options = encoded;
  }
  select.value = selected || "";
  // The default is available when creating a conversation. Once overridden,
  // select an explicit model so future turns and resumed sessions agree.
  select.options[0].disabled = select === ui["session-model"] && !!selected;
}

function renderModels() {
  const agent = ui.agent.value;
  const info = state.snapshot?.model_agents?.[agent];
  ui["model-field"].hidden = !info;
  ui["model-status"].hidden = true;
  ui["retry-models"].hidden = true;
  if (info && state.home) {
    const key = `${state.context?.window_id}:${agent}`;
    if (state.connected && state.context && !state.catalogs.has(key)) {
      const catalog = { loading: true, models: [] };
      state.catalogs.set(key, catalog);
      request("models", { agent })
        .then((result) => {
          catalog.models = result.models;
        })
        .catch((error) => {
          catalog.error = error.message;
        })
        .finally(() => {
          catalog.loading = false;
          renderModels();
        });
    }
    const catalog = state.catalogs.get(key);
    const selected = ui.model.dataset.agent === agent ? ui.model.value : "";
    ui.model.dataset.agent = agent;
    modelOptions(
      ui.model,
      catalog?.models || [],
      selected,
      info.default_model ? `Default (${info.default_model})` : "CLI default",
    );
    ui.model.disabled = !state.connected || !catalog || catalog.loading;
    ui["model-status"].textContent = catalog?.loading
      ? "Loading models..."
      : catalog?.error
        ? `Models unavailable: ${catalog.error}`
        : "";
    ui["model-status"].hidden = !ui["model-status"].textContent;
    ui["retry-models"].hidden = !catalog?.error;
    ui["retry-models"].disabled = !state.connected;
  }
  const conversation = state.conversation;
  ui["session-model-field"].hidden = !conversation?.structured;
  if (conversation?.structured) {
    modelOptions(
      ui["session-model"],
      conversation.models || [],
      conversation.model,
      "CLI default",
    );
    ui["session-model"].disabled =
      !state.connected ||
      !conversation.can_set_model ||
      state.busy.has("model");
  }
}

function renderSaved() {
  ui.saved.textContent = !state.connected
    ? "Offline · changes not yet saved"
    : state.dirty || state.saving
      ? "Saving..."
      : state.active
        ? "Saved"
        : "";
}

// Returns whether the list changed.
function renderRecent(conversations) {
  const encoded = JSON.stringify(conversations);
  if (ui.recent.dataset.contents === encoded) return false;
  ui.recent.dataset.contents = encoded;
  ui.recent.replaceChildren();
  if (!conversations.length) {
    const empty = document.createElement("p");
    empty.className = "muted";
    empty.textContent = "Your conversations will appear here.";
    ui.recent.append(empty);
  }
  for (const conversation of conversations) {
    const button = document.createElement("button");
    button.type = "button";
    button.className = "recent-item";
    const title = document.createElement("strong");
    title.textContent = conversation.title;
    const subtitle = document.createElement("small");
    subtitle.textContent = `${conversation.agent} · ${phases[conversation.phase]}${conversation.pending_questions ? ` · ${conversation.pending_questions} waiting` : ""}`;
    button.append(title, subtitle);
    button.addEventListener("click", () => attach(conversation.id));
    ui.recent.append(button);
  }
  return true;
}

async function attach(conversationId) {
  try {
    await flushView();
    await request("attach", { conversation_id: conversationId });
    state.home = false;
    notice();
    renderHeader();
  } catch (error) {
    notice(error.message);
  }
}

function applyWhatsappStatus(status) {
  // A QR rotation or a move between linked and unlinked must always show.
  const sameView =
    !!state.whatsapp &&
    whatsappLinked(state.whatsapp) &&
    whatsappLinked(status);
  state.whatsapp = status;
  if (whatsappLinked(status)) refreshWhatsappData();
  syncWhatsappPoll();
  if (sameView) renderWhatsappUnlessEditing();
  else renderWhatsapp();
}

// Background updates wait for the next poll tick while a field has focus.
function renderWhatsappUnlessEditing() {
  if (whatsappEditing()) state.waRenderPending = true;
  else renderWhatsapp();
}

// No event announces a newly seen chat, so the open panel polls for one.
function syncWhatsappPoll() {
  const linked = !!state.whatsapp && whatsappLinked(state.whatsapp);
  if (linked && !state.waPoll) {
    state.waPoll = setInterval(pollWhatsappChats, 5000);
  } else if (!linked && state.waPoll) {
    clearInterval(state.waPoll);
    state.waPoll = null;
  }
}

// Rendering replaces the panel, which would drop focus or close an open picker.
function whatsappEditing() {
  const active = document.activeElement;
  return (
    !!active &&
    ui["whatsapp-body"].contains(active) &&
    ["INPUT", "SELECT", "TEXTAREA"].includes(active.tagName)
  );
}

async function pollWhatsappChats() {
  if (
    document.hidden ||
    ui.welcome.hidden ||
    !state.connected ||
    state.waChatsLoading ||
    whatsappEditing()
  )
    return;
  state.waChatsLoading = true;
  try {
    const { chats } = await request("whatsapp_chats");
    if (whatsappEditing()) return;
    if (
      state.waRenderPending ||
      JSON.stringify(chats) !== JSON.stringify(state.waChats)
    ) {
      state.waChats = chats;
      renderWhatsapp();
    }
  } catch {
    // The next tick retries; a dropped socket has its own notice.
  } finally {
    state.waChatsLoading = false;
  }
}

// A reconnecting session is still linked: its chats and allowlist stay usable.
function whatsappLinked(status) {
  return status.state === "connected" || status.state === "reconnecting";
}

function refreshWhatsappData() {
  refreshWhatsappChats();
  refreshWhatsappAllow();
}

async function refreshWhatsappChats() {
  if (state.waChatsLoading || !state.connected) return;
  state.waChatsLoading = true;
  try {
    const result = await request("whatsapp_chats");
    state.waChats = result.chats;
  } catch (error) {
    notice(error.message);
  } finally {
    state.waChatsLoading = false;
  }
  renderWhatsappUnlessEditing();
}

async function refreshWhatsappAllow() {
  if (state.waAllowLoading || !state.connected) return;
  state.waAllowLoading = true;
  try {
    const result = await request("whatsapp_allowlist");
    state.waAllow = result.allow;
  } catch (error) {
    notice(error.message);
  } finally {
    state.waAllowLoading = false;
  }
  renderWhatsappUnlessEditing();
}

function renderWhatsapp() {
  state.waRenderPending = false;
  clearInterval(state.waTimer);
  state.waTimer = null;
  const body = ui["whatsapp-body"];
  body.replaceChildren();
  const status = state.whatsapp;
  if (!status) {
    ui.whatsapp.hidden = true;
    return;
  }
  ui.whatsapp.hidden = false;
  if (status.state === "disabled") {
    const note = document.createElement("p");
    note.className = "muted";
    note.textContent =
      "The WhatsApp bridge is disabled. Set enabled = true under [whatsapp] in mobile-chat.toml and restart Chan.";
    body.append(note);
    return;
  }
  if (status.state === "locked") {
    const note = document.createElement("p");
    note.className = "muted";
    note.textContent =
      "Another Chan home on this machine holds the WhatsApp bridge lock.";
    body.append(note);
    return;
  }
  if (status.settings_error) body.append(settingsWarning(status.settings_error));
  if (whatsappLinked(status)) renderWhatsappConnected(body, status);
  else renderWhatsappPairing(body, status);
}

// For either bridge.
function settingsWarning(error) {
  const warning = document.createElement("p");
  warning.className = "wa-warning";
  warning.textContent = `The bridge cannot use its settings.json, so it refuses commands and saves and sends nothing until you fix it: ${activityText(error)}`;
  return warning;
}

function renderWhatsappPairing(body, status) {
  const offline = !state.connected;
  if (status.error) {
    const error = document.createElement("p");
    error.className = "wa-error";
    error.textContent = status.error;
    body.append(error);
  }
  const showQr =
    (status.state === "unpaired" || status.state === "pairing") &&
    typeof status.qr_svg === "string" &&
    status.qr_svg.includes("<svg");
  if (showQr) {
    const box = document.createElement("div");
    box.className = "wa-qr";
    // The SVG is generated by the extension server's own QR renderer.
    box.innerHTML = status.qr_svg;
    const countdown = document.createElement("p");
    countdown.className = "muted";
    countdown.id = "wa-countdown";
    const code = document.createElement("textarea");
    code.className = "wa-code";
    code.rows = 2;
    code.readOnly = true;
    code.value = status.qr_raw || "";
    const copy = document.createElement("button");
    copy.type = "button";
    copy.textContent = "Copy code";
    copy.addEventListener("click", () =>
      copyText(status.qr_raw || "", copy, "Copy code"),
    );
    const row = document.createElement("div");
    row.className = "wa-row";
    row.append(code, copy);
    body.append(box, countdown, row);
    if (typeof status.qr_expires_at === "number") {
      tickWhatsappCountdown(status.qr_expires_at);
      state.waTimer = setInterval(
        () => tickWhatsappCountdown(status.qr_expires_at),
        1000,
      );
    }
  } else if (status.state === "unlinked") {
    const unlinked = document.createElement("p");
    unlinked.className = "muted";
    unlinked.textContent = "Not linked. Press Regenerate to get a pairing code.";
    body.append(unlinked);
  } else if (!status.error) {
    const pending = document.createElement("p");
    pending.className = "muted";
    pending.textContent = "Generating pairing code...";
    body.append(pending);
  }
  if (typeof status.qr_deep_link === "string" && status.qr_deep_link) {
    const link = document.createElement("a");
    link.href = status.qr_deep_link;
    link.target = "_blank";
    link.rel = "noopener noreferrer";
    link.textContent = "Open in WhatsApp";
    body.append(link);
  }
  const regenerate = document.createElement("button");
  regenerate.type = "button";
  regenerate.textContent = "Regenerate";
  regenerate.disabled = offline || state.busy.has("whatsapp-pair");
  regenerate.addEventListener("click", () =>
    busy("whatsapp-pair", async () => {
      applyWhatsappStatus(await request("whatsapp_pair"));
    }),
  );
  body.append(regenerate);
}

function tickWhatsappCountdown(expiresAt) {
  const node = el("wa-countdown");
  if (!node) return;
  const left = Math.max(0, expiresAt - Math.floor(Date.now() / 1000));
  node.textContent =
    left > 0
      ? `Code refreshes in ${left}s`
      : "Code expired. Regenerate to keep pairing.";
}

function copyText(text, button, label) {
  const done = () => {
    button.textContent = "Copied";
    setTimeout(() => {
      button.textContent = label;
    }, 1500);
  };
  if (navigator.clipboard?.writeText)
    navigator.clipboard
      .writeText(text)
      .then(done, () => fallbackCopy(text, done));
  else fallbackCopy(text, done);
}

function fallbackCopy(text, done) {
  const focused = document.activeElement;
  const area = document.createElement("textarea");
  area.value = text;
  area.style.position = "fixed";
  area.style.opacity = "0";
  document.body.append(area);
  area.select();
  try {
    document.execCommand("copy");
    done();
  } catch {}
  area.remove();
  focused?.focus({ preventScroll: true });
}

function renderWhatsappConnected(body, status) {
  const offline = !state.connected;
  if (status.state === "reconnecting") {
    const note = document.createElement("p");
    note.className = "wa-warning";
    note.textContent = status.error
      ? `Reconnecting to WhatsApp (${status.error})...`
      : "Reconnecting to WhatsApp...";
    body.append(note);
  }
  if (status.inbound_dropped > 0) {
    const dropped = document.createElement("p");
    dropped.className = "wa-warning";
    dropped.textContent = `${status.inbound_dropped} recorded message(s) were dropped because routing fell behind.`;
    body.append(dropped);
  }
  const linked = document.createElement("p");
  const who = status.push_name
    ? `${status.push_name} (${status.jid})`
    : status.jid || "this account";
  linked.textContent = `Linked: ${who}`;
  const unlink = document.createElement("button");
  unlink.type = "button";
  unlink.className = "danger";
  unlink.textContent = "Unlink";
  unlink.disabled = offline || state.busy.has("whatsapp-unpair");
  unlink.addEventListener("click", () =>
    busy("whatsapp-unpair", async () => {
      state.waChats = null;
      state.waAllow = null;
      applyWhatsappStatus(await request("whatsapp_unpair"));
    }),
  );
  body.append(linked, unlink, whatsappChatsNode(), whatsappAllowNode());
}

function whatsappChatsNode() {
  const section = document.createElement("section");
  const subtitle = document.createElement("h3");
  subtitle.className = "wa-subtitle";
  subtitle.textContent = "Chats";
  section.append(subtitle);
  if (state.waChats === null) {
    const loading = document.createElement("p");
    loading.className = "muted";
    loading.textContent = "Loading chats...";
    section.append(loading);
    return section;
  }
  if (!state.waChats.length) {
    const empty = document.createElement("p");
    empty.className = "muted";
    empty.textContent = "Chats the bridge has seen will appear here.";
    section.append(empty);
    return section;
  }
  for (const chat of state.waChats) section.append(whatsappChatNode(chat));
  return section;
}

function whatsappChatNode(chat) {
  const offline = !state.connected;
  const row = document.createElement("div");
  row.className = "wa-chat";
  const head = document.createElement("div");
  head.className = "wa-chat-head";
  const name = document.createElement("strong");
  name.textContent = chat.name || chat.jid;
  const meta = document.createElement("small");
  const seen = chat.last_seen
    ? new Date(chat.last_seen * 1000).toLocaleDateString()
    : "never seen";
  meta.textContent = `${chat.kind || "chat"} · last seen ${seen}`;
  head.append(name, meta);
  const controls = document.createElement("div");
  controls.className = "wa-chat-controls";
  const record = document.createElement("button");
  record.type = "button";
  record.textContent = "Record";
  record.setAttribute("aria-pressed", String(!!chat.record));
  record.disabled = offline || state.busy.has(`wa-record-${chat.jid}`);
  record.addEventListener("click", () =>
    busy(`wa-record-${chat.jid}`, async () => {
      await request("whatsapp_set_chat", {
        jid: chat.jid,
        record: !chat.record,
      });
      await refreshWhatsappChats();
    }),
  );
  const select = document.createElement("select");
  select.setAttribute("aria-label", "Bound conversation");
  const unbound = document.createElement("option");
  unbound.value = "";
  unbound.textContent = "Not bound";
  select.append(unbound);
  const conversations = state.snapshot?.conversations || [];
  for (const conversation of conversations) {
    const option = document.createElement("option");
    option.value = conversation.id;
    option.textContent = conversation.title;
    select.append(option);
  }
  if (
    chat.conversation &&
    !conversations.some((conversation) => conversation.id === chat.conversation)
  ) {
    const foreign = document.createElement("option");
    foreign.value = chat.conversation;
    foreign.textContent = `Unknown (${chat.conversation})`;
    select.append(foreign);
  }
  select.value = chat.conversation || "";
  select.disabled = offline || state.busy.has(`wa-bind-${chat.jid}`);
  select.addEventListener("change", () =>
    busy(`wa-bind-${chat.jid}`, async () => {
      await request("whatsapp_set_chat", {
        jid: chat.jid,
        conversation_id: select.value,
      });
      await refreshWhatsappChats();
    }),
  );
  controls.append(record, select);
  row.append(head, controls);
  if (chat.conversation && chat.jid.endsWith("@g.us")) {
    const warning = document.createElement("p");
    warning.className = "wa-warning";
    warning.textContent =
      "Group chat: everything the agent says in this conversation goes to the whole group.";
    row.append(warning);
  }
  if (chat.unresolved_lid) {
    const unresolved = document.createElement("p");
    unresolved.className = "wa-warning";
    const lid = activityText(chat.unresolved_lid);
    unresolved.textContent = chat.identity_changed
      ? `Identity changed: sender ${lid} does not match the identity pinned for its number, so its commands are ignored. If you know who this is, use Trust this sender.`
      : chat.record
        ? `Unresolved LID sender ${lid}: no live message has stated a phone number for it, so the allowlist cannot match it and its commands are ignored. If you know who this is, use Trust this sender.`
        : `Unresolved LID sender ${lid}: the allowlist cannot match it until a live message in a recorded chat states its number, or you use Trust this sender.`;
    row.append(
      unresolved,
      whatsappTrustNode(
        `chat:${chat.jid}:${chat.unresolved_lid}`,
        chat.unresolved_lid,
        chat.sender_name,
        renderWhatsapp,
      ),
    );
  }
  return row;
}

// Accepting a sender is the operator's call. The number is typed here and is
// never filled in from anything the sender controls, and the push name is shown
// only as an unverified hint.
function whatsappTrustNode(key, lid, pushName, rerender) {
  const box = document.createElement("div");
  box.className = "wa-trust";
  const trust = state.waTrust.get(key);
  const update = (next) => {
    state.waTrust.delete(key);
    if (next) state.waTrust.set(key, next);
    while (state.waTrust.size > 64)
      state.waTrust.delete(state.waTrust.keys().next().value);
    rerender();
  };
  const button = (label, action, className = "") => {
    const node = document.createElement("button");
    node.type = "button";
    node.textContent = label;
    node.className = className;
    node.disabled = !state.connected || state.busy.has(`wa-trust-${lid}`);
    node.addEventListener("click", action);
    return node;
  };
  const line = (text, className = "muted") => {
    const node = document.createElement("p");
    node.className = className;
    node.textContent = text;
    return node;
  };
  if (!trust) {
    box.append(
      button("Trust this sender", () => update({ step: "enter", number: "" })),
    );
    return box;
  }
  if (trust.step === "done") {
    box.append(
      line(`Trusted: ${activityText(lid)} is pinned to +${trust.number}.`),
    );
    if (trust.warning) box.append(line(trust.warning, "wa-warning"));
    return box;
  }
  box.append(
    line(`LID: ${activityText(lid)}`, "wa-trust-lid"),
    line(
      pushName
        ? `Push name (unverified, set by the sender): ${activityText(pushName)}`
        : "No push name.",
    ),
  );
  if (trust.step === "confirm") {
    box.append(
      line(
        `Allow +${trust.number.replace(/^\+/, "")} to drive agents from this LID? Check the number with the person first. This replaces any identity pinned for that number.`,
      ),
    );
    const actions = document.createElement("div");
    actions.className = "wa-trust-actions";
    actions.append(
      button(
        "Confirm",
        () =>
          busy(`wa-trust-${lid}`, async () => {
            const result = await request("whatsapp_trust_sender", {
              lid,
              number: trust.number,
            });
            state.waAllow = result.allow;
            update({
              step: "done",
              number: result.number,
              warning: result.warning,
            });
            if (result.warning) notice(result.warning);
            await refreshWhatsappChats();
          }),
        "primary",
      ),
      button("Back", () => update({ ...trust, step: "enter" })),
    );
    box.append(actions);
    return box;
  }
  const form = document.createElement("form");
  form.className = "wa-allow-form";
  const input = document.createElement("input");
  input.type = "tel";
  input.inputMode = "tel";
  input.autocomplete = "off";
  input.placeholder = "Number you verified, e.g. +44 7700 900123";
  input.setAttribute("aria-label", "Phone number for this sender");
  input.value = trust.number;
  input.addEventListener("input", () => {
    trust.number = input.value;
  });
  const review = document.createElement("button");
  review.type = "submit";
  review.textContent = "Review";
  form.append(input, review);
  form.addEventListener("submit", (event) => {
    event.preventDefault();
    const number = trust.number.replace(/[\s().-]/g, "");
    if (!/^\+?[1-9][0-9]{6,14}$/.test(number)) {
      update({ ...trust, error: "Enter the full international number." });
      return;
    }
    update({ step: "confirm", number });
  });
  box.append(form);
  if (trust.error) box.append(line(trust.error, "wa-warning"));
  box.append(button("Cancel", () => update(null)));
  return box;
}

function whatsappAllowNode() {
  const offline = !state.connected;
  const section = document.createElement("section");
  const subtitle = document.createElement("h3");
  subtitle.className = "wa-subtitle";
  subtitle.textContent = "Allowlist";
  const hint = document.createElement("p");
  hint.className = "muted";
  hint.textContent =
    "Allowed numbers can drive the bound agent with /agent. Each is pinned to the first WhatsApp identity seen for it. If a number moves to a new account, remove it and add it again to accept the new one.";
  section.append(subtitle, hint);
  const list = document.createElement("div");
  if (state.waAllow === null) {
    const loading = document.createElement("p");
    loading.className = "muted";
    loading.textContent = "Loading allowlist...";
    list.append(loading);
  } else if (!state.waAllow.length) {
    const empty = document.createElement("p");
    empty.className = "muted";
    empty.textContent = "No numbers allowed.";
    list.append(empty);
  } else {
    for (const number of state.waAllow) {
      const row = document.createElement("div");
      row.className = "wa-allow-row";
      const label = document.createElement("span");
      label.textContent = `+${number}`;
      const remove = document.createElement("button");
      remove.type = "button";
      remove.textContent = "Remove";
      remove.disabled = offline || state.busy.has(`wa-allow-${number}`);
      remove.addEventListener("click", () =>
        busy(`wa-allow-${number}`, async () => {
          const result = await request("whatsapp_allow", {
            number,
            allow: false,
          });
          state.waAllow = result.allow;
          renderWhatsapp();
        }),
      );
      row.append(label, remove);
      list.append(row);
    }
  }
  section.append(list);
  const form = document.createElement("form");
  form.className = "wa-allow-form";
  const input = document.createElement("input");
  input.id = "wa-number";
  input.type = "tel";
  input.inputMode = "tel";
  input.autocomplete = "off";
  input.placeholder = "Phone number, e.g. +44 7700 900123";
  input.value = state.waNumber;
  input.addEventListener("input", () => {
    state.waNumber = input.value;
  });
  const allow = document.createElement("button");
  allow.type = "submit";
  allow.className = "primary";
  allow.textContent = "Allow";
  allow.disabled = offline || state.busy.has("wa-allow-add");
  form.append(input, allow);
  form.addEventListener("submit", (event) => {
    event.preventDefault();
    if (!state.waNumber.replace(/\D/g, "")) return;
    busy("wa-allow-add", async () => {
      const result = await request("whatsapp_allow", {
        number: state.waNumber,
        allow: true,
      });
      state.waAllow = result.allow;
      state.waNumber = "";
      renderWhatsapp();
    });
  });
  section.append(form);
  return section;
}

// The Activity view. Everything in an event is chosen by whoever sent the
// message, so it reaches the page through textContent only, after making
// controls and bidi overrides visible. Only the open chat keeps its messages:
// every other chat is a one-line summary, so a phone stays usable with the
// whole record busy, and opening a chat asks the server for its history.
const ACTIVITY_MAX_ROWS = 500;
const ACTIVITY_MAX_BYTES = 4 * 1024 * 1024;
const ACTIVITY_MAX_CHATS = 256;
const ACTIVITY_MAX_HELD = 256;
const ACTIVITY_PREVIEW_BYTES = 120;
const ACTIVITY_LABELS = {
  ignored: ["not recorded", ""],
  logged: ["logged", "good"],
  sender_denied: ["sender denied", "bad"],
  unresolved_lid: ["unresolved LID", "bad"],
  sender_unverified: ["sender unverified", "bad"],
  identity_changed: ["identity changed", "bad"],
  not_command: ["not a command", ""],
  stale: ["stale", "bad"],
  future_dated: ["future-dated", "bad"],
  duplicate: ["duplicate", ""],
  unbound: ["unbound", "bad"],
  no_agent: ["no agent", "bad"],
  dispatched: ["dispatched", "good"],
  answered: ["answered", "good"],
  cancelled: ["cancelled", "good"],
  nothing_to_cancel: ["nothing to cancel", ""],
  not_answered: ["not answered: unclear or settled question", "bad"],
  settings_unreadable: ["refused: settings unreadable", "bad"],
  status_replied: ["status replied", "good"],
  queue_dropped: ["dropped: queue full", "bad"],
  failed: ["failed", "bad"],
  forwarded: ["forwarded", "good"],
  retrying: ["retrying", "bad"],
  waiting: ["waiting for connection", "bad"],
  skipped: ["skipped", "bad"],
  unblocked: ["unblocked", ""],
  auto_reply: ["auto-reply", ""],
};
// Unicode's Cf, line and paragraph separators, other default-ignorable code
// points, and blank letters. Emoji need variation selectors and the joiners
// U+200C and U+200D, which are outside this table, and tag characters, which
// pass only as one of the flags in ACTIVITY_TAG_FLAGS. The CLI keeps the same table in watch.rs,
// and the panel test holds them equal.
const ACTIVITY_HIDDEN = [
  [0x00ad, 0x00ad],
  [0x034f, 0x034f],
  [0x0600, 0x0605],
  [0x061c, 0x061c],
  [0x06dd, 0x06dd],
  [0x070f, 0x070f],
  [0x0890, 0x0891],
  [0x08e2, 0x08e2],
  [0x115f, 0x1160],
  [0x17b4, 0x17b5],
  [0x180b, 0x180f],
  [0x200b, 0x200b],
  [0x200e, 0x200f],
  [0x2028, 0x202e],
  [0x2060, 0x206f],
  [0x2800, 0x2800],
  [0x3164, 0x3164],
  [0xfeff, 0xfeff],
  [0xffa0, 0xffa0],
  [0xfff0, 0xfffb],
  [0x110bd, 0x110bd],
  [0x110cd, 0x110cd],
  [0x13430, 0x1343f],
  [0x1bca0, 0x1bca3],
  [0x1d173, 0x1d17a],
  [0xe0000, 0xe0fff],
  [0xf0000, 0x10ffff],
];

const ACTIVITY_TAG_FLAGS = ["gbeng", "gbsct", "gbwls"];

function activityHidden(code) {
  if (code < 0x7f) return code < 0x20 && code !== 0x09 && code !== 0x0a;
  if (code <= 0x9f) return true;
  let low = 0;
  let high = ACTIVITY_HIDDEN.length - 1;
  while (low <= high) {
    const middle = (low + high) >> 1;
    const [start, end] = ACTIVITY_HIDDEN[middle];
    if (code < start) high = middle - 1;
    else if (code > end) low = middle + 1;
    else return true;
  }
  return false;
}

// The UTF-16 length of the flag tags at `start`, through their terminator; 0
// unless they spell one of the subdivision flags Unicode recommends. Tags spell
// ASCII invisibly, so any looser rule lets a run of flags carry hidden text. A
// sequence cut off by truncation has no terminator, so its tags stay escaped.
function activityEmojiTags(text, start) {
  for (const flag of ACTIVITY_TAG_FLAGS) {
    let tags = "";
    for (const c of flag)
      tags += String.fromCodePoint(0xe0000 + c.codePointAt(0));
    tags += String.fromCodePoint(0xe007f);
    if (text.startsWith(tags, start)) return tags.length;
  }
  return 0;
}

function activityText(value) {
  const text = String(value ?? "");
  let out = "";
  for (let at = 0; at < text.length; ) {
    const code = text.codePointAt(at);
    const c = String.fromCodePoint(code);
    at += c.length;
    if (code === 0x1f3f4) {
      const tags = activityEmojiTags(text, at);
      out += c + text.slice(at, at + tags);
      at += tags;
    } else {
      out += activityHidden(code) ? `[U+${code.toString(16).toUpperCase()}]` : c;
    }
  }
  return out;
}

// At most the preview's bytes of UTF-8, on a character boundary.
function activityClip(value) {
  const text = String(value ?? "");
  if (text.length * 3 <= ACTIVITY_PREVIEW_BYTES) return text;
  let bytes = 0;
  let out = "";
  for (const c of text.slice(0, ACTIVITY_PREVIEW_BYTES + 1)) {
    const code = c.codePointAt(0);
    bytes += code < 0x80 ? 1 : code < 0x800 ? 2 : code < 0x10000 ? 3 : 4;
    if (bytes > ACTIVITY_PREVIEW_BYTES) break;
    out += c;
  }
  return out;
}

function activityBadge(label, tone = "") {
  const badge = document.createElement("span");
  badge.className = "wa-badge";
  if (tone) badge.dataset.tone = tone;
  badge.textContent = label;
  return badge;
}

function activityOutcomeBadge(outcome, detail) {
  const [label, tone] = ACTIVITY_LABELS[outcome] || [activityText(outcome), ""];
  const badge = activityBadge(label, tone);
  if (detail) badge.title = activityText(detail);
  return badge;
}

function activityTime(at) {
  return typeof at === "number" && at > 0
    ? new Date(at * 1000).toLocaleTimeString()
    : "";
}

function activityAvailable() {
  const status = state.whatsapp;
  return !!status && status.state !== "disabled" && status.state !== "locked";
}

// A feed exists only while someone is looking at it.
function syncWhatsappActivity() {
  const activity = state.waActivity;
  const container = ui["whatsapp-activity"];
  const available = activityAvailable();
  if (container.hidden === available) container.hidden = !available;
  if (available && !activity.nodes) buildActivity();
  const wanted =
    available &&
    activity.open &&
    state.connected &&
    !ui.welcome.hidden &&
    !document.hidden;
  if (wanted && !activity.subscribed && !activity.subscribing)
    subscribeActivity();
  else if (!wanted && activity.subscribed && state.connected) {
    activity.subscribed = false;
    activity.held = null;
    request("whatsapp_watch", { subscribe: false }).catch(() => {});
  }
}

async function subscribeActivity() {
  const activity = state.waActivity;
  activity.subscribing = true;
  activity.held = [];
  try {
    const overview = await request("whatsapp_watch", { subscribe: true });
    activity.subscribed = true;
    // After an extension restart the numbering begins anew.
    const resuming = activity.boot === overview.boot && activity.lastSeq > 0;
    if (activity.boot !== overview.boot) resetActivity();
    activity.boot = overview.boot;
    applyActivityOverview(overview);
    if (resuming) {
      await backfillActivity();
    } else {
      activity.lastSeq = Math.max(activity.lastSeq, overview.head_seq);
      releaseHeldActivity();
    }
    const system = await request("whatsapp_watch_backfill", { system: true });
    for (const event of system.events) addActivityEvent(activity.system, event);
    const current = activityCurrent();
    if (current) await loadActivityChat(current);
  } catch (error) {
    activity.held = null;
    // A closed socket resubscribes by itself when it reopens.
    if (state.connected) notice(error.message);
  } finally {
    activity.subscribing = false;
  }
  // A frame lost while subscribing is still waiting for its recovery.
  if (activity.subscribed && (activity.held || activity.recoverAgain))
    recoverActivity();
  scheduleActivityRender();
  syncWhatsappActivity();
}

function resetActivity() {
  const activity = state.waActivity;
  activity.chats = new Map();
  activity.system = newActivityChat("system");
  activity.lastSeq = 0;
  activity.countedThrough = 0;
  activity.gap = false;
  activity.messages = 0;
  activity.outcomes = {};
  activity.selected = null;
  activity.unseen = 0;
  if (activity.nodes) {
    activity.nodes.feed.replaceChildren();
    activity.nodes.list.replaceChildren();
  }
}

function applyActivityOverview(overview) {
  const activity = state.waActivity;
  activity.messages = overview.messages;
  activity.outcomes = { ...overview.outcomes };
  activity.countedThrough = overview.head_seq;
  const known = new Set(overview.chats.map((summary) => summary.jid));
  for (const jid of activity.chats.keys()) {
    if (!known.has(jid) && jid !== activity.selected) activity.chats.delete(jid);
  }
  for (const summary of overview.chats) {
    const chat = activityChat(summary.jid);
    chat.kind = summary.kind;
    chat.name = summary.name ?? chat.name;
    chat.preview = activityClip(summary.preview);
    chat.lastAt = summary.last_at;
    chat.lastSeq = Math.max(chat.lastSeq, summary.last_seq);
    chat.blocked = summary.blocked ?? null;
    chat.listDirty = true;
  }
}

function releaseHeldActivity() {
  const activity = state.waActivity;
  const held = activity.held || [];
  activity.held = null;
  for (const event of held) applyActivityEvent(event);
}

// Live frames wait while a backfill runs, so events apply in order. Returns
// whether the server no longer has everything after our position.
async function backfillActivity() {
  const activity = state.waActivity;
  activity.held ||= [];
  const after = activity.lastSeq;
  const result = await request("whatsapp_watch_backfill", { after });
  if (result.gap && after > 0) activity.gap = true;
  for (const event of result.events) applyActivityEvent(event);
  releaseHeldActivity();
  return !!result.gap;
}

async function recoverActivity() {
  const activity = state.waActivity;
  if (activity.recovering || activity.subscribing) {
    // What was lost may be newer than the backfill already out.
    activity.recoverAgain = true;
    return;
  }
  if (!activity.subscribed) return;
  activity.recovering = true;
  activity.recoverAgain = false;
  try {
    const gap = await backfillActivity();
    const current = activityCurrent();
    if (gap && current) await loadActivityChat(current);
  } catch {
    activity.held = null;
    if (state.connected) activity.gap = true;
  } finally {
    activity.recovering = false;
  }
  if (activity.recoverAgain) recoverActivity();
  scheduleActivityRender();
}

function receiveActivityEvent(event) {
  const activity = state.waActivity;
  if (!activity.subscribed && !activity.subscribing) return;
  if (activity.held) {
    activity.held.push(event);
    // Dropping the oldest leaves a jump, which the next frame recovers from.
    if (activity.held.length > ACTIVITY_MAX_HELD) activity.held.shift();
    return;
  }
  // The feed is contiguous, so a jump means frames were lost on the way.
  if (activity.lastSeq && event.seq > activity.lastSeq + 1) {
    activity.held = [event];
    recoverActivity();
    return;
  }
  applyActivityEvent(event);
  scheduleActivityRender();
}

function activityChat(jid) {
  const activity = state.waActivity;
  let chat = activity.chats.get(jid);
  if (chat) return chat;
  chat = newActivityChat(jid);
  activity.chats.set(jid, chat);
  if (activity.chats.size > ACTIVITY_MAX_CHATS) {
    let oldest = null;
    for (const other of activity.chats.values()) {
      if (other !== chat && (!oldest || other.lastSeq < oldest.lastSeq))
        oldest = other;
    }
    if (oldest) {
      activity.chats.delete(oldest.jid);
      if (activity.selected === oldest.jid) activity.selected = null;
    }
  }
  return chat;
}

function applyActivityEvent(event) {
  const activity = state.waActivity;
  activity.lastSeq = Math.max(activity.lastSeq, event.seq);
  if (event.seq > activity.countedThrough) {
    activity.countedThrough = event.seq;
    if (event.type === "message") activity.messages += 1;
    if (event.outcome)
      activity.outcomes[event.outcome] =
        (activity.outcomes[event.outcome] || 0) + 1;
  }
  if (event.type === "system") {
    if (event.event === "cleared") {
      const { lastSeq, countedThrough } = activity;
      resetActivity();
      activity.lastSeq = lastSeq;
      activity.countedThrough = countedThrough;
    }
    addActivityEvent(activity.system, event);
  } else if (typeof event.chat === "string") {
    const chat = activityChat(event.chat);
    if (event.seq >= chat.lastSeq) noteActivityChat(chat, event);
    if (chat === activityCurrent()) addActivityEvent(chat, event);
  }
}

function noteActivityChat(chat, event) {
  chat.lastAt = event.at;
  chat.lastSeq = event.seq;
  chat.listDirty = true;
  if (event.type === "message") {
    chat.kind = event.chat_kind || chat.kind;
    if (event.chat_name) chat.name = event.chat_name;
    chat.preview = activityClip(
      event.text || event.media?.caption || `[${event.kind || "message"}]`,
    );
  } else if (event.type === "outbound") {
    const entry = event.entry || "";
    if (event.outcome === "retrying")
      chat.blocked = { entry, attempts: event.attempt || 1, detail: event.detail };
    else if (event.outcome === "waiting")
      chat.blocked = {
        entry,
        attempts: chat.blocked?.entry === entry ? chat.blocked.attempts : 0,
        detail: event.detail,
      };
    else if (["forwarded", "skipped", "unblocked"].includes(event.outcome))
      chat.blocked = null;
  }
}

function activityWeight(event) {
  const media = event.media || {};
  let chars = 0;
  for (const value of [
    event.text,
    event.detail,
    event.id,
    event.sender,
    event.sender_alt,
    event.push_name,
    event.chat_name,
    event.entry,
    event.in_reply_to,
    media.caption,
    media.file_name,
    media.mime,
  ])
    chars += value?.length || 0;
  return 256 + chars * 2;
}

function insertActivityRow(chat, row) {
  let at = chat.rows.length;
  while (at > 0 && chat.rows[at - 1].key > row.key) at -= 1;
  chat.rows.splice(at, 0, row);
  chat.bySeq.set(row.key, row);
  return row;
}

// Rows are keyed by the seq of their message event: a sender chooses the
// message id, so two messages can share one.
function addActivityEvent(chat, event) {
  if (chat.seen.has(event.seq)) return;
  let row;
  if (event.type === "system") {
    row = insertActivityRow(chat, { key: event.seq, kind: "system", event });
  } else if (event.type === "message") {
    row =
      chat.bySeq.get(event.seq) ||
      insertActivityRow(chat, {
        key: event.seq,
        kind: "message",
        message: null,
        outcomes: [],
      });
    row.message = event;
  } else if (event.type === "outcome") {
    const key = event.message_seq ?? event.seq;
    row =
      chat.bySeq.get(key) ||
      insertActivityRow(chat, {
        key,
        kind: "message",
        message: null,
        outcomes: [],
      });
    row.outcomes.push(event);
    row.outcomes.sort((a, b) => a.seq - b.seq);
  } else if (event.type === "outbound") {
    const last = chat.rows.at(-1);
    const stuck = (outcome) => outcome === "retrying" || outcome === "waiting";
    if (
      stuck(event.outcome) &&
      last?.kind === "outbound" &&
      stuck(last.event.outcome) &&
      last.event.entry === event.entry
    ) {
      if (event.seq < last.event.seq) return;
      // One row for one stuck entry, however long the outage lasts.
      for (const seq of last.seqs) chat.seen.delete(seq);
      chat.bytes -= last.bytes;
      last.seqs = [];
      last.bytes = 0;
      last.event = event;
      row = last;
    } else {
      row = insertActivityRow(chat, {
        key: event.seq,
        kind: "outbound",
        event,
      });
    }
  } else {
    return;
  }
  const weight = activityWeight(event);
  chat.seen.add(event.seq);
  chat.bytes += weight;
  row.bytes = (row.bytes || 0) + weight;
  (row.seqs ||= []).push(event.seq);
  row.dirty = true;
  while (
    chat.rows.length > 1 &&
    (chat.rows.length > ACTIVITY_MAX_ROWS || chat.bytes > ACTIVITY_MAX_BYTES)
  ) {
    const old = chat.rows.shift();
    chat.bySeq.delete(old.key);
    chat.bytes -= old.bytes || 0;
    for (const seq of old.seqs || []) chat.seen.delete(seq);
  }
}

function dropActivityRows(chat) {
  chat.rows = [];
  chat.bySeq = new Map();
  chat.seen = new Set();
  chat.bytes = 0;
}

// Older events land above what is on screen, so the distance from the bottom
// is what stays put, unless this is the first look at the chat.
async function loadActivityChat(chat) {
  const activity = state.waActivity;
  if (chat === activity.system) return;
  let result;
  try {
    result = await request("whatsapp_watch_backfill", { chat: chat.jid });
  } catch {
    return;
  }
  if (chat !== activityCurrent()) return;
  const { feed } = activity.nodes;
  const first = !chat.rows.length;
  const fromBottom = feed.scrollHeight - feed.scrollTop;
  for (const event of result.events) addActivityEvent(chat, event);
  renderActivity();
  feed.scrollTop = first
    ? (chat.scroll ?? feed.scrollHeight)
    : feed.scrollHeight - fromBottom;
}

function scheduleActivityRender() {
  const activity = state.waActivity;
  if (activity.frame !== null) return;
  activity.frame = requestAnimationFrame(() => {
    activity.frame = null;
    renderActivity();
  });
}

// One set of nodes for the panel's lifetime: rebuilding would lose the scroll
// position of whatever is being read.
function buildActivity() {
  const activity = state.waActivity;
  const toggle = document.createElement("button");
  toggle.type = "button";
  toggle.className = "wa-activity-toggle";
  toggle.setAttribute("aria-expanded", "false");
  const title = document.createElement("span");
  title.textContent = "Activity";
  const action = document.createElement("small");
  toggle.append(title, action);
  const body = document.createElement("div");
  body.className = "wa-activity-body";
  body.hidden = true;
  const summary = document.createElement("div");
  summary.className = "wa-activity-state";
  summary.setAttribute("role", "status");
  const note = document.createElement("p");
  note.className = "wa-activity-note";
  note.hidden = true;
  const list = document.createElement("div");
  list.className = "wa-activity-list";
  const head = document.createElement("div");
  head.className = "wa-feed-head";
  head.hidden = true;
  const back = document.createElement("button");
  back.type = "button";
  back.textContent = "Chats";
  back.addEventListener("click", () => selectActivityChat(null));
  const heading = document.createElement("div");
  const name = document.createElement("strong");
  const jid = document.createElement("small");
  heading.append(name, jid);
  head.append(back, heading);
  const wrap = document.createElement("div");
  wrap.className = "wa-feed-wrap";
  wrap.hidden = true;
  const feed = document.createElement("div");
  feed.className = "wa-feed";
  feed.tabIndex = 0;
  feed.setAttribute("aria-label", "Chat activity");
  const more = document.createElement("button");
  more.type = "button";
  more.className = "wa-feed-new";
  more.hidden = true;
  more.addEventListener("click", () => {
    feed.scrollTop = feed.scrollHeight;
    activity.unseen = 0;
    more.hidden = true;
  });
  feed.addEventListener("scroll", () => {
    if (activityAtBottom(feed)) {
      activity.unseen = 0;
      more.hidden = true;
    }
  });
  wrap.append(feed, more);
  body.append(summary, note, list, head, wrap);
  toggle.addEventListener("click", () => {
    activity.open = !activity.open;
    syncWhatsappActivity();
    renderActivity();
  });
  ui["whatsapp-activity"].replaceChildren(toggle, body);
  activity.nodes = {
    toggle,
    action,
    body,
    summary,
    note,
    list,
    head,
    name,
    jid,
    wrap,
    feed,
    more,
    summaryKey: "",
    systemRow: activityListRow(activity.system),
  };
  activity.nodes.systemRow.button.addEventListener("click", () =>
    selectActivityChat("system"),
  );
  renderActivity();
}

function activityAtBottom(feed) {
  return feed.scrollHeight - feed.scrollTop - feed.clientHeight < 32;
}

function selectActivityChat(jid) {
  const activity = state.waActivity;
  const { feed, more } = activity.nodes;
  const current = activityCurrent();
  if (current) {
    current.scroll = activityAtBottom(feed) ? null : feed.scrollTop;
    if (current !== activity.system) dropActivityRows(current);
  }
  activity.selected = jid;
  activity.unseen = 0;
  more.hidden = true;
  feed.replaceChildren();
  renderActivity();
  const next = activityCurrent();
  if (!next) return;
  if (next === activity.system) feed.scrollTop = next.scroll ?? feed.scrollHeight;
  else loadActivityChat(next);
}

function activityCurrent() {
  const activity = state.waActivity;
  if (activity.selected === "system") return activity.system;
  return activity.selected ? activity.chats.get(activity.selected) : null;
}

function renderActivity() {
  const activity = state.waActivity;
  const nodes = activity.nodes;
  if (!nodes) return;
  nodes.toggle.setAttribute("aria-expanded", String(activity.open));
  nodes.action.textContent = activity.open ? "Hide" : "Show";
  nodes.body.hidden = !activity.open;
  if (!activity.open) return;
  renderActivitySummary();
  const current = activityCurrent();
  if (activity.selected && !current) {
    activity.selected = null;
    nodes.feed.replaceChildren();
  }
  nodes.list.hidden = !!current;
  nodes.head.hidden = !current;
  nodes.wrap.hidden = !current;
  if (current) renderActivityFeed(current);
  else renderActivityList();
}

function renderActivitySummary() {
  const activity = state.waActivity;
  const { nodes } = activity;
  const status = state.whatsapp;
  const stateName = activityText(status?.state || "unknown");
  const tone =
    stateName === "connected"
      ? "good"
      : stateName === "error" || stateName === "reconnecting"
        ? "bad"
        : "";
  const count = (...names) =>
    names.reduce((sum, name) => sum + (activity.outcomes[name] || 0), 0);
  let blocked = 0;
  for (const chat of activity.chats.values()) if (chat.blocked) blocked += 1;
  const dropped = status?.inbound_dropped || 0;
  const labels = [
    [stateName, tone],
    [`${activity.messages} seen`],
    [`${count("logged")} logged`],
    [`${count("dispatched", "answered", "cancelled")} run`],
    [`${count("forwarded")} forwarded`],
    [
      `${count("sender_denied", "unresolved_lid", "sender_unverified", "identity_changed")} denied`,
    ],
    [`${dropped} dropped`, dropped ? "bad" : ""],
  ];
  if (blocked) labels.push([`${blocked} blocked`, "bad"]);
  const notes = [];
  if (status?.error) notes.push(activityText(status.error));
  if (activity.gap)
    notes.push("Some earlier events are gone: the buffer moved past them.");
  const key = JSON.stringify([labels, notes]);
  if (key === nodes.summaryKey) return;
  nodes.summaryKey = key;
  nodes.summary.replaceChildren(
    ...labels.map(([label, badgeTone]) => activityBadge(label, badgeTone)),
  );
  nodes.note.textContent = notes.join(" ");
  nodes.note.hidden = !notes.length;
}

function activityListRow(chat) {
  const button = document.createElement("button");
  button.type = "button";
  button.className = "wa-activity-chat";
  const line = document.createElement("span");
  line.className = "wa-activity-line";
  const name = document.createElement("strong");
  const meta = document.createElement("small");
  line.append(name, meta);
  const preview = document.createElement("span");
  preview.className = "wa-activity-preview";
  const blocked = document.createElement("span");
  blocked.className = "wa-activity-preview";
  button.append(line, preview, blocked);
  if (chat.jid !== "system")
    button.addEventListener("click", () => selectActivityChat(chat.jid));
  return { button, name, meta, preview, blocked };
}

function fillActivityListRow(chat) {
  const row = chat.listNode;
  row.button.dataset.blocked = String(!!chat.blocked);
  row.name.textContent = activityText(chat.name || chat.jid);
  row.meta.textContent = `${activityText(chat.kind)} ${activityTime(chat.lastAt)}`;
  row.preview.textContent = activityText(chat.preview).replace(/\s+/g, " ");
  row.blocked.hidden = !chat.blocked;
  if (chat.blocked)
    row.blocked.replaceChildren(
      activityBadge(
        chat.blocked.attempts
          ? `blocked: ${chat.blocked.attempts} tries`
          : "blocked: waiting for connection",
        "bad",
      ),
    );
  chat.listDirty = false;
}

// Rows are updated in place and only when they changed: replacing one between
// press and release would swallow the tap on a busy feed.
function renderActivityList() {
  const activity = state.waActivity;
  const { list, systemRow } = activity.nodes;
  const focused = list.contains(document.activeElement)
    ? document.activeElement
    : null;
  const systemCount = activity.system.rows.length;
  const systemLabel = `${systemCount} event${systemCount === 1 ? "" : "s"}`;
  if (systemRow.meta.textContent !== systemLabel) {
    systemRow.name.textContent = "Connection";
    systemRow.meta.textContent = systemLabel;
    systemRow.preview.hidden = true;
    systemRow.blocked.hidden = true;
  }
  const chats = [...activity.chats.values()].sort(
    (a, b) => b.lastSeq - a.lastSeq,
  );
  const wanted = [systemRow.button];
  for (const chat of chats) {
    chat.listNode ||= activityListRow(chat);
    if (chat.listDirty) fillActivityListRow(chat);
    wanted.push(chat.listNode.button);
  }
  if (!chats.length) {
    activity.nodes.empty ||= Object.assign(document.createElement("p"), {
      className: "muted",
      textContent: "Messages the linked device sees will appear here.",
    });
    wanted.push(activity.nodes.empty);
  }
  const keep = new Set(wanted);
  for (const node of [...list.children]) if (!keep.has(node)) node.remove();
  let cursor = list.firstChild;
  for (const node of wanted) {
    if (node === cursor) cursor = cursor.nextSibling;
    else list.insertBefore(node, cursor);
  }
  if (focused && document.activeElement !== focused)
    focused.focus({ preventScroll: true });
}

function renderActivityFeed(chat) {
  const activity = state.waActivity;
  const { feed, more, name, jid } = activity.nodes;
  const system = chat === activity.system;
  name.textContent = system
    ? "Connection"
    : activityText(chat.name || chat.jid);
  jid.textContent = system
    ? "Connection and lifecycle events"
    : chat.blocked
      ? `Blocked on entry ${activityText(chat.blocked.entry)}: ${activityText(chat.blocked.detail || "retrying")}`
      : activityText(chat.jid);
  const follow = !feed.children.length || activityAtBottom(feed);
  const keep = new Set(chat.rows);
  let removed = 0;
  for (const node of [...feed.children]) {
    if (!keep.has(node._row)) {
      removed += node.offsetHeight;
      node.remove();
    }
  }
  if (removed && !follow) feed.scrollTop -= removed;
  let added = 0;
  let cursor = feed.firstElementChild;
  for (const row of chat.rows) {
    if (!row.node) {
      row.node = document.createElement("article");
      row.node._row = row;
      row.dirty = true;
    }
    if (row.dirty) {
      fillActivityRow(row);
      row.dirty = false;
    }
    if (row.node === cursor) {
      cursor = cursor.nextElementSibling;
    } else {
      if (row.node.parentNode !== feed) added += 1;
      feed.insertBefore(row.node, cursor);
    }
  }
  if (follow) {
    feed.scrollTop = feed.scrollHeight;
    activity.unseen = 0;
  } else if (added) {
    activity.unseen += added;
  }
  more.hidden = follow || !activity.unseen;
  more.textContent = `${activity.unseen} new`;
}

function activityMeta(...labels) {
  const meta = document.createElement("div");
  meta.className = "wa-feed-meta";
  labels.forEach((label, index) => {
    if (!label) return;
    const part = document.createElement(index === 0 ? "strong" : "span");
    part.textContent = label;
    meta.append(part);
  });
  return meta;
}

// The sender's clock is only worth showing when it disagrees with arrival.
function activitySentNote(message) {
  const skew = Math.abs((message.sent_at || 0) - (message.at || 0));
  return message.sent_at && skew > 60
    ? `sent ${new Date(message.sent_at * 1000).toLocaleString()}`
    : "";
}

function fillActivityRow(row) {
  const node = row.node;
  node.className = "wa-feed-row";
  node.dataset.kind = row.kind;
  const parts = [];
  if (row.kind === "system") {
    parts.push(
      activityMeta(activityText(row.event.event), activityTime(row.event.at)),
    );
    if (row.event.detail) parts.push(activityDetail(row.event.detail));
  } else if (row.kind === "outbound") {
    const event = row.event;
    parts.push(
      activityMeta(
        "Bridge",
        activityTime(event.at),
        event.entry && `entry ${activityText(event.entry)}`,
        event.in_reply_to_seq && `re #${event.in_reply_to_seq}`,
        event.in_reply_to && activityText(event.in_reply_to),
        event.attempt && `try ${event.attempt}`,
      ),
    );
    const badges = document.createElement("div");
    badges.className = "wa-feed-badges";
    badges.append(activityOutcomeBadge(event.outcome, event.detail));
    parts.push(badges);
    if (event.detail) parts.push(activityDetail(event.detail));
  } else {
    const message = row.message;
    node.dataset.mine = String(!!message?.from_me);
    if (message) {
      const named = !message.from_me && message.push_name;
      parts.push(
        activityMeta(
          message.from_me
            ? "You"
            : activityText(message.push_name || message.sender),
          named && activityText(message.sender),
          message.sender_alt && activityText(message.sender_alt),
          activityTime(message.at),
          activitySentNote(message),
          activityText(message.kind),
        ),
      );
    } else {
      parts.push(activityMeta("Message no longer held"));
    }
    if (message?.text) {
      const text = document.createElement("p");
      text.className = "wa-feed-text";
      text.textContent = activityText(message.text);
      parts.push(text);
    }
    if (message?.media) parts.push(activityMedia(message.media));
    const badges = document.createElement("div");
    badges.className = "wa-feed-badges";
    if (message?.truncated) badges.append(activityBadge("truncated"));
    for (const outcome of row.outcomes)
      badges.append(activityOutcomeBadge(outcome.outcome, outcome.detail));
    parts.push(badges);
    for (const outcome of row.outcomes) {
      if (!outcome.detail) continue;
      const detail = activityDetail(outcome.detail);
      if (outcome.outcome === "identity_changed") detail.dataset.tone = "bad";
      parts.push(detail);
    }
    const deniedLid =
      message &&
      row.outcomes.some((outcome) =>
        ["unresolved_lid", "identity_changed"].includes(outcome.outcome),
      ) &&
      activityDeniedLid(message);
    if (deniedLid)
      parts.push(
        whatsappTrustNode(
          `row:${row.key}`,
          deniedLid,
          message.push_name,
          () => {
            row.dirty = true;
            scheduleActivityRender();
          },
        ),
      );
  }
  node.replaceChildren(...parts);
}

// The LID a denied message came from, without its device.
function activityDeniedLid(message) {
  for (const jid of [message.sender, message.sender_alt]) {
    const match = /^([0-9]+)(?::[0-9]+)?@lid$/.exec(jid || "");
    if (match) return `${match[1]}@lid`;
  }
  return null;
}

function activityDetail(detail) {
  const node = document.createElement("div");
  node.className = "wa-feed-detail";
  node.textContent = activityText(detail);
  return node;
}

function activityMedia(media) {
  const node = document.createElement("div");
  node.className = "wa-feed-media";
  const facts = [media.kind, media.mime, media.file_name]
    .filter(Boolean)
    .map(activityText);
  if (typeof media.bytes === "number") facts.push(`${media.bytes} bytes`);
  node.textContent = `[${facts.join(", ")}]`;
  if (media.caption) node.textContent += ` ${activityText(media.caption)}`;
  return node;
}

// The Telegram panel. Names of people and groups are chosen by strangers, so
// they reach the page through textContent only, with invisible and
// direction-changing characters made visible.
//
// Rendering replaces the panel. Controls carry a key, and focus moves to the
// control with the same key afterwards, or a keyboard user would start over at
// the top of the page after every press.
function applyTelegramStatus(status) {
  state.telegram = status;
  // The server names the one link that works, so one replaced or cancelled
  // elsewhere, even while this page was offline, stops being shown.
  if (state.tgLink && state.tgLink.id !== status.enrollment_id) {
    state.tgLink = null;
    state.tgNote = status.enrollment_id
      ? "A newer link replaced this one."
      : "The link no longer works.";
  }
  if (!status.manageable) {
    state.tgUsers = null;
    state.tgChats = null;
  }
  renderTelegramUnlessEditing();
  refreshTelegram();
}

// People and chats, read again once if they change while being read.
async function refreshTelegram() {
  if (!state.connected || !state.telegram?.manageable) return;
  if (state.tgLoading) {
    state.tgReload = true;
    return;
  }
  state.tgLoading = true;
  try {
    do {
      state.tgReload = false;
      const [{ users }, { chats }] = await Promise.all([
        request("telegram_users"),
        request("telegram_chats"),
      ]);
      receiveTelegramUsers(users);
      state.tgChats = chats;
      const asked = chats.find(({ id }) => id === state.tgConfirm?.chat_id);
      // A confirmation is about the binding that was there when it was asked.
      if (!asked?.binding_id || asked.binding_id !== state.tgConfirm.seen)
        state.tgConfirm = null;
    } while (state.tgReload);
  } catch (error) {
    notice(error.message);
  } finally {
    state.tgLoading = false;
  }
  renderTelegramUnlessEditing();
}

// A new enrollment means the link was used, so it stops being shown.
function receiveTelegramUsers(users) {
  const key = (user) => `${user.id}:${user.added}`;
  const before = new Set((state.tgUsers || []).map(key));
  const joined = users.filter((user) => !before.has(key(user)));
  if (state.tgUsers && joined.length) {
    state.tgLink = null;
    state.tgNote = `Added ${activityText(joined[0].label)}.`;
  }
  state.tgUsers = users;
}

// Replacing an open picker would close it, so updates wait until it is left.
function telegramEditing() {
  const active = document.activeElement;
  return (
    !!active &&
    active.tagName === "SELECT" &&
    ui["telegram-body"].contains(active)
  );
}

function renderTelegramUnlessEditing() {
  if (telegramEditing()) state.tgRenderPending = true;
  else renderTelegram();
}

// Later than the event: leaving by clicking a button must not replace that
// button before the click lands.
function settleTelegram() {
  setTimeout(() => {
    if (state.tgRenderPending && !telegramEditing()) renderTelegram();
  }, 500);
}

function telegramText(tag, text, className = "") {
  const node = document.createElement(tag);
  node.className = className;
  node.textContent = text;
  return node;
}

function telegramFocus(key) {
  [...ui["telegram-body"].querySelectorAll("[data-key]")]
    .find((node) => node.dataset.key === key)
    ?.focus({ preventScroll: true });
}

// Not disabled while busy, which would drop its focus; busy() ignores repeats.
function telegramButton(key, label, action, className = "") {
  const button = telegramText("button", label, className);
  button.type = "button";
  button.dataset.key = key;
  button.disabled = !state.connected;
  button.addEventListener("click", () => busy(`tg-${key}`, action));
  return button;
}

// Without busy(), whose rendering would replace the button that says "Copied".
function telegramCopy(key, label, text) {
  const button = telegramText("button", label);
  button.type = "button";
  button.dataset.key = key;
  button.addEventListener("click", () => copyText(text, button, label));
  return button;
}

function renderTelegram() {
  state.tgRenderPending = false;
  clearInterval(state.tgTimer);
  state.tgTimer = null;
  if (state.tgLink && state.tgLink.until <= Date.now()) {
    state.tgLink = null;
    state.tgNote = "The link expired.";
  }
  const status = state.telegram;
  ui.telegram.hidden = !status;
  if (!status) return;
  const body = ui["telegram-body"];
  const active = document.activeElement;
  const focused = active && body.contains(active) ? active.dataset.key : null;
  const text = telegramState(status);
  // Unchanged text is left alone, or a screen reader would repeat it.
  if (ui["telegram-state"].textContent !== text)
    ui["telegram-state"].textContent = text;
  body.replaceChildren(...telegramContent(status));
  if (focused) {
    const controls = [...body.querySelectorAll("[data-key]")];
    const next =
      controls.find((node) => node.dataset.key === focused) ||
      controls.find((node) => node.dataset.key === "enroll") ||
      controls[0];
    next?.focus({ preventScroll: true });
  }
}

function telegramState(status) {
  switch (status.state) {
    case "disabled":
      return "The Telegram bridge is disabled. Set enabled = true under [telegram] in mobile-chat.toml and restart Chan.";
    case "locked":
      return "Another Chan home on this machine holds the Telegram bridge lock.";
    case "no_token":
      return "No bot yet.";
    case "connecting":
      return "Connecting to Telegram...";
    case "connected":
      return `Connected as @${activityText(status.username)}.`;
    case "stopped":
      return "The Telegram bridge has stopped.";
    case "error":
      return `${status.retrying ? "Telegram has a problem and is being retried" : "Telegram has stopped with an error"}: ${activityText(status.detail)}`;
    default:
      return `Telegram: ${activityText(status.state)}`;
  }
}

// Text in a status that the panel has no other place for. Showing it beats
// hiding a problem this version does not know about.
function telegramExtra(status) {
  const known = [
    "type",
    "state",
    "username",
    "bot_id",
    "previous_bot_id",
    "settings_error",
    "manageable",
    "enrollment_id",
    "token_file",
    "platform",
    "retrying",
  ];
  if (status.state === "error") known.push("detail");
  return Object.entries(status)
    .filter(
      ([key, value]) =>
        !known.includes(key) && value !== null && value !== false && value !== "",
    )
    .map(([key, value]) => {
      const text = typeof value === "string" ? value : JSON.stringify(value);
      const name = key.replaceAll("_", " ");
      return telegramText(
        "p",
        `${activityText(name)}: ${activityText(text)}`,
        "wa-warning",
      );
    });
}

function telegramContent(status) {
  const nodes = telegramExtra(status);
  if (status.state === "disabled" || status.state === "locked") return nodes;
  if (status.state === "no_token") return [...nodes, ...telegramSetup(status)];
  if (status.state === "error" && !status.retrying)
    nodes.push(
      telegramText(
        "p",
        "Restart Chan once it is fixed. If the token is wrong, get it from @BotFather again and replace it:",
        "muted",
      ),
      ...telegramStore(status),
    );
  if (status.settings_error) nodes.push(settingsWarning(status.settings_error));
  if (typeof status.previous_bot_id === "number") {
    const box = document.createElement("div");
    box.className = "tg-box";
    box.append(
      telegramText(
        "p",
        `This is a different bot. The people and chats below were set up with bot ${status.previous_bot_id} and now work with bot ${status.bot_id}. If you did not change the token, find out who did.`,
        "wa-warning",
      ),
      telegramButton("acknowledge", "I changed the bot", async () => {
        applyTelegramStatus(
          await request("telegram_acknowledge_bot", { bot_id: status.bot_id }),
        );
      }),
    );
    nodes.push(box);
  }
  nodes.push(
    telegramText(
      "p",
      "Chats with a bot are not end-to-end encrypted: Telegram can read them.",
      "muted",
    ),
  );
  if (status.manageable) nodes.push(telegramPeople(status), telegramChats(status));
  return nodes;
}

function telegramSetup(status) {
  const steps = document.createElement("ol");
  const create = document.createElement("li");
  create.textContent =
    "In Telegram, message @BotFather, send /newbot, and follow it to get a bot token. The token is a password for the bot.";
  const store = document.createElement("li");
  store.append(...telegramStore(status));
  const restart = document.createElement("li");
  restart.textContent = "Restart Chan.";
  steps.append(create, store, restart);
  const copy =
    status.platform === "windows"
      ? telegramCopy("copy-path", "Copy path", status.token_file)
      : telegramCopy(
          "copy-command",
          "Copy command",
          telegramTokenCommand(status.token_file),
        );
  return [steps, copy];
}

// How to store the token on the computer that runs Chan, which need not be
// like the one showing this page.
function telegramStore(status) {
  if (status.platform === "windows")
    return [
      telegramText(
        "span",
        "On the computer that runs Chan, save the token, and nothing else, in this file. Its name has no extension. Make sure that only your account can read it: on Windows the bridge does not check.",
      ),
      telegramText("code", status.token_file, "tg-command"),
    ];
  return [
    telegramText(
      "span",
      "On the computer that runs Chan, run this command and paste the token when asked. It stays off the screen and out of your shell history.",
    ),
    telegramText("code", telegramTokenCommand(status.token_file), "tg-command"),
  ];
}

// Removed first, because an existing file would keep its own mode.
function telegramTokenCommand(file) {
  const quoted = `'${String(file).replaceAll("'", "'\\''")}'`;
  return `bash -c 'umask 077; read -rsp "Bot token: " t && rm -f "$1" && printf "%s\\n" "$t" > "$1"' bash ${quoted}`;
}

function telegramPeople(status) {
  const section = document.createElement("section");
  section.append(
    telegramText("h3", "People", "wa-subtitle"),
    telegramText(
      "p",
      "These people can drive your agents through the bot. They chose their own names, so a name proves nothing.",
      "muted",
    ),
  );
  if (state.tgUsers === null) {
    section.append(telegramText("p", "Loading people...", "muted"));
  } else if (!state.tgUsers.length) {
    section.append(telegramText("p", "Nobody is allowed yet.", "muted"));
  } else {
    for (const user of state.tgUsers) section.append(telegramPerson(user));
  }
  if (state.tgLink) section.append(telegramLink(state.tgLink));
  else if (state.tgNote) section.append(telegramText("p", state.tgNote, "muted"));
  if (status.state === "connected")
    section.append(
      telegramButton(
        "enroll",
        state.tgLink ? "Make a new link" : "Add a person",
        async () => {
          const link = await request("telegram_enroll");
          state.tgNote = "";
          state.tgLink = {
            id: link.enrollment_id,
            url: link.url,
            until: Date.now() + link.expires_in * 1000,
          };
        },
        state.tgLink ? "" : "primary",
      ),
    );
  return section;
}

function telegramPerson(user) {
  const row = document.createElement("div");
  row.className = "wa-allow-row";
  const label = activityText(user.label) || "Unnamed";
  const who = telegramText("span", label, "tg-person");
  const added = new Date(user.added * 1000).toLocaleDateString();
  who.append(telegramText("small", `ID ${user.id} · added ${added}`));
  const remove = telegramButton(`remove-${user.id}`, "Remove", async () => {
    const result = await request("telegram_remove_user", { user_id: user.id });
    state.tgUsers = result.users;
    await refreshTelegram();
  });
  remove.setAttribute("aria-label", `Remove ${label}, ID ${user.id}`);
  row.append(who, remove);
  return row;
}

function telegramLink(link) {
  const box = document.createElement("div");
  box.className = "tg-box";
  const anchor = telegramText("a", link.url, "tg-link");
  anchor.href = link.url;
  anchor.target = "_blank";
  anchor.rel = "noopener noreferrer";
  anchor.dataset.key = "link";
  const countdown = telegramText("p", "", "muted");
  const tick = () => {
    const left = Math.max(0, Math.ceil((link.until - Date.now()) / 1000));
    const seconds = String(left % 60).padStart(2, "0");
    countdown.textContent = `Works once, for ${Math.floor(left / 60)}:${seconds} more.`;
    return left;
  };
  const actions = document.createElement("div");
  actions.className = "tg-actions";
  actions.append(
    telegramCopy("copy-link", "Copy link", link.url),
    telegramButton("cancel", "Cancel link", async () => {
      const { cancelled } = await request("telegram_cancel_enroll", {
        enrollment_id: link.id,
      });
      state.tgLink = null;
      state.tgNote = cancelled
        ? "The link was cancelled."
        : "The link had already stopped working.";
    }),
  );
  box.append(
    telegramText(
      "p",
      "Send this link to the person, or open it yourself on your phone, and press Start. Whoever does so first can drive your agents, so treat it as a password.",
    ),
    anchor,
    countdown,
    actions,
  );
  tick();
  state.tgTimer = setInterval(() => {
    if (tick() === 0) renderTelegramUnlessEditing();
  }, 1000);
  return box;
}

function telegramChats(status) {
  const section = document.createElement("section");
  section.append(telegramText("h3", "Chats", "wa-subtitle"));
  if (state.tgChats === null) {
    section.append(telegramText("p", "Loading chats...", "muted"));
    return section;
  }
  // The chat of someone who was removed can only be opened by adding them.
  const chats = state.tgChats.filter(
    (chat) =>
      chat.kind !== "dm" ||
      chat.enabled ||
      !state.tgUsers ||
      state.tgUsers.some((user) => user.id === chat.id),
  );
  const command = status.username
    ? `/agent@${activityText(status.username)}`
    : "/agent";
  section.append(
    telegramText(
      "p",
      `Add the bot to a group and send ${command} there to list it here. In a group only the people above can use it. Disabling a chat also disconnects it from its conversation.`,
      "muted",
    ),
  );
  for (const chat of chats) section.append(telegramChat(chat));
  return section;
}

function telegramChat(chat) {
  const group = chat.kind !== "dm";
  const title = activityText(chat.name) || (group ? "Group" : "Private chat");
  const row = document.createElement("div");
  row.className = "wa-chat";
  const head = document.createElement("div");
  head.className = "wa-chat-head";
  const last = chat.last_seen
    ? new Date(chat.last_seen * 1000).toLocaleDateString()
    : "never";
  head.append(
    telegramText("strong", title),
    telegramText(
      "small",
      `${group ? "Group" : "Private chat"} · ID ${chat.id} · last seen ${last}`,
    ),
  );
  const controls = document.createElement("div");
  controls.className = "wa-chat-controls";
  const enable = telegramButton(`enable-${chat.id}`, "Enable", async () => {
    await telegramChange(chat, "telegram_set_chat", { enabled: !chat.enabled });
  });
  enable.setAttribute("aria-pressed", String(!!chat.enabled));
  enable.setAttribute("aria-label", `Enable ${title}, ID ${chat.id}`);
  controls.append(enable, telegramBinding(chat, title));
  row.append(head, controls);
  if (chat.bound_elsewhere && state.tgConfirm?.chat_id === chat.id)
    row.append(telegramConfirm(chat, state.tgConfirm));
  if (group) {
    // Reported for groups that are not set up yet, where it helps to decide.
    const speaker = chat.allowed_speaker;
    if (speaker || !chat.enabled)
      row.append(
        telegramText(
          "p",
          speaker
            ? `Allowed person seen here: ${activityText(speaker.label) || "Unnamed"} (ID ${speaker.id}).`
            : "No allowed person seen here.",
          "muted",
        ),
      );
    row.append(
      telegramText(
        "p",
        "Anyone can add the bot to a group with a copied name. Check the ID before you enable or bind it. Everyone in a bound group sees what the agent says in that conversation.",
        "wa-warning",
      ),
    );
  }
  return row;
}

// Change a chat, asking first when that undoes another workspace's binding. The
// server refuses it without `take_over`, however old this page's list is.
async function telegramChange(chat, op, args = {}) {
  if (chat.bound_elsewhere && args.enabled !== true) {
    state.tgConfirm = { chat_id: chat.id, op, args, seen: chat.binding_id };
    renderTelegram();
    telegramFocus(`keep-${chat.id}`);
    return;
  }
  await request(op, { chat_id: chat.id, ...args });
  await refreshTelegram();
}

function telegramConfirm(chat, { op, args, seen }) {
  const box = document.createElement("div");
  box.className = "tg-box";
  const effect = {
    telegram_set_chat: "Disabling it disconnects it there.",
    telegram_unbind: "This disconnects it there.",
    telegram_bind: "This disconnects it there and connects it here.",
  }[op];
  const question = telegramText(
    "p",
    `This chat is connected to a conversation in another workspace. ${effect}`,
    "wa-warning",
  );
  question.id = `tg-confirm-${chat.id}`;
  const actions = document.createElement("div");
  actions.className = "tg-actions";
  const close = () => {
    state.tgConfirm = null;
    renderTelegram();
    telegramFocus(`enable-${chat.id}`);
  };
  const keep = telegramButton(`keep-${chat.id}`, "Keep it", async () => close());
  const take = telegramButton(`take-${chat.id}`, "Disconnect it there", async () => {
    close();
    await request(op, { chat_id: chat.id, ...args, take_over: seen });
    await refreshTelegram();
  });
  for (const button of [keep, take])
    button.setAttribute("aria-describedby", question.id);
  actions.append(keep, take);
  box.append(question, actions);
  return box;
}

function telegramBinding(chat, title) {
  const select = document.createElement("select");
  select.dataset.key = `bind-${chat.id}`;
  select.setAttribute("aria-label", `Conversation for ${title}, ID ${chat.id}`);
  const option = (value, label) => {
    const node = telegramText("option", label);
    node.value = value;
    select.append(node);
    return node;
  };
  option("", "Not bound");
  const conversations = state.snapshot?.conversations || [];
  for (const conversation of conversations)
    option(conversation.id, conversation.title);
  let current = chat.conversation || "";
  if (current && !conversations.some(({ id }) => id === current))
    option(current, `Unknown (${current})`);
  if (chat.bound_elsewhere) {
    current = "elsewhere";
    // Shown, but not something to choose.
    option(current, "Bound in another workspace").disabled = true;
  }
  select.value = current;
  select.disabled = !state.connected || !chat.enabled;
  select.addEventListener("change", () =>
    busy(`tg-bind-${chat.id}`, async () => {
      // busy() has replaced this picker by now, but it keeps its value.
      if (select.value)
        await telegramChange(chat, "telegram_bind", {
          conversation_id: select.value,
        });
      else await telegramChange(chat, "telegram_unbind");
    }),
  );
  return select;
}

function renderEntries() {
  let cursor = ui.messages.firstElementChild;
  for (const entry of state.entries.values()) {
    let node = document.getElementById(`message-${entry.id}`);
    if (!node) {
      node = document.createElement("article");
      node.id = `message-${entry.id}`;
      node.className = "entry";
      node.dataset.id = entry.id;
      node.dataset.role = entry.role;
      node.dataset.kind = entry.kind;
      const header = document.createElement("div");
      header.className = "entry-header";
      header.textContent =
        entry.role === "user" ? "You" : state.conversation.agent;
      const body = document.createElement("div");
      body.className = "message-body";
      // HTML is generated by the server's restricted Markdown renderer.
      body.innerHTML = entry.html;
      for (const link of body.querySelectorAll("a")) {
        link.target = "_blank";
        link.rel = "noopener noreferrer";
      }
      const delivery = document.createElement("p");
      delivery.className = "delivery";
      node.append(header, body, delivery);
      if (entry.question) addQuestion(node, entry);
    }
    const body = node.querySelector(".message-body");
    if (node._html !== entry.html) {
      body.innerHTML = entry.html;
      node._html = entry.html;
      for (const link of body.querySelectorAll("a")) {
        link.target = "_blank";
        link.rel = "noopener noreferrer";
      }
    }
    node.dataset.kind = entry.kind;
    const delivery = node.querySelector(".delivery");
    const labels = {
      saved: "Waiting to send",
      sending: "Sending",
      queued: "Queued",
      read: state.conversation.structured
        ? "Accepted by session"
        : "Read by agent",
      uncertain: "Delivery uncertain",
      failed: "Not delivered",
    };
    delivery.textContent = [labels[entry.delivery], entry.detail]
      .filter(Boolean)
      .join(" · ");
    delivery.dataset.state = entry.delivery || "";
    delivery.hidden = !delivery.textContent;
    if (entry.question) updateQuestion(node, entry);
    if (node !== cursor) ui.messages.insertBefore(node, cursor);
    cursor = node.nextElementSibling;
  }
  ui.older.hidden = !state.hasMore;
  ui.older.disabled = state.loading;
}

function addQuestion(node, entry) {
  const form = document.createElement("form");
  form.className = "question-form";
  if (entry.question.native?.approval) {
    for (const [label, allow] of [
      ["Approve once", true],
      ["Deny", false],
    ]) {
      const button = document.createElement("button");
      button.type = "button";
      button.textContent = label;
      button.addEventListener("click", () =>
        busy(entry.id, () =>
          request("approve", {
            conversation_id: state.active,
            question_id: entry.id,
            allow,
          }),
        ),
      );
      form.append(button);
    }
    const status = document.createElement("p");
    status.className = "question-state";
    node.append(form, status);
    return;
  }
  const options = document.createElement("div");
  options.className = "question-options";
  const label = document.createElement("label");
  label.htmlFor = `answer-${entry.id}`;
  label.textContent = entry.question.native?.multi_select
    ? "Your answer (choose one or more)"
    : "Your answer";
  const input = document.createElement("textarea");
  input.id = label.htmlFor;
  input.rows = 2;
  input.placeholder = "Choose above or write your answer";
  input.value = state.view.answers[entry.id] || "";
  for (const option of entry.question.options) {
    const button = document.createElement("button");
    button.type = "button";
    button.textContent = option;
    button.addEventListener("click", () => {
      if (entry.question.native?.multi_select) {
        const selected = input.value ? input.value.split(", ") : [];
        input.value = (
          selected.includes(option)
            ? selected.filter((value) => value !== option)
            : [...selected, option]
        ).join(", ");
      } else input.value = option;
      editAnswer(entry.id, input.value);
      updateQuestion(node, state.entries.get(entry.id));
    });
    options.append(button);
  }
  input.addEventListener("input", () => editAnswer(entry.id, input.value));
  const footer = document.createElement("div");
  footer.className = "question-footer";
  const cancel = document.createElement("button");
  cancel.type = "button";
  cancel.textContent = "Cancel question";
  cancel.addEventListener("click", () => answer(entry.id, true));
  const submit = document.createElement("button");
  submit.type = "submit";
  submit.className = "primary";
  submit.textContent = "Send answer";
  footer.append(cancel, submit);
  form.append(options, label, input, footer);
  form.addEventListener("submit", (event) => {
    event.preventDefault();
    answer(entry.id, false);
  });
  const status = document.createElement("p");
  status.className = "question-state";
  node.append(form, status);
}

function updateQuestion(node, entry) {
  if (!node) return;
  const pending = entry.question.status === "pending";
  node.querySelector(".question-form").hidden = !pending;
  node.querySelector(".question-state").textContent = {
    pending: entry.question.native?.approval
      ? "Waiting for your approval"
      : "Waiting for your answer",
    answered: "Answered",
    cancelled: "Cancelled",
    inactive: "Request no longer active",
  }[entry.question.status];
  const input = node.querySelector("textarea");
  if (input && document.activeElement !== input)
    input.value = state.view.answers[entry.id] || "";
  for (const button of node.querySelectorAll(".question-options button"))
    button.setAttribute(
      "aria-pressed",
      String(
        entry.question.native?.multi_select
          ? input.value.split(", ").includes(button.textContent)
          : button.textContent === input.value,
      ),
    );
  for (const control of node.querySelectorAll("button, textarea"))
    control.disabled = !state.connected || state.busy.has(entry.id);
}

function editAnswer(questionId, text) {
  state.view.answers[questionId] = text;
  state.dirty = true;
  scheduleSave();
}
async function answer(questionId, cancel) {
  const text = cancel
    ? "Question cancelled. Do not proceed with work that requires this answer."
    : state.view.answers[questionId] || "";
  if (!text.trim()) return;
  await busy(questionId, async () => {
    await request("answer", {
      conversation_id: state.active,
      question_id: questionId,
      text,
      cancel,
    });
    delete state.view.answers[questionId];
    state.dirty = true;
    scheduleSave();
  });
}

function capturePosition() {
  const scroller = ui.transcript;
  const atBottom =
    scroller.scrollHeight - scroller.scrollTop - scroller.clientHeight < 40;
  const top = scroller.getBoundingClientRect().top;
  const anchor = [...ui.messages.children].find(
    (node) => node.getBoundingClientRect().bottom > top,
  );
  return {
    at_bottom: atBottom,
    anchor: anchor?.dataset.id || null,
    offset: anchor ? anchor.getBoundingClientRect().top - top : 0,
  };
}
function applyPosition(position) {
  if (position.at_bottom) {
    ui.transcript.scrollTop = ui.transcript.scrollHeight;
    ui.latest.hidden = true;
  } else if (position.anchor) {
    const node = document.getElementById(`message-${position.anchor}`);
    if (node)
      ui.transcript.scrollTop +=
        node.getBoundingClientRect().top -
        ui.transcript.getBoundingClientRect().top -
        position.offset;
  }
}
async function restorePosition(position) {
  state.restoring = true;
  try {
    while (
      !position.at_bottom &&
      position.anchor &&
      !state.entries.has(position.anchor) &&
      state.hasMore &&
      !state.loading
    )
      await loadEarlier();
    requestAnimationFrame(() => {
      applyPosition(position);
      state.restoring = false;
    });
  } catch (error) {
    state.restoring = false;
    notice(error.message);
  }
}
async function loadEarlier() {
  if (state.loading || !state.hasMore || !state.entries.size) return;
  state.loading = true;
  try {
    const position = capturePosition();
    const before = state.entries.keys().next().value;
    const page = await request("history", {
      conversation_id: state.active,
      before,
    });
    state.entries = new Map([
      ...page.entries.map((entry) => [entry.id, entry]),
      ...state.entries,
    ]);
    state.hasMore = page.has_more;
    renderEntries();
    applyPosition(position);
  } finally {
    state.loading = false;
    ui.older.disabled = false;
  }
}

function scheduleSave() {
  renderSaved();
  clearTimeout(state.saveTimer);
  state.saveTimer = setTimeout(() => {
    saveView().catch((error) => notice(error.message));
  }, 300);
}
async function saveView() {
  if (!state.dirty || state.saving || !state.active || !state.connected) return;
  state.saving = true;
  const view = structuredClone(state.view);
  const encoded = JSON.stringify(view);
  const conversationId = state.active;
  try {
    const result = await request("save_view", {
      conversation_id: conversationId,
      revision: state.viewRevision,
      view,
    });
    if (state.active === conversationId) {
      state.viewRevision = Math.max(state.viewRevision, result.view_revision);
      if (JSON.stringify(state.view) === encoded) state.dirty = false;
    }
  } finally {
    state.saving = false;
    renderSaved();
  }
  if (state.dirty) scheduleSave();
}
async function busy(key, action) {
  if (state.busy.has(key)) return;
  state.busy.add(key);
  renderHeader();
  renderWhatsapp();
  renderTelegram();
  if (state.conversation) renderEntries();
  try {
    notice();
    await action();
  } catch (error) {
    notice(error.message);
  } finally {
    state.busy.delete(key);
    renderHeader();
    renderWhatsapp();
    renderTelegram();
    if (state.conversation) renderEntries();
  }
}

async function flushView() {
  if (!state.dirty && !state.saving) return;
  await saveView();
  if (state.dirty || state.saving)
    throw new Error(
      "Wait for your draft to save before opening another conversation.",
    );
}

document.addEventListener("visibilitychange", syncWhatsappActivity);
ui["telegram-body"].addEventListener("focusout", settleTelegram);
ui.agent.addEventListener("change", renderModels);
ui["retry-models"].addEventListener("click", () => {
  state.catalogs.delete(`${state.context?.window_id}:${ui.agent.value}`);
  renderModels();
});
ui["session-model"].addEventListener("change", () => {
  const conversationId = state.active;
  const model = ui["session-model"].value;
  if (!model) return;
  busy("model", () =>
    request("set_model", { conversation_id: conversationId, model }),
  );
});

ui["create-form"].addEventListener("submit", (event) => {
  event.preventDefault();
  const text = ui["first-message"].value;
  if (!text.trim()) return;
  if (bytes(text) > MAX_BODY) {
    notice("Message is too long (maximum 64 KiB).");
    return;
  }
  busy("create", async () => {
    await flushView();
    const result = await request("create", {
      agent: ui.agent.value,
      text,
      model: state.snapshot?.model_agents?.[ui.agent.value]
        ? ui.model.value || null
        : null,
    });
    state.home = false;
    window.name = `mobile-chat:${result.conversation_id}`;
    if (ui["first-message"].value === text) ui["first-message"].value = "";
  });
});
ui.composer.addEventListener("submit", (event) => {
  event.preventDefault();
  const text = ui.text.value;
  if (!text.trim()) return;
  if (bytes(text) > MAX_BODY) {
    notice("Message is too long (maximum 64 KiB).");
    return;
  }
  busy("send", async () => {
    await request("send", { conversation_id: state.active, text });
    if (ui.text.value === text) {
      ui.text.value = "";
      state.view.draft = "";
      state.dirty = true;
      scheduleSave();
    }
  });
});
ui.text.addEventListener("input", () => {
  state.view.draft = ui.text.value;
  state.dirty = true;
  scheduleSave();
});
ui.text.addEventListener("keydown", (event) => {
  // Return composes on a phone. Desktop Ctrl/Cmd+Enter sends.
  if (
    event.key === "Enter" &&
    (event.ctrlKey || event.metaKey) &&
    !event.isComposing
  ) {
    event.preventDefault();
    ui.composer.requestSubmit();
  }
});
ui.home.addEventListener("click", () => {
  state.home = !state.home;
  renderHeader();
});
ui.another.addEventListener("click", () => {
  state.home = true;
  renderHeader();
  ui["first-message"].focus();
});
ui.peek.addEventListener("click", () =>
  busy("peek", async () => {
    const target = await request("peek", { conversation_id: state.active });
    window.parent.postMessage(
      { type: "chan:extension-focus-terminal:v1", ...target },
      "*",
    );
  }),
);
ui.stop.addEventListener("click", () =>
  busy("stop", async () => {
    ui.actions.open = false;
    await request("stop", { conversation_id: state.active });
  }),
);
ui.interrupt.addEventListener("click", () =>
  busy("interrupt", () => {
    ui.actions.open = false;
    return request("interrupt", { conversation_id: state.active });
  }),
);
ui.resume.addEventListener("click", () =>
  busy("resume", () => request("resume", { conversation_id: state.active })),
);
ui["connect-agent"].addEventListener("click", () =>
  busy("connect-agent", () =>
    request("connect_agent", { conversation_id: state.active }),
  ),
);
ui.older.addEventListener("click", () =>
  loadEarlier().catch((error) => notice(error.message)),
);
ui.latest.addEventListener("click", () => {
  applyPosition({ at_bottom: true });
});
ui.transcript.addEventListener(
  "scroll",
  () => {
    if (state.restoring || !state.active || state.home) return;
    const position = capturePosition();
    if (position.at_bottom) ui.latest.hidden = true;
    Object.assign(state.view, position);
    state.dirty = true;
    scheduleSave();
  },
  { passive: true },
);
window.addEventListener("pagehide", () => {
  saveView().catch(() => {});
});
document.addEventListener("visibilitychange", () => {
  if (document.hidden) saveView().catch(() => {});
});
window.addEventListener("message", (event) => {
  if (event.source !== window.parent) return;
  const message = event.data;
  if (!message || typeof message !== "object") return;
  if (message.type === HOST_SESSION && typeof message.self_id === "string") {
    state.context = {
      window_id: message.self_id,
      tab_id: message.tab_id || null,
      pane_id: message.pane_id || null,
    };
    renderHeader();
    if (state.connected) hello().catch((error) => notice(error.message));
  }
});
// Chan's keyboard relay. Chan advertises the shell chords it claims as key
// tokens under its layout-aware contract: the letter or punctuation symbol
// the layout types, the top-row digit by position, or a named key, each with
// exact modifiers. A keydown that resolves to one is relayed with its raw
// fields, and Chan resolves and checks it again before acting on it.
const HOST_KEYMAP = "chan:extension-host-keymap:v2";
const HOST_KEYDOWN = "chan:extension-keydown:v2";
const PUNCTUATION_KEYS = new Set(["`", "[", "]", ",", "=", "-", ".", ";", "/"]);
const SHIFTED_KEYS = new Map([
  ["~", "`"],
  ["{", "["],
  ["}", "]"],
  ["<", ","],
  ["+", "="],
  ["_", "-"],
  [">", "."],
  [":", ";"],
  ["?", "/"],
]);
const PUNCTUATION_CODES = new Map([
  ["Backquote", "`"],
  ["BracketLeft", "["],
  ["BracketRight", "]"],
  ["Comma", ","],
  ["Equal", "="],
  ["Minus", "-"],
  ["Period", "."],
  ["Semicolon", ";"],
  ["Slash", "/"],
]);
const MODIFIER_KEYS = new Set([
  "Shift",
  "Alt",
  "Control",
  "Meta",
  "AltGraph",
  "Unidentified",
]);
const MAC = /Mac OS X|Macintosh/.test(navigator.userAgent);
// A lone modifier, an IME composition, AltGr off macOS, and a dead key the
// Option fallback cannot place name no chord. A letter or supported symbol
// the layout typed always wins; only when Option left neither does the
// physical position decide.
function shortcutKey(event) {
  const key = event.key;
  if (!key || MODIFIER_KEYS.has(key) || event.isComposing || key === "Process")
    return null;
  if (!MAC && event.getModifierState("AltGraph")) return null;
  const token = (name, shifted = false, consumable = false) => ({
    key: name,
    shifted,
    consumable,
  });
  const digit = /^Digit([0-9])$/.exec(event.code);
  if (digit) return token(digit[1]);
  if (/^[a-z]$/i.test(key)) return token(key.toUpperCase());
  if (PUNCTUATION_KEYS.has(key)) return token(key, false, true);
  if (SHIFTED_KEYS.has(key)) return token(SHIFTED_KEYS.get(key), true);
  if (event.altKey) {
    const letter = /^Key([A-Z])$/.exec(event.code);
    const position = letter ? letter[1] : PUNCTUATION_CODES.get(event.code);
    if (position) return token(position);
  }
  if (key === "Dead") return null;
  return token(key.length === 1 ? key.toUpperCase() : key);
}
// The exact chord, or the same chord without a Shift that only typed a
// punctuation symbol.
function claimedByHost(event) {
  const resolved = shortcutKey(event);
  if (!resolved) return false;
  const matches = (key, shiftKey) =>
    key?.key === resolved.key &&
    key.ctrlKey === event.ctrlKey &&
    key.altKey === event.altKey &&
    key.metaKey === event.metaKey &&
    key.shiftKey === shiftKey;
  return (state.hostKeys ?? []).some(
    (key) =>
      matches(key, event.shiftKey || resolved.shifted) ||
      (event.shiftKey && resolved.consumable && matches(key, false)),
  );
}
window.addEventListener("message", (event) => {
  if (event.source !== window.parent) return;
  if (event.data?.type === HOST_KEYMAP && Array.isArray(event.data.keys))
    state.hostKeys = event.data.keys;
});
window.addEventListener("keydown", (event) => {
  if (event.defaultPrevented || !claimedByHost(event)) return;
  event.preventDefault();
  window.parent.postMessage(
    {
      type: HOST_KEYDOWN,
      key: event.key,
      code: event.code,
      ctrlKey: event.ctrlKey,
      altKey: event.altKey,
      metaKey: event.metaKey,
      shiftKey: event.shiftKey,
      repeat: event.repeat,
      isComposing: event.isComposing,
      altGraph: event.getModifierState("AltGraph"),
    },
    "*",
  );
});
// End of Chan's keyboard relay.
window.parent.postMessage({ type: HOST_READY }, "*");
connect();
