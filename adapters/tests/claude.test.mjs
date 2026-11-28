import test from "node:test";
import assert from "node:assert/strict";
import { createClaude } from "../claude.mjs";

const session_id = "fixture-session";
let uuids = 0;
const wrap = (frame) => ({
  ...frame,
  parent_tool_use_id: null,
  uuid: `uuid-${++uuids}`,
  session_id,
});
const usage = { input_tokens: 12, output_tokens: 1 };
const envelope = (id) => ({
  id,
  type: "message",
  role: "assistant",
  model: "claude-fixture",
  content: [],
  stop_reason: null,
  stop_sequence: null,
  usage,
});
const event = (value, extra = {}) =>
  wrap({ type: "stream_event", event: value, ...extra });
const assistant = (id, block) =>
  wrap({ type: "assistant", message: { ...envelope(id), content: [block] } });

function opening(block) {
  switch (block.type) {
    case "text":
      return { type: "text", text: "" };
    case "thinking":
      return { type: "thinking", thinking: "", signature: "" };
    case "tool_use":
      return { ...block, input: {} };
    default:
      return block;
  }
}

function deltas(block) {
  const halves = (text) => [
    text.slice(0, text.length >> 1),
    text.slice(text.length >> 1),
  ];
  switch (block.type) {
    case "text":
      return halves(block.text).map((text) => ({ type: "text_delta", text }));
    case "thinking":
      return [
        ...halves(block.thinking).map((thinking) => ({
          type: "thinking_delta",
          thinking,
        })),
        { type: "signature_delta", signature: block.signature },
      ];
    case "tool_use":
      return [
        { type: "input_json_delta", partial_json: JSON.stringify(block.input) },
      ];
    default:
      return [];
  }
}

// One streamed API response in the order the CLI writes it: each block's
// assistant message follows its deltas and precedes its content_block_stop.
function* response(id, blocks, { joined = false, stop = "end_turn" } = {}) {
  yield event(
    { type: "message_start", message: envelope(id) },
    joined ? { text_runs_joined: true } : {},
  );
  const run = [];
  for (const [index, block] of blocks.entries()) {
    yield event({
      type: "content_block_start",
      index,
      content_block: opening(block),
    });
    for (const delta of deltas(block))
      yield event({ type: "content_block_delta", index, delta });
    if (joined && block.type === "text") run.push(block.text);
    else yield assistant(id, block);
    yield event({ type: "content_block_stop", index });
  }
  if (run.length)
    yield assistant(id, { type: "text", text: run.join(""), citations: null });
  yield event({
    type: "message_delta",
    delta: { stop_reason: stop, stop_sequence: null },
    usage: { output_tokens: 40 },
  });
  yield event({ type: "message_stop" });
}

const toolResult = (tool_use_id) =>
  wrap({
    type: "user",
    message: {
      role: "user",
      content: [{ type: "tool_result", tool_use_id, content: "ok" }],
    },
  });

const result = (text) =>
  wrap({
    type: "result",
    subtype: "success",
    is_error: false,
    result: text,
    num_turns: 1,
    duration_ms: 10,
  });

const thinking = (text) => ({
  type: "thinking",
  thinking: text,
  signature: "c2lnbmF0dXJl",
});
const text = (value) => ({ type: "text", text: value });
const tool = (id) => ({
  type: "tool_use",
  id,
  name: "Read",
  input: { file_path: "/tmp/fixture.txt" },
});

function fakeSdk(turn) {
  return async () => ({
    query({ prompt }) {
      const frames = (async function* () {
        yield wrap({ type: "system", subtype: "init" });
        for await (const _ of prompt) yield* turn();
      })();
      return Object.assign(frames, {
        supportedCommands: async () => [],
        supportedModels: async () => [
          { value: "fixture", displayName: "Fixture", description: "" },
        ],
        setModel: async () => {},
        interrupt: async () => {},
        close() {},
      });
    },
  });
}

async function run(turn) {
  const events = [];
  const failures = [];
  const adapter = await createClaude(
    { cwd: process.cwd(), command: "claude" },
    (value) => events.push(value),
    (error) => failures.push(error),
    fakeSdk(turn),
  );
  try {
    await adapter.send({ message_id: "user-1", text: "question" });
    const deadline = Date.now() + 5000;
    while (!events.some((value) => value.type === "completed")) {
      if (failures.length) throw failures[0];
      if (Date.now() > deadline) throw new Error("Turn did not complete");
      await new Promise((resolve) => setTimeout(resolve, 5));
    }
  } finally {
    await adapter.close();
  }
  return events;
}

// Fold text events the way the host does: one entry per id, last write wins.
async function transcript(turn) {
  const events = await run(turn);
  const entries = new Map();
  for (const value of events) {
    if (value.type !== "text") continue;
    assert.equal(value.message_id, "user-1");
    entries.set(value.id, { kind: value.kind, text: value.text });
  }
  const replies = events.filter((value) => value.kind === "reply");
  assert.ok(new Set(replies.map((value) => value.id)).size <= 1);
  return [...entries.values()];
}

test("a thinking block before the answer leaves one reply", async () => {
  const answer = "The answer, streamed after a thinking block.";
  const entries = await transcript(function* () {
    yield* response("msg_think", [thinking("Consider it."), text(answer)]);
    yield result(answer);
  });
  assert.deepEqual(entries, [{ kind: "reply", text: answer }]);
});

test("redacted thinking does not shift the answer", async () => {
  const answer = "Answer after redacted thinking.";
  const entries = await transcript(function* () {
    yield* response("msg_redacted", [
      { type: "redacted_thinking", data: "EmwKAhgBEgy" },
      thinking("Visible."),
      text(answer),
    ]);
    yield result(answer);
  });
  assert.deepEqual(entries, [{ kind: "reply", text: answer }]);
});

test("each text block of one message keeps its own entry", async () => {
  const entries = await transcript(function* () {
    yield* response("msg_multi", [
      text("First paragraph."),
      text("Second paragraph."),
    ]);
    yield result("Second paragraph.");
  });
  assert.deepEqual(entries, [
    { kind: "progress", text: "First paragraph." },
    { kind: "reply", text: "Second paragraph." },
  ]);
});

test("text around a tool call in one message stays apart", async () => {
  const entries = await transcript(function* () {
    yield* response(
      "msg_mixed",
      [text("Checking the file."), tool("toolu_1"), text("Also this one.")],
      { stop: "tool_use" },
    );
    yield toolResult("toolu_1");
    yield* response("msg_final", [thinking("Done."), text("All good.")]);
    yield result("All good.");
  });
  assert.deepEqual(entries, [
    { kind: "progress", text: "Checking the file." },
    { kind: "progress", text: "Also this one." },
    { kind: "reply", text: "All good." },
  ]);
});

test("text before a tool call becomes progress, the next response replies", async () => {
  const entries = await transcript(function* () {
    yield* response("msg_tool", [text("Let me look."), tool("toolu_2")], {
      stop: "tool_use",
    });
    yield toolResult("toolu_2");
    yield* response("msg_after", [text("Found it.")]);
    yield result("Found it.");
  });
  assert.deepEqual(entries, [
    { kind: "progress", text: "Let me look." },
    { kind: "reply", text: "Found it." },
  ]);
});

test("a joined run of text blocks streams into its one entry", async () => {
  const entries = await transcript(function* () {
    yield* response(
      "msg_joined",
      [text("Cited part. "), text("More text.")],
      { joined: true },
    );
    yield result("Cited part. More text.");
  });
  assert.deepEqual(entries, [
    { kind: "reply", text: "Cited part. More text." },
  ]);
});

test("a replayed response restarts its blocks instead of appending", async () => {
  const entries = await transcript(function* () {
    yield event({ type: "message_start", message: envelope("msg_replay") });
    yield event({
      type: "content_block_start",
      index: 0,
      content_block: opening(text("")),
    });
    yield event({
      type: "content_block_delta",
      index: 0,
      delta: { type: "text_delta", text: "Partial" },
    });
    yield event({ type: "content_block_stop", index: 0 });
    yield event({ type: "message_stop" });
    yield* response("msg_replay", [text("Complete answer.")]);
    yield result("Complete answer.");
  });
  assert.deepEqual(entries, [{ kind: "reply", text: "Complete answer." }]);
});

test("a blank text block does not displace the reply", async () => {
  const entries = await transcript(function* () {
    yield* response("msg_blank", [text("Real answer."), text("\n\n")]);
    yield result("Real answer.");
  });
  assert.deepEqual(entries, [{ kind: "reply", text: "Real answer." }]);
});

test("an unstreamed response gets distinct entries per block", async () => {
  const entries = await transcript(function* () {
    yield assistant("msg_plain", text("One."));
    yield assistant("msg_plain", text("Two."));
    yield result("Two.");
  });
  assert.deepEqual(entries, [
    { kind: "progress", text: "One." },
    { kind: "reply", text: "Two." },
  ]);
});

const start = (index, block) =>
  event({ type: "content_block_start", index, content_block: opening(block) });
const delta = (index, value) =>
  event({
    type: "content_block_delta",
    index,
    delta: { type: "text_delta", text: value },
  });
const stop = (id, index) =>
  event({ type: "content_block_stop", index }, { api_message_id: id });
// The message_stop the CLI writes itself when it gives up on a response.
const abandoned = (id, from) =>
  event(
    { type: "message_stop" },
    {
      api_message_id: id,
      abandoned_blocks: { api_message_id: id, from_block_index: from },
    },
  );

test("an interrupt commits the open block once", async () => {
  const entries = await transcript(function* () {
    yield event({ type: "message_start", message: envelope("msg_int") });
    yield start(0, thinking(""));
    yield assistant("msg_int", thinking("Think."));
    yield stop("msg_int", 0);
    yield start(1, text(""));
    yield delta(1, "Partial ");
    yield delta(1, "answer");
    yield assistant("msg_int", text("Partial answer"));
    yield stop("msg_int", 1);
    yield abandoned("msg_int", 2);
    yield result("");
  });
  assert.deepEqual(entries, [{ kind: "reply", text: "Partial answer" }]);
});

test("an interrupt committed after its synthetic stop keeps one entry", async () => {
  const entries = await transcript(function* () {
    yield event({ type: "message_start", message: envelope("msg_int2") });
    yield start(0, text(""));
    yield delta(0, "Partial");
    yield stop("msg_int2", 0);
    yield event({ type: "message_stop" });
    yield assistant("msg_int2", text("Partial"));
    yield result("");
  });
  assert.deepEqual(entries, [{ kind: "reply", text: "Partial" }]);
});

test("a retry under a new id replaces the abandoned partial", async () => {
  const entries = await transcript(function* () {
    yield event({ type: "message_start", message: envelope("msg_try1") });
    yield start(0, thinking(""));
    yield assistant("msg_try1", thinking("Think."));
    yield stop("msg_try1", 0);
    yield start(1, text(""));
    yield delta(1, "The ans");
    yield stop("msg_try1", 1);
    yield abandoned("msg_try1", 1);
    yield* response("msg_try2", [
      thinking("Think."),
      text("The answer is 42."),
    ]);
    yield result("The answer is 42.");
  });
  assert.deepEqual(entries, [{ kind: "reply", text: "The answer is 42." }]);
});

test("a retry without abandoned_blocks still replaces the partial", async () => {
  const entries = await transcript(function* () {
    yield event({ type: "message_start", message: envelope("msg_cut") });
    yield start(0, text(""));
    yield delta(0, "The ans");
    yield* response("msg_again", [text("The answer is 42.")]);
    yield result("The answer is 42.");
  });
  assert.deepEqual(entries, [{ kind: "reply", text: "The answer is 42." }]);
});

test("the non-streaming fallback replaces the abandoned partial", async () => {
  const entries = await transcript(function* () {
    yield event({ type: "message_start", message: envelope("msg_s1") });
    yield start(0, text(""));
    yield delta(0, "The ans");
    yield stop("msg_s1", 0);
    yield abandoned("msg_s1", 0);
    yield assistant("msg_ns", text("The answer is 42."));
    yield result("The answer is 42.");
  });
  assert.deepEqual(entries, [{ kind: "reply", text: "The answer is 42." }]);
});

test("subagent text never takes an abandoned entry", async () => {
  const entries = await transcript(async function* () {
    yield event({ type: "message_start", message: envelope("msg_main") });
    yield start(0, text(""));
    yield delta(0, "The ans");
    // Let the partial reach the host so its entry comes first.
    await new Promise((resolve) => setTimeout(resolve, 150));
    yield stop("msg_main", 0);
    yield abandoned("msg_main", 0);
    yield {
      ...assistant("msg_sub", text("Subagent note.")),
      parent_tool_use_id: "toolu_task",
    };
    yield assistant("msg_ns", text("The answer is 42."));
    yield result("The answer is 42.");
  });
  assert.deepEqual(entries, [
    { kind: "reply", text: "The answer is 42." },
    { kind: "progress", text: "Subagent note." },
  ]);
});

test("an error result keeps abandoned text visible as progress", async () => {
  const entries = await transcript(function* () {
    yield event({ type: "message_start", message: envelope("msg_err") });
    yield start(0, text(""));
    yield delta(0, "The ans");
    yield stop("msg_err", 0);
    yield abandoned("msg_err", 0);
    yield wrap({
      type: "result",
      subtype: "error_during_execution",
      is_error: true,
      errors: ["API Error: 529 overloaded"],
      num_turns: 1,
      duration_ms: 10,
    });
  });
  assert.deepEqual(entries, [{ kind: "progress", text: "The ans" }]);
});

test("a joined run with an empty middle block stays one entry", async () => {
  const entries = await transcript(function* () {
    yield event(
      { type: "message_start", message: envelope("msg_j") },
      { text_runs_joined: true },
    );
    yield start(0, text(""));
    yield delta(0, "Alpha. ");
    yield stop("msg_j", 0);
    yield start(1, text(""));
    yield stop("msg_j", 1);
    yield start(2, text(""));
    yield delta(2, "Beta.");
    yield stop("msg_j", 2);
    yield assistant("msg_j", text("Alpha. Beta."));
    yield event({
      type: "message_delta",
      delta: { stop_reason: "end_turn", stop_sequence: null },
      usage: { output_tokens: 4 },
    });
    yield event({ type: "message_stop" });
    yield result("Alpha. Beta.");
  });
  assert.deepEqual(entries, [{ kind: "reply", text: "Alpha. Beta." }]);
});

test("a plugin block takes the closed partial, the retry gets its own", async () => {
  const entries = await transcript(function* () {
    yield event({ type: "message_start", message: envelope("msg_pl") });
    yield start(0, text(""));
    yield delta(0, "Draft");
    yield stop("msg_pl", 0);
    yield assistant("msg_pl", text("Plugin note."));
    yield abandoned("msg_pl", 0);
    yield* response("msg_pl2", [text("Final.")]);
    yield result("Final.");
  });
  assert.deepEqual(entries, [
    { kind: "progress", text: "Plugin note." },
    { kind: "reply", text: "Final." },
  ]);
});

test("a replay after a flush never shows appended text", async () => {
  const pause = () => new Promise((resolve) => setTimeout(resolve, 150));
  const events = await run(async function* () {
    yield event({ type: "message_start", message: envelope("msg_rep") });
    yield start(0, text(""));
    yield delta(0, "Partial");
    await pause();
    yield stop("msg_rep", 0);
    yield event({ type: "message_stop" });
    yield event({ type: "message_start", message: envelope("msg_rep") });
    yield start(0, text(""));
    yield delta(0, "Complete ");
    await pause();
    yield* response("msg_rep", [text("Complete answer.")]);
    yield result("Complete answer.");
  });
  const shown = events.filter((e) => e.type === "text").map((e) => e.text);
  assert.ok(shown.includes("Partial"), JSON.stringify(shown));
  assert.ok(
    !shown.some((t) => t.includes("PartialComplete")),
    JSON.stringify(shown),
  );
  assert.equal(shown.at(-1), "Complete answer.");
});

test("a stale partial is not taken by a later response's answer", async () => {
  const entries = await transcript(async function* () {
    yield event({ type: "message_start", message: envelope("msg_c1a") });
    yield start(0, text(""));
    yield delta(0, "I'll check the conf");
    await new Promise((resolve) => setTimeout(resolve, 150));
    yield stop("msg_c1a", 0);
    yield abandoned("msg_c1a", 0);
    // The retry calls a tool without text, which ends the retry.
    yield* response("msg_c1b", [tool("toolu_c1")], { stop: "tool_use" });
    yield toolResult("toolu_c1");
    yield* response("msg_c1c", [text("Done: the config is fine.")]);
    yield result("Done: the config is fine.");
  });
  assert.deepEqual(entries, [
    { kind: "progress", text: "I'll check the conf" },
    { kind: "reply", text: "Done: the config is fine." },
  ]);
});

test("an uncommitted block does not carry over into the next turn", async () => {
  let turns = 0;
  const events = [];
  const failures = [];
  const adapter = await createClaude(
    { cwd: process.cwd(), command: "claude" },
    (value) => events.push(value),
    (error) => failures.push(error),
    fakeSdk(function* () {
      if (++turns === 1) {
        yield event({ type: "message_start", message: envelope("msg_t1") });
        yield start(0, text(""));
        yield delta(0, "Half an answ");
        yield result("");
      } else {
        yield* response("msg_t2", [text("New answer.")]);
        yield result("New answer.");
      }
    }),
  );
  const completed = async (count) => {
    const deadline = Date.now() + 5000;
    while (events.filter((e) => e.type === "completed").length < count) {
      if (failures.length) throw failures[0];
      if (Date.now() > deadline) throw new Error("Turn did not complete");
      await new Promise((resolve) => setTimeout(resolve, 5));
    }
  };
  try {
    await adapter.send({ message_id: "user-1", text: "first" });
    await completed(1);
    await adapter.send({ message_id: "user-2", text: "second" });
    await completed(2);
  } finally {
    await adapter.close();
  }
  const shown = events.filter((e) => e.type === "text");
  const first = new Set(
    shown.filter((e) => e.message_id === "user-1").map((e) => e.id),
  );
  const second = shown.filter((e) => e.message_id === "user-2");
  assert.ok(first.size > 0);
  assert.ok(!second.some((e) => first.has(e.id)), JSON.stringify(second));
  assert.deepEqual(
    second.map(({ kind, text }) => ({ kind, text })).at(-1),
    { kind: "reply", text: "New answer." },
  );
});

test("consecutive retries keep one entry", async () => {
  const entries = await transcript(function* () {
    yield event({ type: "message_start", message: envelope("msg_r1") });
    yield start(0, text(""));
    yield delta(0, "The a");
    yield stop("msg_r1", 0);
    yield abandoned("msg_r1", 0);
    yield event({ type: "message_start", message: envelope("msg_r2") });
    yield start(0, thinking(""));
    yield start(1, text(""));
    yield delta(1, "The answ");
    yield stop("msg_r2", 1);
    yield abandoned("msg_r2", 1);
    // Fails again before any text.
    yield event({ type: "message_start", message: envelope("msg_r3") });
    yield start(0, thinking(""));
    yield* response("msg_r4", [text("The answer is 42.")]);
    yield result("The answer is 42.");
  });
  assert.deepEqual(entries, [{ kind: "reply", text: "The answer is 42." }]);
});

test("a same-id replay after an abandoned stop keeps blocks apart", async () => {
  const events = await run(function* () {
    yield event({ type: "message_start", message: envelope("msg_s") });
    yield start(0, text(""));
    yield delta(0, "First.");
    yield assistant("msg_s", text("First."));
    yield stop("msg_s", 0);
    yield start(1, text(""));
    yield delta(1, "Seco");
    yield stop("msg_s", 1);
    yield abandoned("msg_s", 1);
    yield* response("msg_s", [text("First."), text("Second.")]);
    yield result("Second.");
  });
  const shown = events.filter((e) => e.type === "text");
  const ids = (value) =>
    new Set(shown.filter((e) => e.text === value).map((e) => e.id));
  const [first, second] = [ids("First."), ids("Second.")];
  assert.equal(first.size, 1);
  assert.equal(second.size, 1);
  assert.ok(!first.has([...second][0]));
  const entries = new Map(
    shown.map((e) => [e.id, { kind: e.kind, text: e.text }]),
  );
  assert.deepEqual(
    [...entries.values()],
    [
      { kind: "progress", text: "First." },
      { kind: "reply", text: "Second." },
    ],
  );
});

test("a retry with two text blocks gives the partial to the first", async () => {
  const entries = await transcript(function* () {
    yield event({ type: "message_start", message: envelope("msg_m1") });
    yield start(0, text(""));
    yield delta(0, "Let me");
    yield stop("msg_m1", 0);
    yield abandoned("msg_m1", 0);
    yield* response(
      "msg_m2",
      [text("Let me look."), tool("toolu_m"), text("Also here.")],
      { stop: "tool_use" },
    );
    yield toolResult("toolu_m");
    yield* response("msg_m3", [text("Done.")]);
    yield result("Done.");
  });
  assert.deepEqual(entries, [
    { kind: "progress", text: "Let me look." },
    { kind: "progress", text: "Also here." },
    { kind: "reply", text: "Done." },
  ]);
});

test("an interrupt during a retry keeps one entry", async () => {
  const entries = await transcript(function* () {
    yield event({ type: "message_start", message: envelope("msg_i1") });
    yield start(0, text(""));
    yield delta(0, "The a");
    yield stop("msg_i1", 0);
    yield abandoned("msg_i1", 0);
    yield event({ type: "message_start", message: envelope("msg_i2") });
    yield start(0, text(""));
    yield delta(0, "The answer is");
    yield assistant("msg_i2", text("The answer is"));
    yield stop("msg_i2", 0);
    yield abandoned("msg_i2", 1);
    yield result("");
  });
  assert.deepEqual(entries, [{ kind: "reply", text: "The answer is" }]);
});

test("an API error message after an abandonment takes the partial", async () => {
  const entries = await transcript(function* () {
    yield event({ type: "message_start", message: envelope("msg_e1") });
    yield start(0, text(""));
    yield delta(0, "The ans");
    yield stop("msg_e1", 0);
    yield abandoned("msg_e1", 0);
    // The CLI reports the failure as an assistant message of its own.
    yield assistant("msg_api_error", text("API Error: Request timed out."));
    yield wrap({
      type: "result",
      subtype: "error_during_execution",
      is_error: true,
      errors: ["Request timed out."],
      num_turns: 1,
      duration_ms: 1,
    });
  });
  assert.deepEqual(entries, [
    { kind: "reply", text: "API Error: Request timed out." },
  ]);
});

const begin = (id, extra = {}) =>
  event({ type: "message_start", message: envelope(id) }, extra);

test("a replayed joined run keeps one entry", async () => {
  const entries = await transcript(function* () {
    yield begin("msg_dj", { text_runs_joined: true });
    yield start(0, text(""));
    yield delta(0, "Alpha. ");
    yield stop("msg_dj", 0);
    yield start(1, text(""));
    yield delta(1, "Be");
    yield* response("msg_dj", [text("Alpha. "), text("Beta.")], {
      joined: true,
    });
    yield result("Alpha. Beta.");
  });
  assert.deepEqual(entries, [{ kind: "reply", text: "Alpha. Beta." }]);
});

test("an unjoined replay of a committed joined run ends in one reply", async () => {
  const entries = await transcript(function* () {
    yield* response("msg_dk", [text("Alpha. "), text("Beta.")], {
      joined: true,
    });
    yield* response("msg_dk", [text("Alpha. "), text("Beta.")]);
    yield result("Beta.");
  });
  assert.deepEqual(entries, [
    { kind: "progress", text: "Alpha. " },
    { kind: "reply", text: "Beta." },
  ]);
});

test("a replay with fewer text blocks drops none", async () => {
  const entries = await transcript(function* () {
    yield begin("msg_df");
    yield start(0, text(""));
    yield delta(0, "One.");
    yield assistant("msg_df", text("One."));
    yield stop("msg_df", 0);
    yield start(1, text(""));
    yield delta(1, "Tw");
    yield* response("msg_df", [text("One.")]);
    yield result("One.");
  });
  assert.deepEqual(entries, [
    { kind: "reply", text: "One." },
    { kind: "progress", text: "Tw" },
  ]);
});

test("a replay with more text blocks keeps each apart", async () => {
  const entries = await transcript(function* () {
    yield begin("msg_dm");
    yield start(0, thinking(""));
    yield start(1, text(""));
    yield delta(1, "Fir");
    yield* response("msg_dm", [
      thinking("T."),
      text("First."),
      text("Second."),
    ]);
    yield result("Second.");
  });
  assert.deepEqual(entries, [
    { kind: "progress", text: "First." },
    { kind: "reply", text: "Second." },
  ]);
});

test("a replay after abandoned_blocks restarts in place", async () => {
  const entries = await transcript(function* () {
    yield begin("msg_da");
    yield start(0, text(""));
    yield delta(0, "First.");
    yield assistant("msg_da", text("First."));
    yield stop("msg_da", 0);
    yield start(1, text(""));
    yield delta(1, "Seco");
    yield stop("msg_da", 1);
    yield abandoned("msg_da", 1);
    yield* response("msg_da", [text("First."), text("Second.")]);
    yield result("Second.");
  });
  assert.deepEqual(entries, [
    { kind: "progress", text: "First." },
    { kind: "reply", text: "Second." },
  ]);
});

for (const marked of [true, false])
  test(`a replay then a new-id retry keeps one entry (abandoned_blocks: ${marked})`, async () => {
    const entries = await transcript(function* () {
      yield begin("msg_r");
      yield start(0, text(""));
      yield delta(0, "The a");
      yield begin("msg_r");
      yield start(0, text(""));
      yield delta(0, "The ans");
      if (marked) {
        yield stop("msg_r", 0);
        yield abandoned("msg_r", 0);
      }
      yield* response("msg_r2", [text("The answer.")]);
      yield result("The answer.");
    });
    assert.deepEqual(entries, [{ kind: "reply", text: "The answer." }]);
  });

test("a short replay then a new-id retry reuses every partial", async () => {
  const entries = await transcript(function* () {
    yield begin("msg_p");
    yield start(0, text(""));
    yield delta(0, "Intro.");
    yield assistant("msg_p", text("Intro."));
    yield stop("msg_p", 0);
    yield start(1, text(""));
    yield delta(1, "Partial answ");
    yield begin("msg_p");
    yield start(0, text(""));
    yield delta(0, "Intr");
    yield stop("msg_p", 0);
    yield abandoned("msg_p", 0);
    yield* response("msg_p2", [text("Intro."), text("Full answer.")]);
    yield result("Full answer.");
  });
  assert.deepEqual(entries, [
    { kind: "progress", text: "Intro." },
    { kind: "reply", text: "Full answer." },
  ]);
});

test("a replay that fails again keeps committed text", async () => {
  const entries = await transcript(function* () {
    yield begin("msg_w");
    yield start(0, text(""));
    yield delta(0, "One.");
    yield assistant("msg_w", text("One."));
    yield stop("msg_w", 0);
    yield start(1, text(""));
    yield delta(1, "Two.");
    yield assistant("msg_w", text("Two."));
    yield stop("msg_w", 1);
    yield start(2, text(""));
    yield delta(2, "Thr");
    yield begin("msg_w");
    yield start(0, text(""));
    yield delta(0, "O");
    yield stop("msg_w", 0);
    yield abandoned("msg_w", 0);
    yield wrap({
      type: "result",
      subtype: "error_during_execution",
      is_error: true,
      errors: ["overloaded"],
      num_turns: 1,
      duration_ms: 1,
    });
  });
  assert.deepEqual(entries, [
    { kind: "progress", text: "One." },
    { kind: "reply", text: "Two." },
    { kind: "progress", text: "Thr" },
  ]);
});

test("an interrupted replay leaves one reply", async () => {
  const entries = await transcript(function* () {
    yield begin("msg_x");
    yield start(0, text(""));
    yield delta(0, "Ans");
    yield begin("msg_x");
    yield start(0, text(""));
    yield delta(0, "Answer so");
    yield assistant("msg_x", text("Answer so"));
    yield stop("msg_x", 0);
    yield abandoned("msg_x", 1);
    yield result("");
  });
  assert.deepEqual(entries, [{ kind: "reply", text: "Answer so" }]);
});
