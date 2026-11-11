import test from "node:test";
import assert from "node:assert/strict";
import { Questions, TextStream, launch } from "../common.mjs";

test("grouped questions wait for every answer and reject duplicate/stale answers", async () => {
  const events = [];
  const questions = new Questions((event) => events.push(event));
  const result = questions.ask([{ id: "a" }, { id: "b" }]);
  const request_id = events[0].request_id;
  const answer = {
    request_id,
    question_id: "a",
    text: "Local",
    message_id: "one",
  };
  questions.answer(answer);
  assert.equal(questions.pending.size, 1);
  assert.throws(() => questions.answer(answer), /already answered/);
  questions.answer({ ...answer, question_id: "b", text: "Later" });
  assert.deepEqual(await result, { a: "Local", b: "Later" });
  assert.throws(() => questions.answer(answer), /no longer pending/);
});

test("approval requires an explicit choice; cancellation resolves without permission", async () => {
  const events = [];
  const questions = new Questions((event) => events.push(event));
  const controller = new AbortController();
  const result = questions.ask(
    [{ id: "decision", approval: true }],
    controller.signal,
  );
  assert.throws(
    () =>
      questions.answer({
        request_id: events[0].request_id,
        question_id: "decision",
        text: "yes",
      }),
    /explicit decision/,
  );
  controller.abort();
  assert.equal(await result, null);
  assert.equal(questions.pending.size, 0);
  assert.equal(events.at(-1).type, "question_closed");
});

test("provider question IDs are data, including object prototype names", async () => {
  const events = [];
  const questions = new Questions((event) => events.push(event));
  const result = questions.ask([{ id: "__proto__" }, { id: "constructor" }]);
  for (const question_id of ["__proto__", "constructor"]) {
    questions.answer({
      request_id: events[0].request_id,
      question_id,
      text: "Local",
    });
  }
  const answers = await result;
  assert.equal(answers.__proto__, "Local");
  assert.equal(answers.constructor, "Local");
  assert.equal(Object.getPrototypeOf(answers), Object.prototype);
  assert.throws(() => questions.ask([]), /Invalid native question group/);
});

test("a final text replaces accumulated deltas and clears pending timers", () => {
  const events = [];
  const texts = new TextStream((event) => events.push(event));
  texts.delta("item", "message", "Hel");
  texts.delta("item", "message", "lo");
  texts.set("item", "message", "Hello!", "reply");
  texts.clear();
  assert.equal(events.at(-1).text, "Hello!");
  assert.equal(events.at(-1).kind, "reply");
  assert.throws(
    () => texts.delta("large", "message", "x".repeat(65537)),
    /64 KiB/,
  );
});

test("launcher passes protocol arguments without shell evaluation", async () => {
  const argument = "spaces; $(printf INJECTED) `printf INJECTED`";
  const child = launch('printf "%s"', [argument], {});
  let output = "";
  child.stdout.on("data", (bytes) => {
    output += bytes;
  });
  await new Promise((resolve, reject) => {
    child.on("error", reject);
    child.on("exit", (code) =>
      code === 0 ? resolve() : reject(new Error(`exit ${code}`)),
    );
  });
  assert.equal(output, argument);
});

test("launcher uses this conversation's Chan context and removes inherited terminal credentials", async () => {
  const context = {
    CHAN: "1",
    CHAN_CONTROL_SOCKET: "/tmp/current.sock",
    CHAN_WINDOW_ID: "current-window",
    CHAN_WORKSPACE_PATH: "/work/current",
    CHAN_WORKSPACE_NAME: "current",
    CHAN_LIBRARY_ID: "current-library",
  };
  const child = launch(
    "env",
    [],
    {
      env: {
        CHAN_CONTROL_SOCKET: "/tmp/wrong.sock",
        CHAN_WINDOW_ID: "wrong-window",
        CHAN_SESSION_ID: "parent-session",
        CHAN_TAB_NAME: "parent-tab",
        CHAN_TAB_GROUP: "parent-group",
        CHAN_TUNNEL_TOKEN: "private",
        CHAN_MCP_SERVER_JSON: "private",
        MOBILE_CHAT_TOKEN: "private",
      },
    },
    { ...context, CHAN_TUNNEL_TOKEN: "also-private" },
  );
  let output = "";
  for await (const chunk of child.stdout) output += chunk;
  const env = Object.fromEntries(
    output
      .trim()
      .split("\n")
      .map((line) => {
        const at = line.indexOf("=");
        return [line.slice(0, at), line.slice(at + 1)];
      }),
  );
  for (const [key, value] of Object.entries(context))
    assert.equal(env[key], value);
  for (const key of [
    "CHAN_SESSION_ID",
    "CHAN_TAB_NAME",
    "CHAN_TAB_GROUP",
    "CHAN_TUNNEL_TOKEN",
    "CHAN_MCP_SERVER_JSON",
    "MOBILE_CHAT_TOKEN",
  ])
    assert.equal(env[key], undefined);
});
