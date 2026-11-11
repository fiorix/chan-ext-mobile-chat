import test from "node:test";
import assert from "node:assert/strict";
import { fileURLToPath } from "node:url";
import { createCodex } from "../codex.mjs";

test("Codex routes native decisions, questions, interrupts and resume without terminal writes", async () => {
  const events = [];
  const failures = [];
  const file = fileURLToPath(new URL("./codex-fixture.mjs", import.meta.url));
  const quote = (value) => `'${value.replaceAll("'", "'\\''")}'`;
  const adapter = await createCodex(
    {
      command: `${quote(process.execPath)} ${quote(file)}`,
      cwd: process.cwd(),
      session_id: "retained-session",
    },
    (event) => events.push(event),
    (error) => failures.push(error),
  );
  const wait = async (predicate) => {
    const deadline = Date.now() + 5000;
    while (Date.now() < deadline) {
      const event = events.find(predicate);
      if (event) return event;
      if (failures.length) throw failures[0];
      await new Promise((resolve) => setTimeout(resolve, 5));
    }
    throw new Error("Missing expected adapter event");
  };
  try {
    assert.equal(adapter.sessionId, "retained-session");
    assert.deepEqual(
      adapter.models.map((model) => model.id),
      ["model-a", "model-b"],
    );
    for (const model of ["model-a", "model-b"]) {
      events.length = 0;
      await adapter.send({ message_id: model, text: "model", model });
      await wait((event) => event.type === "completed");
      assert.equal(events.find((event) => event.type === "text").text, model);
    }
    events.length = 0;
    await adapter.send({ message_id: "first", text: "message" });
    await wait((e) => e.type === "completed" && e.message_id === "first");
    assert.equal(events.find((e) => e.type === "text").text, "Final response");
    for (const choice of ["Deny", "Approve once"]) {
      events.length = 0;
      await adapter.send({ message_id: choice, text: "approval" });
      const request = await wait((e) => e.type === "question");
      assert.equal(request.questions[0].approval, true);
      adapter.answer({
        message_id: "answer",
        request_id: request.request_id,
        question_id: "decision",
        text: choice,
      });
      await wait((e) => e.type === "completed");
      assert.equal(
        JSON.parse(events.find((e) => e.type === "text").text).decision,
        choice === "Deny" ? "decline" : "accept",
      );
    }
    events.length = 0;
    await adapter.send({ message_id: "question", text: "question" });
    const request = await wait((e) => e.type === "question");
    adapter.answer({
      message_id: "answer",
      request_id: request.request_id,
      question_id: "target",
      text: "Remote",
    });
    await wait((e) => e.type === "completed");
    assert.deepEqual(JSON.parse(events.find((e) => e.type === "text").text), {
      answers: { target: { answers: ["Remote"] } },
    });
    events.length = 0;
    await adapter.send({ message_id: "async", text: "async-question" });
    const asyncQuestion = await wait((e) => e.type === "question");
    assert.equal(
      (await wait((e) => e.type === "completed")).keep_questions,
      true,
    );
    events.length = 0;
    adapter.answer({
      message_id: "async-answer",
      request_id: asyncQuestion.request_id,
      question_id: "0",
      text: "Local",
    });
    await wait((e) => e.type === "completed");
    assert.ok(events.some((e) => e.type === "working"));
    assert.ok(
      events.some((e) => e.type === "text" && e.text === "Final response"),
    );
    events.length = 0;
    await adapter.send({ message_id: "interrupt", text: "hang" });
    await adapter.interrupt();
    assert.equal(
      (await wait((e) => e.type === "completed")).status,
      "interrupted",
    );
    events.length = 0;
    await adapter.send({ message_id: "unsupported", text: "unsupported" });
    await wait((e) => e.type === "completed");
    assert.ok(
      events.some((e) => e.type === "notice" && e.message.includes("refused")),
    );
    assert.equal(
      JSON.parse(events.find((e) => e.type === "text").text).code,
      -32601,
    );
    assert.deepEqual(failures, []);
  } finally {
    await adapter.close();
  }
});
