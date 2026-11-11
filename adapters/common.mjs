import { spawn } from "node:child_process";
import { randomUUID } from "node:crypto";

// Only administrator-configured command text enters the shell. Prompts and
// protocol arguments are passed separately; no user message is shell source.
export function launch(command, args, options, context = {}) {
  const env = { ...process.env, ...options.env };
  for (const key of Object.keys(env)) {
    if (
      key === "CHAN" ||
      key.startsWith("MOBILE_CHAT_") ||
      key.startsWith("CHAN_")
    )
      delete env[key];
  }
  // The session owner resolves these for this window. Never inherit the
  // extension parent's terminal identity, MCP descriptors, or tunnel tokens.
  for (const key of [
    "PATH",
    "CHAN",
    "CHAN_HOME",
    "CHAN_CONTROL_SOCKET",
    "CHAN_WINDOW_ID",
    "CHAN_WORKSPACE_PATH",
    "CHAN_WORKSPACE_NAME",
    "CHAN_LIBRARY_ID",
  ]) {
    if (typeof context[key] === "string") env[key] = context[key];
  }
  return spawn(
    "/bin/sh",
    ["-c", `exec ${command} "$@"`, "mobile-chat-agent", ...args],
    {
      ...options,
      env,
      stdio: ["pipe", "pipe", "pipe"],
    },
  );
}

export class Questions {
  pending = new Map();
  constructor(emit) {
    this.emit = emit;
  }
  ask(questions, signal, persistent = false) {
    if (
      !questions.length ||
      questions.length > 20 ||
      new Set(questions.map((q) => q.id)).size !== questions.length
    ) {
      throw new Error("Invalid native question group");
    }
    const requestId = randomUUID();
    return new Promise((resolve) => {
      const finish = (answer) => {
        this.pending.delete(requestId);
        signal?.removeEventListener("abort", abort);
        this.emit({ type: "question_closed", request_id: requestId });
        resolve(answer === null ? null : { ...answer });
      };
      const abort = () => finish(null);
      if (signal?.aborted) return resolve(null);
      signal?.addEventListener("abort", abort, { once: true });
      this.pending.set(requestId, {
        questions,
        answers: Object.create(null),
        finish,
        persistent,
      });
      this.emit({ type: "question", request_id: requestId, questions });
    });
  }
  answer(command) {
    const pending = this.pending.get(command.request_id);
    if (!pending) throw new Error("This native request is no longer pending");
    const question = pending.questions.find(
      (q) => q.id === command.question_id,
    );
    if (!question) throw new Error("Unknown native question");
    if (
      question.approval &&
      !command.cancel &&
      !["Approve once", "Deny"].includes(command.text)
    ) {
      throw new Error("Approval requires an explicit decision");
    }
    if (Object.hasOwn(pending.answers, question.id))
      throw new Error("Question already answered");
    pending.answers[question.id] = command.text;
    this.emit({ type: "answer_ack", message_id: command.message_id });
    if (command.cancel) pending.finish(null);
    else if (
      pending.questions.every((q) => Object.hasOwn(pending.answers, q.id))
    )
      pending.finish(pending.answers);
  }
  cancel(includePersistent = true) {
    for (const request of [...this.pending.values()]) {
      if (includePersistent || !request.persistent) request.finish(null);
    }
  }
}

// Coalesce token events before the parent commits a snapshot and broadcasts it.
export class TextStream {
  entries = new Map();
  constructor(emit) {
    this.emit = emit;
  }
  delta(id, messageId, delta) {
    const entry = this.entries.get(id) ?? {
      id,
      message_id: messageId,
      text: "",
      kind: "stream",
    };
    entry.text += delta;
    this.entries.set(id, entry);
    if (Buffer.byteLength(entry.text) > 64 * 1024)
      throw new Error("Agent response exceeds 64 KiB");
    if (!entry.timer) entry.timer = setTimeout(() => this.flush(entry), 100);
  }
  set(id, messageId, text, kind = "progress") {
    if (Buffer.byteLength(text) > 64 * 1024)
      throw new Error("Agent response exceeds 64 KiB");
    const entry = this.entries.get(id) ?? { id };
    Object.assign(entry, { message_id: messageId, text, kind });
    this.entries.set(id, entry);
    this.flush(entry);
  }
  flush(entry) {
    clearTimeout(entry.timer);
    entry.timer = undefined;
    if (entry.text.trim()) {
      this.emit({
        type: "text",
        id: entry.id,
        message_id: entry.message_id,
        text: entry.text,
        kind: entry.kind,
      });
    }
  }
  clear() {
    this.progress();
    for (const entry of this.entries.values()) this.flush(entry);
    this.entries.clear();
  }
  progress() {
    for (const entry of this.entries.values()) {
      if (entry.kind === "stream") {
        entry.kind = "progress";
        this.flush(entry);
      }
    }
  }
}
