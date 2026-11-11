import { createInterface } from "node:readline";
import { launch, Questions, TextStream } from "./common.mjs";

export async function createCodex(config, emit, fail) {
  const child = launch(
    config.command,
    ["app-server", "--listen", "stdio://"],
    {
      cwd: config.cwd,
    },
    config.chan_env,
  );
  const questions = new Questions(emit);
  const texts = new TextStream(emit);
  const pending = new Map();
  let sequence = 0;
  let current = null;
  let closed = false;
  let interrupting = false;
  let selectedModel = config.model ?? null;
  let stderr = "";
  const write = (value) => child.stdin.write(`${JSON.stringify(value)}\n`);
  const rpc = (method, params) =>
    new Promise((resolve, reject) => {
      const id = ++sequence;
      const timer = setTimeout(() => {
        pending.delete(id);
        reject(new Error(`Codex ${method} timed out`));
      }, 30000);
      pending.set(id, { resolve, reject, timer });
      write({ id, method, params });
    });
  child.stderr.on("data", (bytes) => {
    stderr = (stderr + bytes.toString()).slice(-8192);
  });
  child.stdin.on("error", (error) => {
    if (!closed) fail(error);
  });
  child.on("error", fail);
  child.on("exit", (code, signal) => {
    for (const p of pending.values()) {
      clearTimeout(p.timer);
      p.reject(new Error("Codex exited"));
    }
    pending.clear();
    if (!closed) fail(new Error(`Codex exited (${signal ?? code}). ${stderr}`));
  });
  createInterface({ input: child.stdout, crlfDelay: Infinity }).on(
    "line",
    (line) => {
      if (line.length > 1024 * 1024)
        return fail(new Error("Codex protocol frame exceeds 1 MiB"));
      try {
        void receive(JSON.parse(line)).catch(fail);
      } catch (error) {
        fail(error);
      }
    },
  );
  async function receive(message) {
    if (message.id != null && !message.method) {
      const p = pending.get(message.id);
      if (!p) return;
      pending.delete(message.id);
      clearTimeout(p.timer);
      if (message.error) p.reject(new Error(message.error.message));
      else p.resolve(message.result);
      return;
    }
    const p = message.params ?? {};
    if (message.id != null) {
      let result;
      if (
        [
          "item/commandExecution/requestApproval",
          "item/fileChange/requestApproval",
        ].includes(message.method)
      ) {
        const details =
          [
            p.command,
            p.reason && `Reason: ${p.reason}`,
            p.cwd && `Directory: ${p.cwd}`,
            p.grantRoot && `Requested access: ${p.grantRoot}`,
            p.additionalPermissions &&
              JSON.stringify(p.additionalPermissions, null, 2),
          ]
            .filter(Boolean)
            .join("\n\n") || JSON.stringify(p);
        const answers = await questions.ask([
          {
            id: "decision",
            title: `Approval required\n\n${details}`,
            options: ["Approve once", "Deny"],
            approval: true,
          },
        ]);
        result = {
          decision: answers?.decision === "Approve once" ? "accept" : "decline",
        };
      } else if (message.method === "item/tool/requestUserInput") {
        const answers = await questions.ask(
          p.questions.map((q) => ({
            id: q.id,
            title: q.question,
            options: q.options?.map((o) => o.label) ?? [],
          })),
        );
        result = {
          answers: Object.fromEntries(
            p.questions.map((q) => [
              q.id,
              { answers: answers ? [answers[q.id]] : [] },
            ]),
          ),
        };
      } else {
        write({
          id: message.id,
          error: {
            code: -32601,
            message: `Mobile Chat does not support ${message.method}`,
          },
        });
        emit({
          type: "notice",
          message: `Codex requested unsupported interaction: ${message.method}. The request was refused.`,
        });
        return;
      }
      if (!closed) write({ id: message.id, result });
      return;
    }
    if (!current) return;
    if (message.method === "turn/started") {
      current.turnId = p.turn.id;
    } else if (message.method === "item/agentMessage/delta") {
      texts.delta(p.itemId, current.messageId, p.delta);
    } else if (
      message.method === "item/completed" &&
      p.item?.type === "agentMessage"
    ) {
      if (p.item.questions?.length) {
        // Newer Codex versions emit asynchronous questions on agentMessage.
        // Their answer is normal input to the active (or next) turn, not an RPC
        // response to a blocked tool call. Keep the card after turn completion.
        const origin = current.messageId;
        texts.progress();
        const answers = await questions.ask(
          p.item.questions.map((q, i) => ({
            id: String(i),
            title: q.title,
            options: q.options ?? [],
          })),
          undefined,
          true,
        );
        if (closed || interrupting) return;
        const text = answers
          ? p.item.questions
              .map((q, i) => `${q.title}\n${answers[String(i)]}`)
              .join("\n\n")
          : "The user cancelled the pending questions. Do not proceed with work that requires these answers.";
        current ??= { messageId: origin, turnId: null };
        const state = current;
        emit({ type: "working" });
        const response = await rpc("turn/start", {
          threadId,
          ...(selectedModel ? { model: selectedModel } : {}),
          input: [{ type: "text", text }],
        });
        if (current === state) current.turnId = response.turn.id;
      } else
        texts.set(
          p.item.id,
          current.messageId,
          p.item.text,
          p.item.phase === "commentary" ? "progress" : "reply",
        );
    } else if (message.method === "turn/completed") {
      if (p.turn.status === "interrupted") interrupting = true;
      texts.clear();
      questions.cancel(interrupting || p.turn.status !== "completed");
      emit({
        type: "completed",
        message_id: current.messageId,
        status: p.turn.status,
        detail: p.turn.error?.message ?? "",
        keep_questions: [...questions.pending.values()].some(
          (q) => q.persistent,
        ),
      });
      current = null;
    } else if (message.method === "error" && !p.willRetry) {
      emit({
        type: "notice",
        message: p.error?.message ?? "Codex reported an error",
      });
    }
  }
  await rpc("initialize", {
    clientInfo: { name: "mobile_chat", version: "0.1.0" },
    capabilities: { experimentalApi: true },
  });
  write({ method: "initialized", params: {} });
  const models = [];
  let cursor;
  const cursors = new Set();
  do {
    const page = await rpc("model/list", {
      limit: 100,
      ...(cursor ? { cursor } : {}),
    });
    models.push(
      ...page.data
        .filter((model) => !model.hidden)
        .map((model) => ({
          id: model.model,
          label: model.displayName,
          description: model.description,
        })),
    );
    cursor = page.nextCursor;
    if (models.length > 1000 || (cursor && cursors.has(cursor)))
      throw new Error("Invalid Codex model catalog pagination");
    cursors.add(cursor);
  } while (cursor);
  if (config.catalog_only)
    return {
      models,
      close() {
        closed = true;
        child.stdin.end();
        child.kill("SIGTERM");
      },
    };
  const options = {
    cwd: config.cwd,
    approvalPolicy: "untrusted",
    approvalsReviewer: "user",
    sandbox: "workspace-write",
    ...(config.model ? { model: config.model } : {}),
  };
  const response = config.session_id
    ? await rpc("thread/resume", { ...options, threadId: config.session_id })
    : await rpc("thread/start", options);
  const threadId = response.thread.id;
  return {
    sessionId: threadId,
    models,
    async send(command) {
      if (current) throw new Error("Codex turn is already running");
      interrupting = false;
      current = { messageId: command.message_id, turnId: null };
      const state = current;
      selectedModel = command.model ?? selectedModel;
      const response = await rpc("turn/start", {
        threadId,
        ...(selectedModel ? { model: selectedModel } : {}),
        input: [{ type: "text", text: command.text }],
      });
      if (current === state) current.turnId = response.turn.id;
      emit({ type: "accepted", message_id: command.message_id });
    },
    answer(command) {
      questions.answer(command);
    },
    async interrupt() {
      interrupting = true;
      questions.cancel();
      if (current?.turnId)
        await rpc("turn/interrupt", { threadId, turnId: current.turnId });
      else emit({ type: "completed", status: "interrupted" });
    },
    async close() {
      closed = true;
      interrupting = true;
      questions.cancel();
      if (current?.turnId) {
        await rpc("turn/interrupt", { threadId, turnId: current.turnId });
        const deadline = Date.now() + 2000;
        while (current && Date.now() < deadline)
          await new Promise((resolve) => setTimeout(resolve, 10));
      }
      child.stdin.end();
      child.kill("SIGTERM");
    },
  };
}
