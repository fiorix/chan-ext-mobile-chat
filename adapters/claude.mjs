import { randomUUID } from "node:crypto";
import { launch, Questions, TextStream } from "./common.mjs";

export async function createClaude(config, emit, fail) {
  const { query } = await import("@anthropic-ai/claude-agent-sdk");
  const questions = new Questions(emit);
  const texts = new TextStream(emit);
  let current = null;
  let sessionId = config.session_id ?? null;
  let closed = false;
  let wake;
  const queue = [];
  let lastText = null;
  let streamId = null;
  let interrupted = false;
  async function* prompts() {
    while (!closed) {
      if (!queue.length)
        await new Promise((resolve) => {
          wake = resolve;
        });
      while (queue.length) yield queue.shift();
    }
  }
  const q = query({
    prompt: prompts(),
    options: {
      cwd: config.cwd,
      // Explicitly keep approval callbacks even if CLI settings select auto mode.
      permissionMode: "default",
      settingSources: ["user", "project", "local"],
      includePartialMessages: true,
      ...(config.model ? { model: config.model } : {}),
      ...(sessionId ? { resume: sessionId } : {}),
      pathToClaudeCodeExecutable: config.command,
      spawnClaudeCodeProcess(options) {
        // The SDK supplies its protocol flags. The configured launcher may be a wrapper.
        return launch(
          config.command,
          options.args,
          {
            cwd: options.cwd,
            env: options.env,
            signal: options.signal,
          },
          config.chan_env,
        );
      },
      stderr() {},
      async canUseTool(name, input, options) {
        texts.progress();
        if (name === "AskUserQuestion") {
          const prompts = input.questions.map((item, index) => ({
            id: String(index),
            title: item.question,
            options: item.options?.map((option) => option.label) ?? [],
            multi_select: !!item.multiSelect,
          }));
          const answers = await questions.ask(prompts, options.signal);
          if (!answers)
            return {
              behavior: "deny",
              message: "The user cancelled the question.",
            };
          return {
            behavior: "allow",
            updatedInput: {
              ...input,
              answers: Object.fromEntries(
                input.questions.map((item, i) => [
                  item.question,
                  answers[String(i)],
                ]),
              ),
            },
          };
        }
        const answers = await questions.ask(
          [
            {
              id: "decision",
              title: `Approval required: ${name}\n\n${JSON.stringify(input, null, 2)}`,
              options: ["Approve once", "Deny"],
              approval: true,
            },
          ],
          options.signal,
        );
        return answers?.decision === "Approve once"
          ? { behavior: "allow", updatedInput: input }
          : { behavior: "deny", message: "The user denied this tool request." };
      },
    },
  });
  // Initialization is a supported control request; no model turn is needed.
  await q.supportedCommands();
  const models = (await q.supportedModels()).map((model) => ({
    id: model.value,
    label: model.displayName,
    description: model.description,
  }));
  if (config.catalog_only)
    return {
      models,
      close() {
        closed = true;
        wake?.();
        q.close();
      },
    };
  let selectedModel = config.model ?? null;
  void (async () => {
    try {
      for await (const message of q) {
        if (message.session_id && message.session_id !== sessionId) {
          sessionId = message.session_id;
          emit({ type: "session", session_id: sessionId });
        }
        if (!current) continue;
        if (message.type === "stream_event") {
          const event = message.event;
          if (event.type === "message_start") streamId = event.message.id;
          if (
            event.type === "content_block_delta" &&
            event.delta.type === "text_delta"
          ) {
            texts.delta(
              `${streamId}-${event.index}`,
              current,
              event.delta.text,
            );
          }
        } else if (message.type === "assistant") {
          const hasTool = message.message.content.some(
            (block) => block.type === "tool_use",
          );
          for (const [index, block] of message.message.content.entries()) {
            if (block.type !== "text") continue;
            const id = `${message.message.id}-${index}`;
            if (lastText && lastText.id !== id) texts.progress();
            texts.set(id, current, block.text, hasTool ? "progress" : "stream");
            lastText = { id, text: block.text };
          }
        } else if (message.type === "result") {
          if (lastText) texts.set(lastText.id, current, lastText.text, "reply");
          else if (message.result)
            texts.set(randomUUID(), current, message.result, "reply");
          texts.clear();
          questions.cancel();
          emit({
            type: "completed",
            message_id: current,
            status: interrupted
              ? "interrupted"
              : message.is_error
                ? "failed"
                : "completed",
            detail: message.is_error
              ? (message.errors?.join("\n") ??
                message.result ??
                message.subtype)
              : "",
          });
          current = null;
          lastText = null;
          interrupted = false;
        }
      }
      if (!closed) fail(new Error("Claude session ended unexpectedly"));
    } catch (error) {
      if (!closed) fail(error);
    }
  })();
  return {
    sessionId,
    models,
    async send(command) {
      if (current) throw new Error("Claude turn is already running");
      const model = command.model ?? selectedModel;
      if (model !== selectedModel) {
        await q.setModel(model);
        selectedModel = model;
      }
      current = command.message_id;
      queue.push({
        type: "user",
        message: { role: "user", content: command.text },
        parent_tool_use_id: null,
      });
      wake?.();
      wake = null;
      // Accepted by the SDK input stream, not a claim of model completion.
      emit({ type: "accepted", message_id: current });
    },
    answer(command) {
      questions.answer(command);
    },
    async interrupt() {
      if (current) {
        interrupted = true;
        await q.interrupt();
      }
    },
    async close() {
      closed = true;
      try {
        if (current) await q.interrupt();
        const deadline = Date.now() + 2000;
        while (current && Date.now() < deadline)
          await new Promise((resolve) => setTimeout(resolve, 10));
      } finally {
        questions.cancel();
        wake?.();
        q.close();
      }
    },
  };
}
