import { randomUUID } from "node:crypto";
import { launch, Questions, TextStream } from "./common.mjs";

export async function createClaude(
  config,
  emit,
  fail,
  sdk = () => import("@anthropic-ai/claude-agent-sdk"),
) {
  const { query } = await sdk();
  const questions = new Questions(emit);
  const texts = new TextStream(emit);
  let current = null;
  let sessionId = config.session_id ?? null;
  let closed = false;
  let wake;
  const queue = [];
  let lastText = null;
  let response = null;
  // Streamed text blocks that will never be committed, because the CLI gave
  // up on their response and retried under a new id or without streaming.
  // Only that retry's text takes their entries, replacing the partial text.
  // A completed response or a tool call ends the retry, and a later block
  // must not land above what came in between.
  let orphans = [];
  // Committed text per entry this turn, put back when a replay that reset an
  // entry is abandoned before committing it again.
  let committed = new Map();
  let interrupted = false;
  // The CLI sends one assistant message per completed content block, all
  // sharing the response id, and carrying no stream index. It sends that
  // message after the block's deltas and before its content_block_stop, so
  // the open block is the one being committed. When nothing is open (an
  // interrupted block, or a run of text blocks the CLI joins into one), the
  // oldest uncommitted text block is: blocks commit in index order.
  function claim(message) {
    const main = message.parent_tool_use_id === null;
    if (response?.id !== message.message.id)
      return (main && orphans.shift()) || randomUUID();
    const open = response.keys.get(response.open);
    const id = response.pending.includes(open) ? open : response.pending[0];
    if (!id) return randomUUID();
    response.pending.splice(response.pending.indexOf(id), 1);
    return id;
  }
  function restore(id) {
    if (committed.has(id))
      texts.set(id, current, committed.get(id), "progress");
  }
  function abandon(ids) {
    for (const id of ids) {
      response.pending = response.pending.filter((other) => other !== id);
      response.carried = response.carried.filter((other) => other !== id);
      restore(id);
      orphans.push(id);
    }
  }
  function stream(message) {
    const event = message.event;
    if (event.type === "message_start") {
      // A replayed message_start repeats its id; its blocks start over in
      // the entries they had. Uncommitted blocks it does not stream again
      // are carried until it commits or is abandoned.
      const replay = response?.id === event.message.id ? response.keys : null;
      if (response && !replay)
        abandon([...response.pending, ...response.carried]);
      response = {
        id: event.message.id,
        joined: message.text_runs_joined === true,
        keys: new Map(),
        pending: [],
        carried: replay ? [...response.pending, ...response.carried] : [],
        open: null,
        replay,
      };
      return;
    }
    if (!response) return;
    if (event.type === "content_block_start") {
      response.open = event.index;
      const previous = response.keys.get(event.index - 1);
      if (
        response.joined &&
        event.content_block.type === "text" &&
        response.pending.includes(previous)
      )
        response.keys.set(event.index, previous);
    } else if (event.type === "content_block_stop") {
      response.open = null;
    } else if (
      event.type === "message_stop" &&
      message.abandoned_blocks?.api_message_id !== response.id
    ) {
      orphans = [];
    } else if (event.type === "message_stop") {
      // Blocks from this index on will never get an assistant message.
      const from = message.abandoned_blocks.from_block_index;
      const ids = new Set();
      for (const [index, id] of response.keys)
        if (index >= from && response.pending.includes(id)) ids.add(id);
      // Carried blocks come after any block the replay reached.
      abandon([...ids, ...response.carried]);
    } else if (
      event.type === "content_block_delta" &&
      event.delta.type === "text_delta"
    ) {
      let id = response.keys.get(event.index);
      if (!id) {
        const replayed = response.replay?.get(event.index);
        if (replayed && ![...response.keys.values()].includes(replayed))
          id = replayed;
        else if (!response.replay && message.parent_tool_use_id === null)
          id = orphans.shift();
        id ??= `${response.id}-${event.index}`;
        orphans = orphans.filter((orphan) => orphan !== id);
        response.carried = response.carried.filter((other) => other !== id);
        response.keys.set(event.index, id);
        response.pending.push(id);
        texts.set(id, current, "", "stream");
      }
      texts.delta(id, current, event.delta.text);
    }
  }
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
          stream(message);
        } else if (message.type === "assistant") {
          const hasTool = message.message.content.some(
            (block) => block.type === "tool_use",
          );
          // Text sent earlier in a tool-using response is progress too.
          if (hasTool) {
            orphans = [];
            texts.progress();
          }
          for (const block of message.message.content) {
            if (block.type !== "text") continue;
            const id = claim(message);
            // Blank text is never shown; it must not displace the reply.
            if (!block.text.trim()) continue;
            if (lastText && lastText.id !== id) texts.progress();
            texts.set(id, current, block.text, hasTool ? "progress" : "stream");
            lastText = { id, text: block.text };
            committed.set(id, block.text);
          }
        } else if (message.type === "result") {
          if (response)
            for (const id of [...response.pending, ...response.carried])
              restore(id);
          for (const id of orphans) restore(id);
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
          orphans = [];
          committed = new Map();
          // Blocks the turn never committed never will be.
          response = null;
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
