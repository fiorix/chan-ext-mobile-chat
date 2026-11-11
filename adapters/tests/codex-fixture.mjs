import { createInterface } from "node:readline";
import { spawn } from "node:child_process";
const output = (value) => process.stdout.write(`${JSON.stringify(value)}\n`);
let turn = 0;
let kind;
let tool;
const complete = (text, status = "completed") => {
  if (text)
    output({
      method: "item/completed",
      params: {
        turnId: String(turn),
        item: { id: `item-${turn}`, type: "agentMessage", text },
      },
    });
  output({
    method: "turn/completed",
    params: { turn: { id: String(turn), status } },
  });
};
createInterface({ input: process.stdin }).on("line", (line) => {
  const message = JSON.parse(line);
  if (!message.method) {
    complete(JSON.stringify(message.result ?? message.error));
    return;
  }
  switch (message.method) {
    case "model/list":
      output({
        id: message.id,
        result: {
          data: [
            {
              model: message.params.cursor ? "model-b" : "model-a",
              displayName: "Fixture model",
              description: "Test catalog",
              hidden: false,
            },
          ],
          nextCursor: message.params.cursor ? null : "second",
        },
      });
      break;
    case "initialize":
      output({ id: message.id, result: {} });
      break;
    case "thread/start":
    case "thread/resume":
      output({
        id: message.id,
        result: {
          thread: { id: message.params.threadId ?? "fixture-session" },
        },
      });
      break;
    case "turn/start": {
      turn++;
      kind = message.params.input[0].text;
      output({
        method: "turn/started",
        params: { turn: { id: String(turn) } },
      });
      output({ id: message.id, result: { turn: { id: String(turn) } } });
      if (kind === "model") complete(message.params.model || "no override");
      else if (kind === "approval")
        output({
          id: `approval-${turn}`,
          method: "item/commandExecution/requestApproval",
          params: { command: "touch approved" },
        });
      else if (kind === "question")
        output({
          id: `question-${turn}`,
          method: "item/tool/requestUserInput",
          params: {
            questions: [
              {
                id: "target",
                question: "Where?",
                options: [{ label: "Local" }, { label: "Remote" }],
              },
            ],
          },
        });
      else if (kind === "async-question") {
        output({
          method: "item/completed",
          params: {
            item: {
              id: `async-${turn}`,
              type: "agentMessage",
              text: "Where?",
              questions: [{ title: "Where?", options: ["Local", "Remote"] }],
            },
          },
        });
        complete("");
      } else if (kind === "unsupported")
        output({
          id: `unsupported-${turn}`,
          method: "unsupported/request",
          params: {},
        });
      else if (kind === "detached-tool") {
        tool = spawn(process.execPath, ["-e", "setTimeout(() => {}, 60000)"], {
          detached: true,
          stdio: "ignore",
        });
        output({
          method: "item/completed",
          params: {
            item: {
              id: `tool-${turn}`,
              type: "agentMessage",
              text: `TOOL_PID=${tool.pid}`,
            },
          },
        });
      } else if (kind !== "hang") {
        output({
          method: "item/agentMessage/delta",
          params: { itemId: `item-${turn}`, delta: "partial" },
        });
        complete("Final response");
      }
      break;
    }
    case "turn/interrupt":
      tool?.kill("SIGTERM");
      output({ id: message.id, result: {} });
      complete("", "interrupted");
      break;
  }
});
