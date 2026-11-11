// Private JSONL transport. Only the Rust session owner writes to stdin.
import { createInterface } from "node:readline";
import { createCodex } from "./codex.mjs";
import { createClaude } from "./claude.mjs";

const MAX_FRAME = 1024 * 1024;
let adapter;
let initializing = false;
let closing = false;
const emit = (event) => process.stdout.write(`${JSON.stringify(event)}\n`);
const fail = (error) => {
  if (closing) return;
  emit({
    type: "fatal",
    message: String(error?.message ?? error).slice(0, 16384),
  });
  shutdown(1);
};
async function shutdown(code = 0) {
  if (closing) return;
  closing = true;
  process.stdin.destroy();
  // Providers own tool processes that may have their own process groups.
  // Let their interrupt path clean those up before terminating our group.
  let timer;
  try {
    await Promise.race([
      adapter?.close(),
      new Promise((resolve) => {
        timer = setTimeout(resolve, 5000);
      }),
    ]);
  } catch {
  } finally {
    clearTimeout(timer);
  }
  process.exitCode = code;
  // The Rust parent makes this process the group leader. EOF also reaches
  // here when that parent crashes, so its tools must not become orphans.
  try {
    process.kill(-process.pid, "SIGTERM");
  } catch {}
  setTimeout(() => {
    try {
      process.kill(-process.pid, "SIGKILL");
    } catch {}
    process.exit(code);
  }, 200);
}
process.on("SIGTERM", () => shutdown());
process.on("SIGINT", () => shutdown());
process.on("uncaughtException", fail);
process.on("unhandledRejection", fail);
const lines = createInterface({ input: process.stdin, crlfDelay: Infinity });
lines.on("close", () => shutdown());
lines.on("line", (line) => {
  if (closing) return;
  if (Buffer.byteLength(line) > MAX_FRAME)
    return fail(new Error("Adapter input exceeds 1 MiB"));
  void dispatch(JSON.parse(line)).catch(fail);
});
async function dispatch(command) {
  if (command.type === "start") {
    if (initializing) throw new Error("Adapter already started");
    initializing = true;
    const create = { codex: createCodex, claude: createClaude }[
      command.transport
    ];
    if (!create) throw new Error("Unknown structured provider");
    adapter = await create(command, emit, fail);
    if (command.catalog_only) {
      emit({ type: "models", models: adapter.models });
      await shutdown();
      return;
    }
    emit({
      type: "ready",
      session_id: adapter.sessionId,
      models: adapter.models,
    });
    return;
  }
  if (!adapter) throw new Error("Adapter is not ready");
  switch (command.type) {
    case "stop":
      await shutdown();
      break;
    case "send":
      await adapter.send(command);
      break;
    case "answer":
      await adapter.answer(command);
      break;
    case "interrupt":
      await adapter.interrupt();
      break;
    default:
      throw new Error(`Unknown adapter operation: ${command.type}`);
  }
}
