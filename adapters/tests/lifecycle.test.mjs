import test from "node:test";
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { createInterface } from "node:readline";
import { fileURLToPath } from "node:url";

test(
  "parent EOF cancels provider work before tearing down the adapter group",
  { timeout: 10000 },
  async () => {
    const bridge = fileURLToPath(new URL("../bridge.mjs", import.meta.url));
    const fixture = fileURLToPath(
      new URL("./codex-fixture.mjs", import.meta.url),
    );
    const quote = (value) => `'${value.replaceAll("'", "'\\''")}'`;
    const child = spawn(process.execPath, [bridge], {
      detached: true,
      stdio: ["pipe", "pipe", "pipe"],
    });
    const events = [];
    let toolPid;
    const exited = new Promise((resolve) => child.on("exit", resolve));
    createInterface({ input: child.stdout }).on("line", (line) =>
      events.push(JSON.parse(line)),
    );
    const send = (value) => child.stdin.write(`${JSON.stringify(value)}\n`);
    const wait = async (predicate) => {
      const deadline = Date.now() + 5000;
      while (Date.now() < deadline) {
        const result = events.find(predicate);
        if (result) return result;
        await new Promise((resolve) => setTimeout(resolve, 10));
      }
      throw new Error("Missing bridge event");
    };
    try {
      send({
        type: "start",
        transport: "codex",
        command: `${quote(process.execPath)} ${quote(fixture)}`,
        cwd: process.cwd(),
      });
      await wait((e) => e.type === "ready");
      send({ type: "send", message_id: "message", text: "detached-tool" });
      toolPid = Number(
        (await wait((e) => e.type === "text")).text.split("=")[1],
      );
      process.kill(toolPid, 0);
      // Simulate the Rust parent exiting. Killing only the bridge's process
      // group would leave this fixture's detached tool alive.
      child.stdin.end();
      await exited;
      assert.throws(() => process.kill(toolPid, 0), { code: "ESRCH" });
    } finally {
      if (toolPid) {
        try {
          process.kill(toolPid, "SIGKILL");
        } catch {}
      }
      try {
        process.kill(-child.pid, "SIGKILL");
      } catch {}
    }
  },
);
