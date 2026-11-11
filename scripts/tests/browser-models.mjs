// Opt-in integration test against real, authenticated CLIs in a throwaway workspace.
import assert from "node:assert/strict";
import { readFileSync, existsSync, mkdirSync, readdirSync } from "node:fs";
import { randomUUID } from "node:crypto";
import { homedir } from "node:os";
import { join } from "node:path";
const { chromium } = await import(
  process.env.MOBILE_CHAT_PLAYWRIGHT || "playwright"
);
const agent = process.argv[2];
assert.ok(["claude", "codex"].includes(agent));
const url =
  process.env.MOBILE_CHAT_TEST_URL ||
  readFileSync(process.env.MOBILE_CHAT_TEST_URL_FILE, "utf8").trim();
const output =
  process.env.MOBILE_CHAT_TEST_OUTPUT || "/tmp/mobile-chat-structured";
const work = process.env.MOBILE_CHAT_TEST_WORK;
assert.ok(
  work,
  "Set MOBILE_CHAT_TEST_WORK to an isolated, writable test directory",
);
mkdirSync(output, { recursive: true });
const marker = `SESSION_${randomUUID().replaceAll("-", "")}`;
const browser = await chromium.launch({ headless: true });
const page = await browser.newPage({ viewport: { width: 390, height: 844 } });
page.setDefaultTimeout(20000);
const errors = [];
page.on("pageerror", (e) => errors.push(e.message));
let frame;
const refreshFrame = () => {
  frame = page
    .frames()
    .filter((f) => f.parentFrame())
    .at(-1);
};
const ready = () =>
  frame
    .locator("#status")
    .filter({ hasText: "Ready" })
    .waitFor({ timeout: 150000 });
async function send(text) {
  await frame.locator("#text").fill(text);
  await frame.locator("#send").click();
}
async function reply(text) {
  await frame
    .locator('.entry[data-role="assistant"][data-kind="reply"] .message-body')
    .filter({ hasText: text })
    .last()
    .waitFor({ timeout: 150000 });
  await ready();
}
async function stop() {
  await frame.locator("#actions summary").click();
  await frame.locator("#stop").click();
  await frame.locator("#ended").waitFor();
}
function savedConversation() {
  for (const owner of readdirSync(`${work}/home/mobile-chat`)) {
    const directory = `${work}/home/mobile-chat/${owner}`;
    for (const name of readdirSync(directory)) {
      if (!name.endsWith(".json") || name.endsWith(".agent.json")) continue;
      const data = JSON.parse(readFileSync(`${directory}/${name}`, "utf8"));
      if (data.title?.includes(marker)) return data;
    }
  }
  throw new Error("Conversation was not persisted");
}
function providerModels(sessionId) {
  let file;
  if (agent === "claude") {
    const project = `${work}/workspace`.replaceAll(/[^a-zA-Z0-9]/g, "-");
    file = join(homedir(), ".claude/projects", project, `${sessionId}.jsonl`);
  } else {
    const root = join(homedir(), ".codex/sessions");
    file = readdirSync(root, { recursive: true }).find((name) =>
      name.endsWith(`${sessionId}.jsonl`),
    );
    assert.ok(file, "Codex session log was not found");
    file = join(root, file);
  }
  return readFileSync(file, "utf8")
    .trim()
    .split("\n")
    .map((line) => JSON.parse(line))
    .map((entry) =>
      agent === "claude"
        ? entry.message?.model
        : entry.type === "turn_context"
          ? entry.payload.model
          : null,
    )
    .filter(Boolean);
}
try {
  await page.goto(url);
  await page.waitForTimeout(1000);
  await page.keyboard.press("Control+Alt+k");
  await page
    .getByRole("combobox", { name: "Search", exact: true })
    .fill("mobile chat");
  await page.keyboard.press("Enter");
  await page.waitForTimeout(1000);
  refreshFrame();
  await frame.locator("#agent").selectOption(agent);
  await frame
    .locator('#model option:not([value=""])')
    .first()
    .waitFor({ state: "attached", timeout: 60000 });
  const choices = await frame
    .locator("#model option")
    .evaluateAll((options) =>
      options.map((option) => option.value).filter(Boolean),
    );
  console.log(`${agent} catalog: ${choices.join(", ")}`);
  const preferred =
    agent === "claude" ? ["sonnet", "haiku"] : ["gpt-6-astra", "gpt-6.1-sol"];
  const first = choices.includes(preferred[0]) ? preferred[0] : choices[0];
  const second = choices.includes(preferred[1])
    ? preferred[1]
    : choices.find((choice) => choice !== first);
  assert.ok(
    second,
    "Two distinct models are required for this integration test",
  );
  await frame.locator("#model").selectOption(first);
  await page.screenshot({ path: `${output}/${agent}-model-picker.png` });
  await frame
    .locator("#first-message")
    .fill(
      `${marker}: Remember this marker. Reply exactly ${marker}. Do not use tools, inspect files, or delegate.`,
    );
  await frame.locator("#create").click();
  await reply(marker);
  const initial = savedConversation();
  assert.equal(initial.agent.model, first);
  const sessionId = initial.run.session_id;
  assert.ok(sessionId);
  const before = providerModels(sessionId);
  assert.ok(before.length);
  console.log(
    `PASS ${agent}: discovered catalog, selected ${first}, provider used ${before.at(-1)}`,
  );
  const csOutput = `${work}/workspace/${marker}-cs.json`;
  const chanOutput = `${work}/workspace/${marker}-chan.json`;
  await send(
    `Run exactly this shell command using your shell tool: cs pane list --json > '${csOutput}' && chan shell pane list --json > '${chanOutput}'. Keep the inherited environment. Do not set CHAN variables, change permissions, or use other commands. If approval is needed, wait for it. Once successful, reply CHAN_OK.`,
  );
  const deadline = Date.now() + 150000;
  while (Date.now() < deadline) {
    const approve = frame
      .getByRole("button", { name: "Approve once", exact: true })
      .first();
    if (await approve.isVisible()) {
      const request = await approve
        .locator("xpath=ancestor::article")
        .innerText();
      assert.ok(
        request.includes(marker),
        "Unexpected tool request during control socket test",
      );
      await approve.click();
    }
    if (existsSync(chanOutput) && readFileSync(chanOutput, "utf8").trim())
      break;
    await page.waitForTimeout(100);
  }
  for (const path of [csOutput, chanOutput]) {
    assert.ok(existsSync(path), `Missing Chan command output: ${path}`);
    const result = JSON.parse(readFileSync(path, "utf8"));
    assert.equal(
      result.windowId,
      initial.run.window_id,
      "Command reached a different Chan window",
    );
  }
  await reply("CHAN_OK");
  console.log(
    `PASS ${agent}: cs and chan shell reached this conversation's window`,
  );
  await frame.locator("#session-model").selectOption(second);
  await frame.locator("#session-model:not(:disabled)").waitFor();
  assert.equal(await frame.locator("#session-model").inputValue(), second);
  await page.reload();
  await page.waitForTimeout(1000);
  refreshFrame();
  await frame.locator("#recent button").filter({ hasText: marker }).click();
  await ready();
  assert.equal(await frame.locator("#session-model").inputValue(), second);
  assert.equal(savedConversation().run.session_id, sessionId);
  await send(
    "Reply SWITCHED_OK followed by the marker I asked you to remember. Do not use tools.",
  );
  // A running turn must lock the control, including after browser reconnect.
  await frame.locator("#session-model:disabled").waitFor();
  await reply("SWITCHED_OK");
  assert.ok(
    (
      await frame.locator('.entry[data-kind="reply"]').last().innerText()
    ).includes(marker),
  );
  const after = providerModels(sessionId);
  assert.notEqual(
    after.at(-1),
    before.at(-1),
    "Provider kept using the first model",
  );
  assert.ok(
    after.at(-1).includes(second),
    `Provider used ${after.at(-1)} instead of ${second}`,
  );
  assert.equal(savedConversation().agent.model, second);
  await page.screenshot({ path: `${output}/${agent}-model-switch.png` });
  const overflow = await frame.evaluate(
    () => document.documentElement.scrollWidth > innerWidth,
  );
  assert.equal(overflow, false, "Mobile picker overflowed the viewport");
  console.log(
    `PASS ${agent}: switched to ${second}, retained context and selection after reload; provider used ${after.at(-1)}`,
  );
  await stop();
  await frame.locator("#resume").click();
  await ready();
  assert.equal(await frame.locator("#session-model").inputValue(), second);
  await send("Reply RESUMED_OK. Do not use tools.");
  await reply("RESUMED_OK");
  assert.ok(providerModels(sessionId).at(-1).includes(second));
  await stop();
  assert.deepEqual(errors, []);
  console.log(`PASS ${agent}: resumed with saved model; no browser errors`);
} catch (error) {
  if (frame) console.log(await frame.locator("body").innerText());
  await page.screenshot({ path: `${output}/${agent}-models-failure.png` });
  throw error;
} finally {
  await browser.close();
}
