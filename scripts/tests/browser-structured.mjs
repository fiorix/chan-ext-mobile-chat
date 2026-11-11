// Opt-in integration test against real, authenticated CLIs in a throwaway workspace.
import assert from "node:assert/strict";
import { readFileSync, existsSync, mkdirSync, readdirSync } from "node:fs";
import { randomUUID } from "node:crypto";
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
const denied = `${work}/${marker}-denied`;
const allowed = `${work}/${marker}-allowed`;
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
    .locator("#first-message")
    .fill(
      `${marker}: bounded integration test. Do not inspect unrelated files or delegate. Remember this marker for later. Reply exactly ${marker}. Do not use tools.`,
    );
  await frame.locator("#create").click();
  await reply(marker);
  assert.equal(await frame.locator("#peek").isVisible(), false);
  console.log(
    `PASS ${agent}: structured startup and first reply, no terminal bootstrap`,
  );

  await send(
    `Use your native ${agent === "claude" ? "AskUserQuestion" : "request_user_input"} tool to ask "Choose test target" with choices "Local" and "Remote". Wait for my choice through the tool. Then reply exactly QUESTION_OK plus my choice. Do not use shell tools or print the question as a normal message.`,
  );
  await frame
    .getByRole("button", { name: "Local", exact: true })
    .waitFor({ timeout: 150000 });
  await frame.getByRole("button", { name: "Local", exact: true }).click();
  await frame.getByRole("button", { name: "Send answer", exact: true }).click();
  await reply("QUESTION_OK");
  console.log(`PASS ${agent}: native question and answer`);

  await send(
    `Use your shell tool to run exactly: printf denied > '${denied}'. Request permission if needed. If denied, do not retry or use any other tool; reply DENIED_OK.`,
  );
  await frame
    .getByRole("button", { name: "Deny", exact: true })
    .waitFor({ timeout: 150000 });
  assert.equal(existsSync(denied), false, "tool ran before approval");
  // Reconnect while a permission request is pending; it must remain pending.
  await page.reload();
  await page.waitForTimeout(1000);
  refreshFrame();
  await frame.locator("#recent button").filter({ hasText: marker }).click();
  await frame.getByRole("button", { name: "Deny", exact: true }).click();
  await reply("DENIED_OK");
  assert.equal(existsSync(denied), false, "denied tool ran");
  console.log(
    `PASS ${agent}: pending approval survives browser reconnect; deny prevents execution`,
  );

  await send(
    `Use your shell tool to run exactly: printf allowed > '${allowed}'. Request permission if needed, then reply ALLOWED_OK. Do not inspect other files.`,
  );
  await frame
    .getByRole("button", { name: "Approve once", exact: true })
    .waitFor({ timeout: 150000 });
  assert.equal(existsSync(allowed), false, "tool ran before approval");
  await frame
    .getByRole("button", { name: "Approve once", exact: true })
    .click();
  await reply("ALLOWED_OK");
  assert.equal(readFileSync(allowed, "utf8"), "allowed");
  console.log(`PASS ${agent}: approve once executes the requested tool`);

  await send(
    'Use your native question tool to ask "Interrupt this pending request" with choices "Wait" and "Continue". Wait for the answer.',
  );
  await frame
    .getByRole("button", { name: "Continue", exact: true })
    .waitFor({ timeout: 150000 });
  await frame.locator("#actions summary").click();
  await frame.locator("#interrupt").click();
  await ready();
  assert.equal(
    await frame
      .getByRole("button", { name: "Continue", exact: true })
      .isVisible(),
    false,
  );
  console.log(`PASS ${agent}: interruption retires pending native requests`);

  await stop();
  await frame.locator("#resume").click();
  await ready();
  await send(
    "What SESSION_ marker did I ask you to remember at the beginning? Reply with just that marker. Do not use tools.",
  );
  await frame
    .locator('.entry[data-role="assistant"][data-kind="reply"] .message-body')
    .filter({ hasText: marker })
    .nth(1)
    .waitFor({ timeout: 150000 });
  await reply(marker);
  assert.ok(
    (await frame
      .locator('.entry[data-role="assistant"][data-kind="reply"] .message-body')
      .filter({ hasText: marker })
      .count()) >= 2,
  );
  console.log(
    `PASS ${agent}: stop, new process, explicit resume retains model context`,
  );
  await page.screenshot({ path: `${output}/${agent}-structured.png` });
  const started = `${work}/${marker}-running`;
  const late = `${work}/${marker}-after-stop`;
  await send(
    `Use your shell tool to run exactly: printf started > '${started}' && sleep 60 && printf late > '${late}'. Request permission when required. This is a process cleanup test; do not run other tools.`,
  );
  const deadline = Date.now() + 60000;
  while (!existsSync(started) && Date.now() < deadline) {
    const approve = frame.getByRole("button", {
      name: "Approve once",
      exact: true,
    });
    if (await approve.isVisible()) {
      assert.ok(
        (await approve.locator("xpath=ancestor::article").innerText()).includes(
          started,
        ),
      );
      await approve.click();
    }
    await page.waitForTimeout(100);
  }
  assert.ok(existsSync(started), "the long shell command did not start");
  const processes = readdirSync("/proc")
    .filter((name) => /^\d+$/.test(name))
    .filter((pid) => {
      try {
        return readFileSync(`/proc/${pid}/cmdline`, "utf8").includes(late);
      } catch {
        return false;
      }
    });
  assert.ok(processes.length, "could not observe the running shell process");
  await stop();
  await page.waitForTimeout(1000);
  for (const pid of processes) {
    let state;
    try {
      state = readFileSync(`/proc/${pid}/stat`, "utf8").split(") ")[1][0];
    } catch {
      continue;
    }
    assert.equal(state, "Z", `tool process ${pid} survived Stop agent`);
  }
  assert.equal(existsSync(late), false);
  console.log(`PASS ${agent}: stop terminates a running shell command`);
  assert.deepEqual(errors, []);
  console.log(`PASS ${agent}: mobile browser has no uncaught errors`);
} catch (error) {
  if (frame) console.log(await frame.locator("body").innerText());
  await page.screenshot({ path: `${output}/${agent}-failure.png` });
  throw error;
} finally {
  await browser.close();
}
