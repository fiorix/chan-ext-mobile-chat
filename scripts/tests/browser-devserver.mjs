// Run with agent-fixture.mjs against an unpatched Chan devserver.
import assert from "node:assert/strict";
import { mkdirSync, readFileSync } from "node:fs";
import { resolve } from "node:path";

const { chromium } = await import(
  process.env.MOBILE_CHAT_PLAYWRIGHT || "playwright"
);
const url = process.env.MOBILE_CHAT_TEST_URL;
const eventFile = process.env.MOBILE_CHAT_TEST_EVENTS;
if (!url || !eventFile)
  throw new Error("Set MOBILE_CHAT_TEST_URL and MOBILE_CHAT_TEST_EVENTS.");
const out = resolve(process.env.MOBILE_CHAT_TEST_OUTPUT || "/tmp/mobile-chat-browser");
mkdirSync(out, { recursive: true });
const events = () => {
  try {
    return readFileSync(eventFile, "utf8").trim().split("\n").filter(Boolean).map(JSON.parse);
  } catch (error) {
    if (error.code === "ENOENT") return [];
    throw error;
  }
};
const spawns = () => events().filter((event) => event.event === "spawn").length;
const browser = await chromium.launch({ headless: true });
const page = await browser.newPage({ viewport: { width: 390, height: 844 } });
page.setDefaultTimeout(20000);
const errors = [];
page.on("pageerror", (error) => errors.push(error.message));
const frames = () => page.frames().filter((frame) => frame.parentFrame());
async function open() {
  await page.keyboard.press("Control+Alt+k");
  await page.getByRole("combobox", { name: "Search", exact: true }).fill("mobile chat");
  await page.keyboard.press("Enter");
  await page.waitForFunction(() => document.querySelectorAll("iframe").length > 0);
  const frame = frames().at(-1);
  await frame.locator("#create").waitFor();
  return frame;
}
async function create(frame, agent, body) {
  await frame.locator("#agent").selectOption(agent);
  await frame.locator("#first-message").fill(body);
  await frame.locator("#create").click();
}
async function send(frame, body) {
  await frame.locator("#text").fill(body);
  await frame.locator("#send").click();
}
try {
  await page.goto(url);
  await page.waitForTimeout(1000);
  const before = spawns();
  const title = `survey devserver-${Date.now()}`;
  let frame = await open();
  await create(frame, "claude", title);
  await frame.getByText("Where should we run this?", { exact: true }).waitFor();
  await frame.getByRole("button", { name: "Local", exact: true }).click();
  await frame.getByRole("button", { name: "Send answer", exact: true }).click();
  await frame.getByText("Received answer: Local", { exact: true }).waitFor();
  await frame.locator("#text").fill("saved devserver draft");
  await frame.getByText("Saved", { exact: true }).waitFor();
  await page.reload();
  await page.waitForTimeout(1000);
  frame = frames().at(-1);
  await frame.locator("#recent button").filter({ hasText: title }).click();
  await frame.locator("#text").waitFor();
  assert.equal(await frame.locator("#text").inputValue(), "saved devserver draft");
  assert.equal(spawns(), before + 1);
  console.log("PASS launch, inline answer, manual reopen, saved draft, no duplicate agent");

  const long = "L".repeat(6000);
  const readsBefore = events().filter((event) => event.event === "read" && event.body === long).length;
  await send(frame, long);
  await frame.locator('.entry[data-role="assistant"]').filter({ hasText: "Received 6000 bytes:" }).waitFor();
  assert.equal(events().filter((event) => event.event === "read" && event.body === long).length, readsBefore + 1);
  await page.screenshot({ path: `${out}/devserver-chat.png` });

  await frame.locator("#home").click();
  await create(frame, "codex", "second conversation");
  await frame.getByText("Received 19 bytes: second conversation", { exact: true }).waitFor();
  assert.equal(await frame.locator("#messages").getByText(title, { exact: true }).count(), 0);
  await frame.locator("#actions summary").click();
  await frame.locator("#stop").click();
  await frame.locator("#ended").waitFor();
  await frame.locator("#home").click();
  await frame.locator("#recent button").filter({ hasText: title }).click();
  await send(frame, "still running");
  await frame.getByText("Received 13 bytes: still running", { exact: true }).waitFor();
  assert.equal(spawns(), before + 2);
  console.log("PASS long message, conversation isolation, stop targets only its agent");
  await frame.locator("#actions summary").click();
  await frame.locator("#stop").click();
  await frame.locator("#ended").waitFor();
  assert.deepEqual(errors, []);
  console.log("PASS no browser exceptions");
} catch (error) {
  await page.screenshot({ path: `${out}/failure.png` });
  console.error(await frames().at(-1)?.locator("body").innerText());
  throw error;
} finally {
  await browser.close();
}
