// Record the real web console with headless Chrome (CDP Page.startScreencast), frame by frame.
//
//   node capture.mjs SHOT.json OUTDIR
//
// SHOT.json: {"url": "...", "seconds": 30, "width": 1920, "height": 1080, "scale": 1,
//             "steps": [{"t": 0, "hash": "#/"}, {"t": 12, "eval": "..."}, {"t": 20, "click": "css"}]}
// Writes OUTDIR/000001.jpg ... and OUTDIR/index.json ([[file, seconds since start], ...]) so the
// video can show the frame that was on screen at any moment. Nothing is edited after capture.
import fs from "node:fs";
import path from "node:path";
import puppeteer from "puppeteer-core";

const [shotFile, out] = process.argv.slice(2);
const shot = JSON.parse(fs.readFileSync(shotFile, "utf8"));
const W = shot.width || 1920, H = shot.height || 1080, S = shot.scale || 1;
fs.mkdirSync(out, { recursive: true });

const browser = await puppeteer.launch({
  executablePath: process.env.CHROME || "/usr/bin/google-chrome",
  headless: true,
  args: [`--window-size=${W},${H}`, "--hide-scrollbars", "--force-color-profile=srgb", "--no-first-run"],
  userDataDir: path.join(out, ".profile"),
});
const page = await browser.newPage();
await page.setViewport({ width: W, height: H, deviceScaleFactor: S });
await page.emulateMediaFeatures([{ name: "prefers-color-scheme", value: shot.theme || "dark" }]);
for (const [k, v] of Object.entries(shot.localStorage || {})) {
  await page.evaluateOnNewDocument((k, v) => localStorage.setItem(k, v), k, v);
}
await page.goto(shot.url + (shot.steps?.[0]?.hash || ""), { waitUntil: "networkidle2" }).catch(() => {});
await new Promise((r) => setTimeout(r, (shot.settle || 2) * 1000));

const cdp = await page.createCDPSession();
const index = [];
let t0 = null, n = 0, pending = Promise.resolve();
cdp.on("Page.screencastFrame", (f) => {
  const ts = f.metadata.timestamp;
  if (t0 === null) t0 = ts;
  const name = String(++n).padStart(6, "0") + ".jpg";
  pending = pending.then(() => fs.promises.writeFile(path.join(out, name), Buffer.from(f.data, "base64")));
  index.push([name, +(ts - t0).toFixed(4)]);
  cdp.send("Page.screencastFrameAck", { sessionId: f.sessionId }).catch(() => {});
});
await cdp.send("Page.startScreencast", { format: "jpeg", quality: shot.quality || 90, maxWidth: W * S, maxHeight: H * S, everyNthFrame: 1 });
const start = Date.now();
for (const s of shot.steps || []) {
  const wait = s.t * 1000 - (Date.now() - start);
  if (wait > 0) await new Promise((r) => setTimeout(r, wait));
  if (s.hash && s !== shot.steps[0]) await page.evaluate((h) => { location.hash = h; }, s.hash);
  if (s.eval) await page.evaluate(s.eval).catch((e) => console.error("eval", e.message));
  if (s.click) await page.click(s.click).catch((e) => console.error("click", s.click, e.message));
  if (s.type) await page.type(s.type[0], s.type[1], { delay: 60 }).catch((e) => console.error("type", e.message));
}
const left = shot.seconds * 1000 - (Date.now() - start);
if (left > 0) await new Promise((r) => setTimeout(r, left));
await cdp.send("Page.stopScreencast");
await pending;
fs.writeFileSync(path.join(out, "index.json"), JSON.stringify(index));
await browser.close();
fs.rmSync(path.join(out, ".profile"), { recursive: true, force: true });
const fps = index.length / (index.at(-1)?.[1] || 1);
console.log(`${out}: ${index.length} frames, ${fps.toFixed(1)} fps`);
