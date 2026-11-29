// Render a cut frame by frame: headless Chrome draws stage/index.html at time t, CDP takes a PNG,
// and the PNGs are piped into ffmpeg (pinned Docker image) for encoding.
//
//   node render.mjs CUT W H FPS OUT.mp4 [--crf 20] [--from S] [--to S]
//   node render.mjs CUT W H --stills DIR t1 t2 ...      PNG stills for checking
//   node render.mjs CUT W H FPS OUT.webp|OUT.gif ...     (hero) other encoders, see FF below
import fs from "node:fs";
import http from "node:http";
import path from "node:path";
import { spawn } from "node:child_process";
import puppeteer from "puppeteer-core";

const SRC = path.dirname(new URL(import.meta.url).pathname);
const REPO = path.resolve(SRC, "../../..");
const CAPS = process.env.CAPS || "/var/tmp/vayu-video/caps";
const FFMPEG = "jrottenberg/ffmpeg:7.1-ubuntu";
const roots = { "/stage/": path.join(SRC, "stage"), "/nm/": path.join(SRC, "node_modules"), "/caps/": CAPS,
  "/casts/": path.join(REPO, "docs/demo/captures"), "/repo/": REPO };
const types = { ".html": "text/html", ".js": "text/javascript", ".mjs": "text/javascript", ".css": "text/css", ".json": "application/json",
  ".woff2": "font/woff2", ".png": "image/png", ".jpg": "image/jpeg", ".svg": "image/svg+xml", ".cast": "text/plain" };
const server = http.createServer((req, res) => {
  const u = decodeURIComponent(req.url.split("?")[0]);
  let file = u === "/numbers.json" ? path.join(REPO, "docs/demo/numbers.json") : null;
  for (const [p, dir] of Object.entries(roots)) if (!file && u.startsWith(p)) file = path.join(dir, u.slice(p.length));
  fs.readFile(file || "/nonexistent", (err, data) => {
    if (err) { res.writeHead(404); res.end(); return; }
    res.writeHead(200, { "content-type": types[path.extname(file)] || "application/octet-stream" });
    res.end(data);
  });
});
await new Promise((r) => server.listen(0, "127.0.0.1", r));
const port = server.address().port;

const args = process.argv.slice(2);
const [cut, W, H] = [args[0], +args[1], +args[2]];
const opt = (k, d) => { const i = args.indexOf(k); return i >= 0 ? args[i + 1] : d; };

const browser = await puppeteer.launch({ executablePath: process.env.CHROME || "/usr/bin/google-chrome", headless: true,
  args: [`--window-size=${W},${H}`, "--hide-scrollbars", "--force-color-profile=srgb", "--font-render-hinting=none", "--disable-lcd-text", "--disable-gpu-compositing", "--use-angle=swiftshader", "--enable-unsafe-swiftshader"] });
const page = await browser.newPage();
page.on("console", (m) => m.type() === "error" && console.error("page:", m.text()));
page.on("pageerror", (e) => console.error("page error:", e.message));
page.on("response", (r) => r.status() >= 400 && console.error("http", r.status(), r.url()));
await page.setViewport({ width: W, height: H, deviceScaleFactor: 1 });
await page.goto(`http://127.0.0.1:${port}/stage/index.html?cut=${cut}&w=${W}&h=${H}`);
await page.waitForFunction("window.__ready === true", { timeout: 120000 });
const duration = await page.evaluate("window.__duration");
const cdp = await page.createCDPSession();
const shot = async (t) => {
  await page.evaluate((t) => window.__seek(t), t);
  const { data } = await cdp.send("Page.captureScreenshot", { format: "png", optimizeForSpeed: true });
  return Buffer.from(data, "base64");
};

if (args[3] === "--stills") {
  const dir = args[4];
  fs.mkdirSync(dir, { recursive: true });
  for (const t of args.slice(5).map(Number)) fs.writeFileSync(path.join(dir, `${cut}-${W}x${H}-${t.toFixed(2)}.png`), await shot(t));
  console.log(`${cut}: ${duration.toFixed(2)} s, stills in ${dir}`, JSON.stringify(await page.evaluate("window.__scenes")));
} else {
  const fps = +args[3], out = path.resolve(args[4]);
  fs.mkdirSync(path.dirname(out), { recursive: true }); // before docker -v, or Docker creates it as root
  const from = +opt("--from", 0), to = +opt("--to", duration);
  const crf = opt("--crf", "20");
  const ext = path.extname(out);
  const enc = ext === ".webp"
    ? ["-c:v", "libwebp_anim", "-lossless", "0", "-quality", opt("--q", "70"), "-compression_level", "6", "-loop", "0", "-an"]
    : ext === ".gif"
      ? ["-vf", `fps=${fps},split[a][b];[a]palettegen=max_colors=96:stats_mode=diff[p];[b][p]paletteuse=dither=bayer:bayer_scale=4:diff_mode=rectangle`, "-loop", "0"]
      : ["-c:v", "libx264", "-preset", "slow", "-crf", crf, "-pix_fmt", "yuv420p", "-profile:v", "high", "-tune", "animation",
         "-vf", "scale=out_color_matrix=bt709:out_range=tv", "-colorspace", "bt709", "-color_primaries", "bt709", "-color_trc", "bt709",
         "-x264-params", `keyint=${fps * 2}`, "-movflags", "+faststart", "-an"];
  const ff = spawn("docker", ["run", "-i", "--rm", "--user", `${process.getuid()}:${process.getgid()}`, "-v", `${path.dirname(out)}:/out`, FFMPEG,
    "-hide_banner", "-loglevel", "error", "-y", "-f", "image2pipe", "-framerate", String(fps), "-c:v", "png", "-i", "-", ...enc, `/out/${path.basename(out)}`],
    { stdio: ["pipe", "inherit", "inherit"] });
  const n = Math.round((to - from) * fps);
  const t0 = Date.now();
  for (let i = 0; i < n; i++) {
    const buf = await shot(from + i / fps);
    if (!ff.stdin.write(buf)) await new Promise((r) => ff.stdin.once("drain", r));
    if (i % (fps * 5) === 0) process.stdout.write(`\r${cut} ${W}x${H}: ${i}/${n} frames, ${((Date.now() - t0) / 1000).toFixed(0)} s`);
  }
  ff.stdin.end();
  await new Promise((r) => ff.on("close", r));
  console.log(`\n${out}: ${n} frames, ${(n / fps).toFixed(2)} s, ${(fs.statSync(out).size / 1e6).toFixed(2)} MB`);
}
await browser.close();
server.close();
