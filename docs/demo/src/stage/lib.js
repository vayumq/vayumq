// Small deterministic motion toolkit: every visual is a pure function of time t (seconds), so a
// frame can be rendered in any order and re-rendered identically. No CSS animations, no rAF.
import { Terminal } from "/nm/@xterm/xterm/lib/xterm.mjs";
import { WebglAddon } from "/nm/@xterm/addon-webgl/lib/addon-webgl.mjs";

export const clamp = (x, a = 0, b = 1) => Math.min(b, Math.max(a, x));
export const lerp = (a, b, k) => a + (b - a) * k;
export const prog = (t, a, b) => clamp((t - a) / (b - a)); // 0..1 between a and b
// Easing: one family (power curves), no overshoot or bounce.
export const E = {
  lin: (k) => k,
  out: (k) => 1 - (1 - k) ** 3,
  out4: (k) => 1 - (1 - k) ** 4,
  expo: (k) => (k >= 1 ? 1 : 1 - 2 ** (-10 * k)),
  in: (k) => k * k * k,
  io: (k) => (k < 0.5 ? 4 * k * k * k : 1 - (-2 * k + 2) ** 3 / 2),
  io2: (k) => (k < 0.5 ? 2 * k * k : 1 - (-2 * k + 2) ** 2 / 2),
};
// Keyframes: [[t, value, ease?], ...]; value numbers or arrays of numbers. Ease applies to the
// segment that ends at that key.
export function kf(t, keys) {
  if (t <= keys[0][0]) return keys[0][1];
  for (let i = 1; i < keys.length; i++) {
    const [t1, v1, ease = E.io] = keys[i];
    const [t0, v0] = keys[i - 1];
    if (t <= t1) {
      const k = ease((t - t0) / (t1 - t0 || 1));
      return Array.isArray(v0) ? v0.map((x, j) => lerp(x, v1[j], k)) : lerp(v0, v1, k);
    }
  }
  return keys[keys.length - 1][1];
}
// fade in over [a, a+d], out over [b-d2, b]
export const inout = (t, a, d, b, d2 = d, ease = E.out) => Math.min(ease(prog(t, a, a + d)), 1 - E.in(prog(t, b - d2, b)));

export function el(tag, props = {}, ...kids) {
  const e = document.createElement(tag);
  for (const [k, v] of Object.entries(props)) {
    if (k === "style" && typeof v === "object") Object.assign(e.style, v);
    else if (k === "html") e.innerHTML = v;
    else if (k === "class") e.className = v;
    else e.setAttribute(k, v);
  }
  for (const c of kids.flat()) if (c != null) e.append(c.nodeType ? c : document.createTextNode(c));
  return e;
}
export const svgEl = (tag, attrs = {}) => {
  const e = document.createElementNS("http://www.w3.org/2000/svg", tag);
  for (const [k, v] of Object.entries(attrs)) e.setAttribute(k, v);
  return e;
};
export const px = (n) => `${n}px`;
export const fmt = (n) => Math.round(n).toLocaleString("en-US");
export const compact = (n) => (n >= 1e6 ? `${(n / 1e6).toFixed(1)}M` : n >= 1e3 ? `${(n / 1e3).toFixed(1)}k` : String(n));
export function setStyle(e, s) { for (const k in s) e.style[k] = s[k]; }
// opacity + vertical rise, the one entrance used everywhere
export function rise(e, t, a, d = 0.7, dist = 18, out = null) {
  const k = E.expo(prog(t, a, a + d));
  let o = k;
  if (out) o = Math.min(o, 1 - E.in(prog(t, out[0], out[0] + out[1])));
  e.style.opacity = o;
  e.style.transform = `translateY(${(1 - k) * dist}px)`;
}

// ---- real console captures (frames written by capture.mjs) ----------------------------------
const indexCache = {};
export async function loadShot(name) {
  if (!indexCache[name]) indexCache[name] = await (await fetch(`/caps/${name}/index.json`)).json();
  return indexCache[name];
}
// A window showing a captured shot. cam: keyframes of [cx, cy, zoom] in capture pixels; zoom 1 = cover.
export class Clip {
  constructor(parent, shot, { x, y, w, h, bar = null, radius = 14 }) {
    this.shot = shot;
    this.box = el("div", { class: "win", style: { left: px(x), top: px(y), width: px(w), height: px(h), borderRadius: px(radius) } });
    const bh = bar ? 40 : 0;
    if (bar) this.box.append(el("div", { class: "bar", style: { height: px(bh) } }, el("i"), el("i"), el("i"), el("b", { style: { marginLeft: "8px" } }, bar)));
    this.view = el("div", { class: "view", style: { top: px(bh) } });
    this.img = el("img");
    this.view.append(this.img);
    this.box.append(this.view);
    parent.append(this.box);
    this.vw = w; this.vh = h - bh; this.cur = null;
  }
  async show(ct, cam) {
    const idx = await loadShot(this.shot);
    let i = 0, lo = 0, hi = idx.length - 1;
    while (lo <= hi) { const m = (lo + hi) >> 1; if (idx[m][1] <= ct) { i = m; lo = m + 1; } else hi = m - 1; }
    const src = `/caps/${this.shot}/${idx[i][0]}`;
    if (src !== this.cur) {
      this.cur = src;
      this.img.src = src;
      await this.img.decode().catch(() => {});
    }
    const iw = this.img.naturalWidth || 1920, ih = this.img.naturalHeight || 1080;
    const dpr = iw / 1920; // captures may be taken at devicePixelRatio 2; cameras are in CSS pixels
    const [cx, cy, z] = [cam[0] * dpr, cam[1] * dpr, cam[2]];
    const s = Math.max(this.vw / iw, this.vh / ih) * z;
    // keep the view inside the image
    const half = [this.vw / 2 / s, this.vh / 2 / s];
    const x = clamp(cx, half[0], iw - half[0]), y = clamp(cy, half[1], ih - half[1]);
    this.img.style.transform = `translate(${this.vw / 2 - x * s}px, ${this.vh / 2 - y * s}px) scale(${s})`;
  }
}

// ---- real terminal recordings (asciicast v2 from record.py), replayed in xterm.js ----------------
const castCache = {};
export async function loadCast(name) {
  if (!castCache[name]) {
    const lines = (await (await fetch(`/casts/${name}.cast`)).text()).trim().split("\n").map((l) => JSON.parse(l));
    castCache[name] = { head: lines[0], ev: lines.slice(1) };
  }
  return castCache[name];
}
export class Term {
  constructor(parent, cast, { x, y, w, h, fontSize = 20, cols, rows, bar = "terminal" }) {
    this.cast = cast;
    this.box = el("div", { class: "win", style: { left: px(x), top: px(y), width: px(w), height: px(h) } });
    const bh = bar ? 40 : 0;
    if (bar) this.box.append(el("div", { class: "bar", style: { height: px(bh) } }, el("i"), el("i"), el("i"), el("b", { style: { marginLeft: "8px" } }, bar)));
    this.host = el("div", { class: "term", style: { left: "26px", top: px(bh + 18) } });
    this.box.append(this.host);
    parent.append(this.box);
    this.opts = { fontSize, cols, rows };
    this.pos = 0; this.term = null;
  }
  async init() {
    const c = await loadCast(this.cast);
    this.ev = c.ev;
    this.term = new Terminal({
      cols: this.opts.cols || c.head.width, rows: this.opts.rows || c.head.height, fontSize: this.opts.fontSize,
      fontFamily: '"Plex Mono", "DejaVu Sans Mono", monospace', lineHeight: 1.12,
      cursorBlink: false, cursorStyle: "bar", allowTransparency: true, scrollback: 0, customGlyphs: true,
      theme: { background: "#0B1222", foreground: "#CBD5E1", cursor: "#0B1222", black: "#1E293B", brightBlack: "#64748B",
        red: "#F87171", green: "#4ADE80", yellow: "#FACC15", blue: "#60A5FA", magenta: "#C084FC", cyan: "#22D3EE", white: "#E2E8F0" },
    });
    this.term.open(this.host);
    // WebGL renderer: draws block elements (the banner art) as exact cell-sized shapes (customGlyphs)
    this.term.loadAddon(new WebglAddon({ preserveDrawingBuffer: true }));
  }
  // play the recording up to cast time ct (only forwards; seeking back replays from the start)
  async at(ct) {
    if (!this.term) await this.init();
    if (ct < this.last) { this.term.reset(); this.pos = 0; }
    this.last = ct;
    let chunk = "";
    while (this.pos < this.ev.length && this.ev[this.pos][0] <= ct) chunk += this.ev[this.pos++][2];
    if (chunk) await new Promise((r) => this.term.write(chunk, r));
  }
}

// ---- logo (paths from assets/logo-dark.svg: viewBox 0 0 401 118) -----------------------------
export const LOGO = {
  strokes: [
    "M4 21 C25 8 63 4 94 10 C111 13 122 19 122 26 C122 39 95 47 65 51 C47 54 34 58 29 64 L22 53 C17 44 35 39 61 36 C89 33 111 29 112 24 C113 18 93 15 73 16 C49 17 26 23 13 33 Z",
    "M80 50 C99 46 108 50 108 58 C108 70 88 75 71 79 C57 82 48 86 45 91 L38 81 C33 73 47 70 65 67 C82 64 96 60 96 56 C96 53 90 51 80 50 Z",
    "M78 81 C90 77 97 79 95 86 C92 96 74 98 62 111 C57 103 62 97 73 91 C81 86 84 83 78 81 Z"
  ],
  word: "M 159.625 78 L 171.875 78 L 187.875 31.4375 L 177.53125 31.4375 L 170.25 54.09375 C 168.90625 58.53125 167.46875 63.53125 165.84375 69.25 C 164.15625 63.53125 162.6875 58.53125 161.28125 54.09375 L 153.75 31.4375 L 143.28125 31.4375 Z M 198.34375 78.5625 C 203.40625 78.5625 206.25 76.5625 208 73.34375 L 208.125 73.34375 L 208.125 78 L 217.125 78 L 217.125 55.625 C 217.125 48.5625 211.9375 44.3125 202.90625 44.3125 C 193.84375 44.3125 188.46875 48.625 188.0625 55.4375 L 196.71875 55.4375 C 196.9375 52.90625 199.1875 51.15625 202.625 51.15625 C 206 51.15625 208.03125 52.84375 208.03125 55.28125 L 208.03125 55.5 C 208.03125 57.625 205.90625 57.90625 199.875 58.5 C 193 59.125 187 61.25 187 68.6875 C 187 75.28125 191.75 78.5625 198.34375 78.5625 Z M 200.90625 72.15625 C 197.8125 72.15625 195.8125 70.78125 195.8125 68.4375 C 195.8125 65.8125 198.3125 64.59375 201.46875 64.125 C 204.4375 63.65625 207.03125 63.21875 208.09375 62.625 L 208.09375 65.9375 C 208.09375 69.5 205.34375 72.15625 200.90625 72.15625 Z M 224.0625 91.0625 L 230.15625 91.0625 C 235.28125 91.0625 238.46875 88.59375 240.5625 83.09375 L 255.09375 45 L 245.53125 45 L 239.96875 61.3125 C 239.1875 63.65625 238.46875 66.0625 237.75 68.4375 C 237.0625 66.0625 236.3125 63.6875 235.5625 61.3125 L 230.03125 45 L 220.375 45 L 233.0625 77.875 L 232.15625 80.28125 C 231.28125 82.8125 230.4375 83.78125 228.25 83.78125 L 224.0625 83.78125 Z M 268.84375 78.6875 C 273.59375 78.6875 276.9375 76.5625 279.15625 72.8125 L 279.15625 78 L 288.1875 78 L 288.1875 45 L 279 45 L 279 63.34375 C 279 68.46875 276.34375 70.75 272.53125 70.75 C 268.6875 70.75 266.46875 68.40625 266.46875 63.96875 L 266.46875 45 L 257.25 45 L 257.25 65.65625 C 257.25 74 261.8125 78.6875 268.84375 78.6875 Z M 295.46875 78 L 304.90625 78 L 304.90625 55.875 C 304.90625 52.78125 304.75 47.5625 304.625 42.625 C 306.21875 47.84375 307.78125 53 308.75 55.875 L 316.71875 78 L 324.53125 78 L 332.40625 55.875 C 333.40625 52.90625 335.03125 47.40625 336.625 41.96875 C 336.5 47.09375 336.3125 52.625 336.3125 55.875 L 336.3125 78 L 345.71875 78 L 345.71875 31.4375 L 331.6875 31.4375 L 324.09375 53.125 C 323.25 55.875 321.78125 60.78125 320.65625 64.78125 C 319.53125 60.78125 318.0625 55.875 317.1875 53.125 L 309.5 31.4375 L 295.46875 31.4375 Z M 370.90625 78.75 C 373.8125 78.75 376.5625 78.25 379.0625 77.3125 L 382.65625 81.875 L 391.40625 81.875 L 384.9375 73.84375 C 389.84375 69.71875 392.875 63.125 392.875 54.75 C 392.875 39.90625 383.4375 30.6875 370.90625 30.6875 C 358.375 30.6875 348.96875 39.90625 348.96875 54.75 C 348.96875 69.5 358.375 78.75 370.90625 78.75 Z M 367.1875 62 L 373.3125 70.03125 C 372.53125 70.1875 371.75 70.25 370.90625 70.25 C 363.71875 70.25 358.65625 64.625 358.65625 54.75 C 358.65625 44.8125 363.71875 39.1875 370.90625 39.1875 C 378.09375 39.1875 383.1875 44.8125 383.1875 54.75 C 383.1875 60.125 381.6875 64.25 379.15625 66.90625 L 375.3125 62 Z M 394.84375 78",
};
// The vortex mark: each stroke sweeps in from the left (k: 0..1 per stroke).
export class Logo {
  constructor(parent, { x, y, scale }) {
    this.svg = svgEl("svg", { width: 128 * scale, height: 118 * scale, viewBox: "0 0 128 118", style: `position:absolute;left:${x}px;top:${y}px;overflow:visible` });
    const id = `lg${++gid}`;
    this.rects = LOGO.strokes.map((d, i) => {
      const clip = svgEl("clipPath", { id: `${id}c${i}` });
      const r = svgEl("rect", { x: -2, y: -2, width: 0, height: 122 });
      clip.append(r);
      this.svg.append(clip, svgEl("path", { d, fill: "#FF8700", "clip-path": `url(#${id}c${i})` }));
      return r;
    });
    parent.append(this.svg);
  }
  set(ks) {
    this.rects.forEach((r, i) => r.setAttribute("width", 132 * Math.min(1, Math.max(0, ks[i]))));
  }
}
let gid = 0;

// Deterministic pseudo-random
export function rng(seed) {
  let s = seed >>> 0;
  return () => ((s = (s * 1664525 + 1013904223) >>> 0) / 4294967296);
}
