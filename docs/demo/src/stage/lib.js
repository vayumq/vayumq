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

// ---- breeze strokes ------------------------------------------------------------------------
export const LOGO = {
  cloud: "M24 62 H90 A13 13 0 0 0 89 36 A22 22 0 0 0 47 28 A15 15 0 0 0 23 39 A11.5 11.5 0 0 0 24 62 Z",
  breeze: ["M56 56 H98 a8.5 8.5 0 1 0 -8.5 -8.5", "M6 70 H112 a10.5 10.5 0 1 0 -10.5 -10.5", "M30 83 H84 a6.5 6.5 0 1 1 -6.5 6.5"],
};
let gid = 0;
export function gradientDefs(svg) {
  const id = `br${++gid}`;
  const defs = svgEl("defs");
  defs.innerHTML = `<linearGradient id="${id}" gradientUnits="userSpaceOnUse" x1="0" y1="0" x2="128" y2="0"><stop offset="0" stop-color="#FFC46B"/><stop offset=".55" stop-color="#FF9933"/><stop offset="1" stop-color="#E8590C"/></linearGradient>
  <mask id="${id}m" maskUnits="userSpaceOnUse" x="-4000" y="-400" width="8000" height="800"><rect x="-4000" y="-400" width="8000" height="800" fill="#fff"/><path d="M56 56 H98" stroke="#000" stroke-width="15" stroke-linecap="round"/></mask>`;
  svg.append(defs);
  return id;
}
// The logo, drawn in: each breeze stroke arrives along a long lead-in from the left, then the cloud draws.
export class Logo {
  constructor(parent, { x, y, scale, lead = 1400 }) {
    this.svg = svgEl("svg", { width: 128 * scale + lead * scale, height: 104 * scale, viewBox: `${-lead} -4 ${128 + lead} 104`, style: "position:absolute;overflow:visible" });
    this.svg.style.left = px(x - lead * scale); this.svg.style.top = px(y);
    const id = gradientDefs(this.svg);
    this.cloud = svgEl("path", { d: LOGO.cloud, fill: "none", stroke: "#F1F5F9", "stroke-width": 6, "stroke-linejoin": "round", mask: `url(#${id}m)` });
    this.svg.append(this.cloud);
    this.cloudLen = this.cloud.getTotalLength ? null : 0;
    const grad = svgEl("g", { fill: "none", stroke: `url(#${id})`, "stroke-width": 7, "stroke-linecap": "round", "stroke-linejoin": "round" });
    this.lines = LOGO.breeze.map((d) => {
      const m = d.match(/^M(\d+) (\d+)/);
      const p = svgEl("path", { d: `M${-lead} ${m[2]} H${m[1]}` + d.slice(m[0].length) });
      grad.append(p);
      return { p, lead: lead + +m[1] };
    });
    this.svg.append(grad);
    parent.append(this.svg);
  }
  measure() {
    this.cloudLen = this.cloud.getTotalLength();
    for (const l of this.lines) { l.len = l.p.getTotalLength(); l.vis = l.len - l.lead; }
  }
  // k: 0..1 arrival of each line (array), c: 0..1 cloud drawn
  set(ks, c) {
    if (this.cloudLen === null || !this.lines[0].len) this.measure();
    this.lines.forEach((l, i) => {
      const k = ks[i];
      // a dash as long as the logo part slides along the lead-in and stops on the logo
      l.p.setAttribute("stroke-dasharray", `${l.vis} ${l.len * 2}`);
      l.p.setAttribute("stroke-dashoffset", -(k * l.lead));
      l.p.style.opacity = k > 0 ? 1 : 0;
    });
    this.cloud.setAttribute("stroke-dasharray", `${this.cloudLen} ${this.cloudLen}`);
    this.cloud.setAttribute("stroke-dashoffset", this.cloudLen * (1 - c));
    this.cloud.style.opacity = c > 0 ? 1 : 0;
  }
}

// Deterministic pseudo-random
export function rng(seed) {
  let s = seed >>> 0;
  return () => ((s = (s * 1664525 + 1013904223) >>> 0) / 4294967296);
}
