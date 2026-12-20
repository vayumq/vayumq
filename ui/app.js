/* SPDX-License-Identifier: AGPL-3.0-only */
/* Copyright (c) 2026 Cubiconix Technologies Private Limited */
// VayuMQ console. Preact + htm, no build step: this file is served as-is from the binary.
import { h, render } from "./vendor/preact.mjs";
import { useState, useEffect, useLayoutEffect, useRef, useMemo } from "./vendor/hooks.mjs";
import htm from "./vendor/htm.mjs";
const html = htm.bind(h);

// ---- formatting -----------------------------------------------------------------
const nf = new Intl.NumberFormat();
const int = (n) => (n == null ? "–" : nf.format(Math.round(n)));
// "Numbers" in Settings → Display: short (12.3k) or full (12,345).
const compact = (n) => (prefs.numbers === "full" && n != null && Math.abs(n) >= 1000 ? int(n) : shortNum(n));
function shortNum(n) {
  if (n == null) return "–";
  const a = Math.abs(n);
  if (a < 10 && n % 1) return n.toFixed(1).replace(/\.0$/, "");
  if (a < 1000) return String(Math.round(n));
  const f = (x, d) => x.toFixed(d).replace(/\.0+$/, "");
  if (a < 1e6) return f(n / 1e3, a < 1e4 ? 2 : a < 1e5 ? 1 : 0) + "k";
  if (a < 1e9) return f(n / 1e6, a < 1e7 ? 2 : 1) + "M";
  return f(n / 1e9, 2) + "G";
}
function bytesParts(n) {
  if (n == null) return ["–", ""];
  const u = ["B", "KiB", "MiB", "GiB", "TiB"];
  let i = 0;
  while (Math.abs(n) >= 1024 && i < u.length - 1) { n /= 1024; i++; }
  return [i === 0 ? String(Math.round(n)) : n.toFixed(n < 10 ? 2 : n < 100 ? 1 : 0), u[i]];
}
const bytes = (n) => (n == null ? "–" : bytesParts(n).join(" "));
function dur(s) {
  s = Math.max(0, Math.round(s));
  const d = Math.floor(s / 86400), h_ = Math.floor((s % 86400) / 3600), m = Math.floor((s % 3600) / 60);
  if (d) return `${d}d ${h_}h`;
  if (h_) return `${h_}h ${m}m`;
  if (m) return `${m}m ${s % 60}s`;
  return `${s}s`;
}
const ms = (v) => (v == null ? "–" : v < 10 ? v.toFixed(2) : v < 100 ? v.toFixed(1) : String(Math.round(v)));
const tz = () => (prefs.tz === "utc" ? { timeZone: "UTC" } : {});
const time = (t) => new Date(t).toLocaleString(undefined, { month: "short", day: "2-digit", hour: "2-digit", minute: "2-digit", second: "2-digit", hour12: false, ...tz() }) + (prefs.tz === "utc" ? " UTC" : "");
const clock = (t) => new Date(t).toLocaleTimeString(undefined, { hour12: false, ...tz() });
function msHuman(v) {
  if (v == null) return "–";
  const n = Number(v);
  if (n < 0 || n >= 9.2e18) return "forever";
  if (n === 0) return "0";
  if (n % 86400000 === 0) return `${n / 86400000} d`;
  if (n % 3600000 === 0) return `${n / 3600000} h`;
  if (n % 60000 === 0) return `${n / 60000} min`;
  if (n % 1000 === 0) return `${n / 1000} s`;
  return `${int(n)} ms`;
}
const retention = msHuman;
// Short distance in time for axes and "next" values: 45 s, 15 min, 1.5 h, 2 d.
function soon(msv) {
  const s = Math.max(0, msv / 1000), f = (x) => String(+x.toFixed(x < 10 ? 1 : 0));
  return s < 60 ? `${Math.round(s)} s` : s < 3600 ? `${Math.round(s / 60)} min` : s < 86400 ? `${f(s / 3600)} h` : `${f(s / 86400)} d`;
}
const plural = (n, one, many = one + "s") => `${int(n)} ${n === 1 ? one : many}`;

// ---- data -----------------------------------------------------------------------
// The cluster is part of the page URL (/?cluster=prod#/topics/orders), so links can be shared
// and every API call names it. Session, settings and the cluster list are console-wide.
const CLUSTER = new URLSearchParams(location.search).get("cluster") || "";
const CONSOLE_WIDE = /^\/api\/(session|login|logout|settings|clusters|features)/;
const withC = (path) => (!CLUSTER || CONSOLE_WIDE.test(path) ? path : `${path}${path.includes("?") ? "&" : "?"}cluster=${encodeURIComponent(CLUSTER)}`);
const clusterHref = (id, hash = location.hash) => `?cluster=${encodeURIComponent(id)}${hash || "#/"}`;
async function api(path, opts = {}) {
  const r = await fetch(withC(path), { ...opts, headers: opts.body ? { "content-type": "application/json" } : {} });
  const body = await r.json().catch(() => ({}));
  if (r.status === 401 && !path.startsWith("/api/login")) location.reload(); // session ended: back to the login form
  if (!r.ok) throw new Error(body.error || `${r.status} ${r.statusText}`);
  return body;
}
function useApi(path, every = 0) {
  const [state, set] = useState({ data: null, error: null });
  const [tick, setTick] = useState(0);
  useEffect(() => {
    if (!path) return;
    let live = true;
    api(path).then((data) => live && set({ data, error: null }), (e) => live && set((s) => ({ data: s.data, error: e.message })));
    const t = every && setTimeout(() => setTick((n) => n + 1), every * REFRESH[prefs.refresh]);
    return () => { live = false; clearTimeout(t); };
  }, [path, tick]);
  return [state.data, state.error, () => setTick((n) => n + 1)];
}

// Live samples from /api/events (1/s), shared by every component that subscribes.
const live = { samples: [], connected: false, subs: new Set() };
const LIVE_MAX = 300;
function connectLive() {
  const es = new EventSource(withC("/api/events"));
  const emit = () => live.subs.forEach((f) => f());
  es.addEventListener("history", (e) => { live.samples = JSON.parse(e.data); live.connected = true; emit(); });
  es.onmessage = (e) => {
    live.samples.push(JSON.parse(e.data));
    if (live.samples.length > LIVE_MAX) live.samples.shift();
    live.connected = true;
    emit();
  };
  es.onerror = () => { live.connected = false; emit(); };
}
function useLive() {
  const [, force] = useState(0);
  useEffect(() => { const f = () => force((n) => n + 1); live.subs.add(f); return () => live.subs.delete(f); }, []);
  return live;
}
const last = () => live.samples[live.samples.length - 1];

// ---- routing --------------------------------------------------------------------
function parseHash() {
  const [path, q] = location.hash.replace(/^#/, "").split("?");
  const parts = (path || "/").split("/").filter(Boolean).map(decodeURIComponent);
  return { parts, query: Object.fromEntries(new URLSearchParams(q || "")) };
}
function useRoute() {
  const [r, set] = useState(parseHash());
  useEffect(() => { const f = () => set(parseHash()); addEventListener("hashchange", f); return () => removeEventListener("hashchange", f); }, []);
  return r;
}
const go = (path) => { location.hash = path; };
const enc = encodeURIComponent;

// ---- theme ----------------------------------------------------------------------
const store = { get: (k) => { try { return localStorage.getItem(k); } catch { return null; } }, set: (k, v) => { try { localStorage.setItem(k, v); } catch {} } };
function effectiveTheme() {
  const t = document.documentElement.dataset.theme;
  return t || (matchMedia("(prefers-color-scheme: dark)").matches ? "dark" : "light");
}
// Settings → Display: kept per viewer in this browser.
const PREFS = { theme: store.get("theme") || "system", motion: "on", refresh: "normal", numbers: "short", tz: "local" };
let prefs = PREFS;
try { prefs = { ...PREFS, ...JSON.parse(store.get("prefs") || "{}") }; } catch {}
const REFRESH = { fast: 0.5, normal: 1, slow: 3 };
function applyPrefs() {
  const d = document.documentElement.dataset;
  if (prefs.theme === "system") delete d.theme; else d.theme = prefs.theme;
  d.motion = prefs.motion;
}
applyPrefs();
function setPref(k, v) {
  prefs = { ...prefs, [k]: v };
  store.set("prefs", JSON.stringify(prefs));
  applyPrefs();
  cssCache.clear();
  dispatchEvent(new Event("themechange"));
  dispatchEvent(new Event("prefs"));
}
const toggleTheme = () => setPref("theme", effectiveTheme() === "dark" ? "light" : "dark");
// Colour tokens are read every frame by the canvases; cache them and drop the cache when the theme changes.
const cssCache = new Map();
const css = (name) => {
  let v = cssCache.get(name);
  if (v === undefined) { v = getComputedStyle(document.documentElement).getPropertyValue(name).trim(); cssCache.set(name, v); }
  return v;
};
new MutationObserver(() => cssCache.clear()).observe(document.documentElement, { attributes: true });
matchMedia("(prefers-color-scheme: dark)").addEventListener("change", () => cssCache.clear());
// Live canvases redraw at most ~30 times a second: smooth enough, half the CPU of 60.
const FRAME_MS = 32;
const CHART_MS = 100;
function alpha(hex, a) {
  const m = /^#?([0-9a-f]{6})$/i.exec(hex);
  if (!m) return hex;
  const n = parseInt(m[1], 16);
  return `rgba(${n >> 16},${(n >> 8) & 255},${n & 255},${a})`;
}

// ---- icons (24px grid, stroked) ------------------------------------------------
const svg = (d) => html`<svg viewBox="0 0 24 24" aria-hidden="true">${d}</svg>`;
const I = {
  overview: svg(html`<path d="M3 9h11c3 0 3.5-4 1-4.5M3 14h15c3 0 3 4.5.5 4.5M3 19h6"/>`),
  topics: svg(html`<path d="M4 6.5h16M4 12h16M4 17.5h10"/>`),
  messages: svg(html`<rect x="3.5" y="4.5" width="17" height="15" rx="2.5"/><path d="M7.5 9.5h9M7.5 13.5h5.5"/>`),
  groups: svg(html`<circle cx="8.5" cy="9" r="3"/><circle cx="16.5" cy="10" r="2.5"/><path d="M3 19c.6-3 2.8-4.5 5.5-4.5S13.4 16 14 19M14.5 15.2c2.6-.6 5 .7 5.8 3.8"/>`),
  schedule: svg(html`<circle cx="12" cy="12" r="8.5"/><path d="M12 7.5V12l3.2 2"/>`),
  security: svg(html`<path d="M12 3.2l7.5 3v5.3c0 4.6-3.2 8.2-7.5 9.4-4.3-1.2-7.5-4.8-7.5-9.4V6.2z"/><path d="M9 12l2.2 2.2L15.2 10"/>`),
  connect: svg(html`<path d="M9 15l6-6M10.5 6.5l1.8-1.8a4 4 0 015.7 5.7l-1.8 1.8M13.5 17.5l-1.8 1.8a4 4 0 01-5.7-5.7l1.8-1.8"/>`),
  search: svg(html`<circle cx="11" cy="11" r="6.5"/><path d="M16 16l4 4"/>`),
  sun: svg(html`<circle cx="12" cy="12" r="4"/><path d="M12 2.5v2M12 19.5v2M2.5 12h2M19.5 12h2M5.3 5.3l1.4 1.4M17.3 17.3l1.4 1.4M5.3 18.7l1.4-1.4M17.3 6.7l1.4-1.4"/>`),
  moon: svg(html`<path d="M19.5 14.5A8 8 0 019.5 4.5a8 8 0 1010 10z"/>`),
  menu: svg(html`<path d="M4 7h16M4 12h16M4 17h16"/>`),
  close: svg(html`<path d="M6 6l12 12M18 6L6 18"/>`),
  logout: svg(html`<path d="M14.5 4H18a2 2 0 012 2v12a2 2 0 01-2 2h-3.5M10 16l-4-4 4-4M6 12h10"/>`),
  check: svg(html`<path d="M5 12.5l4.5 4.5L19 7.5"/>`),
  alert: svg(html`<path d="M12 3.8l9 15.7H3z"/><path d="M12 10v4M12 17v.2"/>`),
  copy: svg(html`<rect x="8.5" y="8.5" width="11" height="11" rx="2"/><path d="M15.5 8.5V6A1.5 1.5 0 0014 4.5H6A1.5 1.5 0 004.5 6v8A1.5 1.5 0 006 15.5h2.5"/>`),
  plus: svg(html`<path d="M12 5v14M5 12h14"/>`),
  user: svg(html`<circle cx="12" cy="8.5" r="3.5"/><path d="M5 20c.8-3.6 3.6-5.5 7-5.5s6.2 1.9 7 5.5"/>`),
  chev: svg(html`<path d="M9.5 6l6 6-6 6"/>`),
  disk: svg(html`<ellipse cx="12" cy="6.5" rx="7.5" ry="3"/><path d="M4.5 6.5v11c0 1.7 3.4 3 7.5 3s7.5-1.3 7.5-3v-11M4.5 12c0 1.7 3.4 3 7.5 3s7.5-1.3 7.5-3"/>`),
  bolt: svg(html`<path d="M13 3L5 13.5h6L10.5 21 19 10.5h-6z"/>`),
  brokers: svg(html`<rect x="4" y="4" width="16" height="6.5" rx="2"/><rect x="4" y="13.5" width="16" height="6.5" rx="2"/><path d="M8 7.25h.01M8 16.75h.01M12 7.25h4M12 16.75h4"/>`),
  settings: svg(html`<path d="M4 7h9M17 7h3M4 17h3M11 17h9"/><circle cx="15" cy="7" r="2.2"/><circle cx="9" cy="17" r="2.2"/>`),
  play: svg(html`<path d="M8 5.5v13l10.5-6.5z"/>`),
  pause: svg(html`<path d="M8.5 5.5v13M15.5 5.5v13"/>`),
  download: svg(html`<path d="M12 4v11M7.5 10.5L12 15l4.5-4.5M5 19.5h14"/>`),
  link: svg(html`<path d="M10 14a4.5 4.5 0 006.4 0l2.6-2.6a4.5 4.5 0 00-6.4-6.4L11.4 6.2M14 10a4.5 4.5 0 00-6.4 0L5 12.6A4.5 4.5 0 0011.4 19l1.2-1.2"/>`),
  trash: svg(html`<path d="M5 7h14M10 7V5h4v2M7 7l1 12.5h8L17 7"/>`),
  edit: svg(html`<path d="M5 19l1-4L16 5l3 3L9 18z"/><path d="M14 7l3 3"/>`),
  schemas: svg(html`<path d="M9 4.5C7 4.5 6.5 5.5 6.5 7v2.5c0 1.2-.8 2-2 2.5 1.2.5 2 1.3 2 2.5V17c0 1.5.5 2.5 2.5 2.5M15 4.5c2 0 2.5 1 2.5 2.5v2.5c0 1.2.8 2 2 2.5-1.2.5-2 1.3-2 2.5V17c0 1.5-.5 2.5-2.5 2.5"/>`),
  rewind: svg(html`<path d="M4 12a8 8 0 108-8 8.2 8.2 0 00-5.7 2.4L4 8.5M4 4v4.5h4.5"/>`),
};
// Scheduled is a VayuMQ screen: listed only when the cluster runs VayuMQ.
const kindOf = (info) => (info && info.kind) || (clusters.find((c) => c.id === currentCluster()) || {}).kind;
const screensFor = (info) => SCREENS.filter((x) => x[0] !== "schedule" || kindOf(info) === "vayumq");
const SCREENS = [
  ["overview", "Overview", "/"],
  ["topics", "Topics", "/topics"],
  ["messages", "Messages", "/messages"],
  ["groups", "Consumer groups", "/groups"],
  ["schemas", "Schemas", "/schemas"],
  ["brokers", "Brokers", "/brokers"],
  ["schedule", "Scheduled", "/schedule"],
  ["security", "Security", "/security"],
  ["connect", "Connect", "/connect"],
  ["settings", "Settings", "/settings"],
];
// One sentence under each screen's title: what am I looking at?
const LEDE = {
  overview: "Live health of this cluster: what's flowing in and out, which readers are behind, and anything that needs attention.",
  topics: "Every topic in the cluster: how much it holds, how long it keeps data, and how busy it is right now.",
  topic: "One topic: its partitions, where each reader is, its messages and its settings.",
  messages: "Read messages without joining a consumer group. Filters run on the server, so they search far more than one screen.",
  groups: "Apps that read topics together (a group.id), and how far behind each one is.",
  group: "Where this group has read up to in each partition, whether it is catching up, and who is reading.",
  schemas: "Schemas in the Schema Registry: each subject's versions, how it may change, and what it refers to.",
  subject: "One subject: its versions, the differences between them, and its compatibility rule.",
  brokers: "The servers that make up this cluster: what each one leads, how much it stores, and its settings.",
  schedule: "Messages waiting to be delivered later, and when each one is due.",
  security: "Who may connect and what each user may do. ACLs are the rules; Kafka-compatible clusters enforce them.",
  connect: "Copy-paste settings to point apps, command-line tools and AI agents at this cluster.",
  settings: "The clusters this console connects to, how it looks, and what it hides from view.",
};
// Shown in place of panels that need VayuMQ internals the Kafka protocol doesn't carry.
const VAYU = {
  schedule: ["Scheduled messages", "Send a message now and have VayuMQ deliver it later: retries with backoff, reminders, timeouts."],
};

// ---- chart ----------------------------------------------------------------------
// Overlaid area series on canvas. Scrolls continuously between 1 s samples (linear: it is
// constant motion), or steps once per sample when the viewer prefers reduced motion.
const reduceMotion = matchMedia("(prefers-reduced-motion: reduce)");
function niceMax(v) {
  if (!(v > 0)) return 1;
  const p = Math.pow(10, Math.floor(Math.log10(v)));
  for (const m of [1, 1.2, 1.5, 2, 2.5, 3, 4, 5, 6, 8, 10]) if (m * p >= v) return m * p;
  return 10 * p;
}
// series: [{ label, color: "--token", get: (sample) => number }]
// straight: counts per interval, drawn as straight segments rather than a smoothed curve.
function Chart({ samples, series, windowS = 120, fmt, height = 240, label = "Live chart", step = 1000, straight = false }) {
  const ref = useRef(null);
  const st = useRef({});
  const [tip, setTip] = useState(null);
  st.current.samples = samples;
  st.current.series = series;
  st.current.fmt = fmt;
  st.current.straight = straight;
  useEffect(() => {
    const canvas = ref.current;
    const ctx = canvas.getContext("2d");
    let raf = 0, hoverX = null, colors = {}, lastTip = null;
    const readColors = () => { colors = { line: css("--line"), ink3: css("--ink-3"), panel: css("--panel"), sans: css("--sans") }; };
    readColors();
    const draw = () => {
      const { samples, series, fmt } = st.current;
      const dpr = devicePixelRatio || 1;
      const w = canvas.clientWidth, hh = canvas.clientHeight;
      if (!w) return;
      if (canvas.width !== Math.round(w * dpr) || canvas.height !== Math.round(hh * dpr)) { canvas.width = Math.round(w * dpr); canvas.height = Math.round(hh * dpr); }
      ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
      ctx.clearRect(0, 0, w, hh);
      const right = 48, top = 10, bottom = 22, plotW = Math.max(10, w - right), base = hh - bottom, plotH = base - top;
      const lastT = samples.length ? samples[samples.length - 1].t : Date.now();
      // Scroll: the newest point reaches the right edge as its successor is due.
      const now = still() ? lastT : Math.min(Date.now() - step, lastT);
      const x = (t) => plotW - ((now - t) / 1000 / windowS) * plotW;
      const vis = samples.filter((s) => s.t >= now - (windowS + 3) * 1000);
      let max = 0;
      for (const s of vis) for (const se of series) max = Math.max(max, se.get(s) || 0);
      // The scale glides to a new top (about 250 ms) rather than snapping when a peak arrives or leaves.
      const target = niceMax(max * 1.12), t = performance.now();
      const k = st.current.max && !still() ? Math.min(1, (t - (st.current.at || t)) / 60) : 1;
      max = st.current.max = (st.current.max || target) + (target - (st.current.max || target)) * k;
      st.current.at = t;
      const y = (v) => base - (Math.min(v || 0, max) / max) * plotH;
      // grid
      ctx.lineWidth = 1;
      ctx.font = `11px ${colors.sans}`;
      ctx.textBaseline = "middle";
      ctx.fillStyle = colors.ink3;
      for (const l of [0, 0.25, 0.5, 0.75, 1]) {
        const yy = Math.round(base - l * plotH) + 0.5;
        ctx.strokeStyle = colors.line;
        ctx.setLineDash(l === 0 ? [] : [2, 4]);
        ctx.beginPath(); ctx.moveTo(0, yy); ctx.lineTo(plotW, yy); ctx.stroke();
        if (l > 0 && l !== 0.25 && l !== 0.75) ctx.fillText(fmt(l * max), plotW + 10, yy);
      }
      ctx.setLineDash([]);
      ctx.textBaseline = "alphabetic";
      ctx.textAlign = "center";
      const tick = windowS > 120 ? 60 : 30;
      for (let s = tick; s < windowS; s += tick) {
        const xx = plotW - (s / windowS) * plotW;
        ctx.fillText(s % 60 === 0 ? `${s / 60} min ago` : `${s} s ago`, xx, hh - 5);
      }
      ctx.textAlign = "start";
      if (vis.length >= 2) {
        ctx.save();
        ctx.beginPath(); ctx.rect(0, 0, plotW, hh); ctx.clip();
        // Smooth path through midpoints (no overshoot below zero).
        const path = (get) => {
          const pts = vis.map((s) => [x(s.t), y(get(s))]);
          ctx.moveTo(pts[0][0], pts[0][1]);
          for (let i = 1; i < pts.length - 1; i++) {
            if (st.current.straight) { ctx.lineTo(pts[i][0], pts[i][1]); continue; }
            const mx = (pts[i][0] + pts[i + 1][0]) / 2, my = (pts[i][1] + pts[i + 1][1]) / 2;
            ctx.quadraticCurveTo(pts[i][0], pts[i][1], mx, my);
          }
          const l = pts[pts.length - 1];
          ctx.lineTo(l[0], l[1]);
          return pts;
        };
        for (const se of series) {
          const c = css(se.color);
          ctx.beginPath();
          const pts = path(se.get);
          // Wash from the series' own peak down to the axis, so low lines still read as filled.
          const peak = Math.min(...pts.map((p) => p[1]));
          const g = ctx.createLinearGradient(0, Math.min(peak, base - 40), 0, base);
          g.addColorStop(0, alpha(c, se.wash ?? 0.3));
          g.addColorStop(1, alpha(c, 0.02));
          ctx.lineTo(pts[pts.length - 1][0], base); ctx.lineTo(pts[0][0], base); ctx.closePath();
          ctx.fillStyle = g; ctx.fill();
        }
        for (const se of series) {
          const c = css(se.color);
          ctx.beginPath();
          const pts = path(se.get);
          ctx.lineWidth = 2; ctx.strokeStyle = c; ctx.lineJoin = "round"; ctx.lineCap = "round"; ctx.stroke();
          // Leading edge: the "now" point.
          const l = pts[pts.length - 1];
          ctx.beginPath(); ctx.arc(l[0], l[1], 6, 0, 7); ctx.fillStyle = alpha(c, 0.18); ctx.fill();
          ctx.beginPath(); ctx.arc(l[0], l[1], 3, 0, 7); ctx.fillStyle = c; ctx.fill();
        }
        ctx.restore();
      }
      // hover crosshair
      let tipNow = null;
      if (hoverX != null && vis.length) {
        const t = now - ((plotW - hoverX) / plotW) * windowS * 1000;
        let best = vis[0];
        for (const s of vis) if (Math.abs(s.t - t) < Math.abs(best.t - t)) best = s;
        const xx = Math.round(x(best.t)) + 0.5;
        if (xx >= 0 && xx <= plotW) {
          ctx.strokeStyle = colors.ink3;
          ctx.beginPath(); ctx.moveTo(xx, top); ctx.lineTo(xx, base); ctx.stroke();
          for (const se of series) {
            const c = css(se.color);
            ctx.beginPath(); ctx.arc(xx, y(se.get(best)), 4, 0, 7); ctx.fillStyle = colors.panel; ctx.fill();
            ctx.lineWidth = 2; ctx.strokeStyle = c; ctx.stroke(); ctx.lineWidth = 1;
          }
          tipNow = { x: xx, w, s: best };
        }
      }
      if ((tipNow && tipNow.s) !== (lastTip && lastTip.s) || (tipNow && lastTip && tipNow.x !== lastTip.x)) { lastTip = tipNow; setTip(tipNow); }
    };
    let last = 0;
    // The plot scrolls ~1 px per 100 ms, so 10 redraws a second look as smooth as 60; hover redraws at once.
    const loop = (t) => { if (!t || t - last >= CHART_MS) { last = t || 0; draw(); } raf = still() ? 0 : requestAnimationFrame(loop); };
    st.current.redraw = () => { if (!raf) draw(); };
    loop();
    const move = (e) => { const r = canvas.getBoundingClientRect(); hoverX = e.clientX - r.left; if (hoverX > r.width - 48) hoverX = null; st.current.redraw(); };
    const leave = () => { hoverX = null; st.current.redraw(); };
    canvas.addEventListener("pointermove", move);
    canvas.addEventListener("pointerdown", move);
    canvas.addEventListener("pointerleave", leave);
    const theme = () => { readColors(); st.current.redraw(); };
    addEventListener("themechange", theme);
    const mq = matchMedia("(prefers-color-scheme: dark)");
    mq.addEventListener("change", theme);
    const motion = () => { cancelAnimationFrame(raf); raf = 0; loop(); };
    reduceMotion.addEventListener("change", motion);
    addEventListener("prefs", motion);
    const ro = new ResizeObserver(() => st.current.redraw());
    ro.observe(canvas);
    return () => {
      cancelAnimationFrame(raf); ro.disconnect();
      removeEventListener("themechange", theme); mq.removeEventListener("change", theme); reduceMotion.removeEventListener("change", motion); removeEventListener("prefs", motion);
      canvas.removeEventListener("pointermove", move); canvas.removeEventListener("pointerdown", move); canvas.removeEventListener("pointerleave", leave);
    };
  }, [windowS]);
  useEffect(() => { st.current.redraw && st.current.redraw(); });
  const flip = tip && tip.x > tip.w - 230;
  return html`<div class="chart" style=${`height:${height}px`}>
    <canvas ref=${ref} role="img" aria-label=${label}></canvas>
    ${tip && html`<div class=${`tip${flip ? " flip" : ""}`} style=${`left:${tip.x}px`} aria-hidden="true">
      <div class="tip-t">${clock(tip.s.t)}</div>
      ${series.map((se) => html`<div class="tip-row"><i style=${`background:var(${se.color})`}></i><span>${se.label}</span><b>${(se.tipFmt || fmt)(se.get(tip.s))}</b></div>`)}
    </div>`}
  </div>`;
}

// ---- motion ---------------------------------------------------------------------
// Still: the viewer prefers reduced motion, or turned live animation off (Settings → Display).
const still = () => reduceMotion.matches || prefs.motion === "off";

// ---- plain-language glossary ("?" next to a term) ---------------------------------
const GLOSS = {
  p99: ["p99 latency", "99% of writes were saved and acknowledged faster than this. It shows the slow tail, not the average (p50 is the typical write)."],
  lag: ["Lag", "Messages a consumer group still has to read: the newest offset minus the offset the group has committed. 0 means caught up."],
  fsync: ["Durability (fsync)", "VayuMQ forces each write onto the disk before it tells the producer \"saved\", so a crash or power cut can't lose an acknowledged message."],
  offset: ["Offset", "A message's position number inside its partition, counting from 0. Consumers remember the offset they have read up to."],
  segment: ["Segment", "Each partition is stored as a series of files called segments. Old data is removed a whole segment at a time."],
  compaction: ["Compaction", "Keeps only the newest message for each key and cleans out older ones, so the topic works like a table of latest values."],
  isr: ["Replication", "Each partition is copied to several brokers. In sync means a copy is up to date; under-replicated means a copy fell behind or its broker is down."],
};
let glossN = 0;
// Opens on hover, keyboard focus or tap; Esc closes. The text sits in the top layer (popover)
// so panels with overflow: hidden never clip it.
function Info({ k }) {
  const [open, setOpen] = useState(false);
  const id = useMemo(() => `gl${++glossN}`, []);
  const btn = useRef(null), tip = useRef(null);
  useLayoutEffect(() => {
    if (!open) return;
    const t = tip.current;
    try { t.showPopover(); } catch {}
    const place = () => {
      const b = btn.current.getBoundingClientRect(), w = t.offsetWidth, hh = t.offsetHeight;
      const left = Math.max(8, Math.min(innerWidth - w - 8, b.left + b.width / 2 - w / 2));
      const up = b.top - hh - 10 > 8;
      t.style.left = `${left}px`;
      t.style.top = `${up ? b.top - hh - 8 : b.bottom + 8}px`;
      t.style.transformOrigin = `${b.left + b.width / 2 - left}px ${up ? "100%" : "0"}`;
    };
    place();
    const esc = (e) => e.key === "Escape" && setOpen(false);
    addEventListener("keydown", esc); addEventListener("scroll", place, true);
    return () => { removeEventListener("keydown", esc); removeEventListener("scroll", place, true); try { t.hidePopover(); } catch {} };
  }, [open]);
  const g = GLOSS[k];
  if (!g) return null;
  const on = () => setOpen(true), off = () => setOpen(false);
  return html`<span class="gl-w"><button type="button" class="gl" ref=${btn} aria-label=${`What is ${g[0].toLowerCase()}?`} aria-describedby=${id}
      onPointerEnter=${(e) => e.pointerType === "mouse" && on()} onPointerLeave=${(e) => e.pointerType === "mouse" && off()} onFocus=${on} onBlur=${off}
      onClick=${(e) => { e.stopPropagation(); e.preventDefault(); on(); }}>?</button>
    <span class=${`gl-tip${open ? " on" : ""}`} role="tooltip" id=${id} ref=${tip} popover="manual"><b>${g[0]}</b>${g[1]}</span></span>`;
}

// ---- line-art illustration for the first run only (cloud and breeze, like the logo) ----
const art = (d) => html`<svg class="art" viewBox="0 0 132 80" aria-hidden="true">${d}<path class="b" d="M10 70 H112 a8 8 0 1 0 -8 -8" /></svg>`;
const CLOUD = art(html`<path d="M38 52 H92 A11 11 0 0 0 91 30 A19 19 0 0 0 55 23 A13 13 0 0 0 34 33 A10 10 0 0 0 38 52 Z" />`);

// ---- consumer group trends --------------------------------------------------------
// Lag and committed totals per group, sampled whenever any screen polls the groups. Rates over
// the last 30 s say whether a group is catching up, and how long until it has.
const track = new Map();
function trackGroup(id, lag, committed) {
  const now = Date.now(), a = track.get(id) || [];
  if (!a.length || now - a[a.length - 1].t > 900) a.push({ t: now, lag, c: committed });
  while (a.length > 2 && now - a[0].t > 60000) a.shift();
  track.set(id, a);
}
function trend(id) {
  const a = track.get(id);
  if (!a || a.length < 2) return null;
  const n = a[a.length - 1], o = a.find((x) => n.t - x.t <= 30000) || a[0];
  const dt = (n.t - o.t) / 1000;
  if (dt < 3) return null;
  return { lagRate: (n.lag - o.lag) / dt, rate: n.c != null && o.c != null ? Math.max(0, (n.c - o.c) / dt) : null };
}
// tone: ok (green) / warn (amber) / bad (red) / idle (no verdict yet)
function health(g) {
  const t = trend(g.group);
  if (!g.lag) return { tone: "ok", word: "Caught up" };
  // Commits land in batches, so a small lag (under 1,000 messages or 5 s of reading) is normal.
  if (g.lag < 1000 || (t && t.rate && g.lag < t.rate * 5)) return { tone: "ok", word: "Keeping up", dir: 0, rate: t && t.rate };
  if (!t) return { tone: "idle", word: "Measuring speed" };
  if (t.lagRate > 0.5) return { tone: "bad", word: "Falling behind", rate: t.lagRate, dir: 1 };
  if (t.lagRate < -0.5) { const eta = g.lag / -t.lagRate; return { tone: eta < 120 ? "ok" : "warn", word: "Catching up", eta, dir: -1, rate: t.rate }; }
  const small = g.lag < 1000 ? "ok" : "warn";
  if (g.members === 0) return { tone: small, word: "No consumers running", dir: 0 };
  if (t.rate === 0) return { tone: small, word: "Not reading", dir: 0 };
  return { tone: small, word: "Reading as fast as writes", dir: 0, rate: t.rate };
}
const ARROW = {
  1: svg(html`<path d="M7 17L17 7M9 7h8v8" />`),
  "-1": svg(html`<path d="M7 7l10 10M17 9v8H9" />`),
  0: svg(html`<path d="M5 12h14" />`),
};
function Trend({ h }) {
  return html`<span class=${`trend ${h.tone}`}>${h.word === "Caught up" ? I.check : h.dir != null ? ARROW[h.dir] : null}<span>${h.word}${h.eta ? `, ~${dur(h.eta)}` : ""}</span></span>`;
}

// ---- overview: status sentence ---------------------------------------------------
function Status({ connected, groups, info, userTopics, inRate }) {
  const internals = (info ? info.internals : builtinNow());
  let tone = "ok", text;
  if (!connected) { tone = "bad"; text = `Lost the live connection to the ${builtinNow() ? "broker" : "console"}. Reconnecting…`; }
  else if (!groups || !info) text = builtinNow() ? "Checking the broker…" : "Checking the cluster…";
  else {
    const hs = groups.groups.map((g) => ({ g, h: health(g) }));
    const by = (t) => hs.filter((x) => x.h.tone === t).sort((a, b) => b.g.lag - a.g.lag);
    const bad = by("bad"), warn = by("warn"), top = bad[0] || warn[0];
    if (top) {
      const { g, h } = top, more = bad.length + warn.length - 1;
      tone = bad.length ? "bad" : "warn";
      text = `${g.group} is ${compact(g.lag)} messages behind`;
      if (h.word === "Falling behind") text += ` and falling further behind by ${compact(h.rate)} msg/s`;
      else if (h.eta) text += `, about ${dur(h.eta)} to catch up at current speed`;
      else if (h.word === "No consumers running") text += `, with no consumer running`;
      else if (h.word === "Not reading") text += ` and isn't reading right now`;
      else text += `, reading only as fast as messages arrive, so it isn't catching up`;
      text += more ? `. ${more} more ${more === 1 ? "group needs" : "groups need"} attention.` : ".";
    } else if (hs.some((x) => x.h.tone === "idle")) text = "Measuring how fast each consumer group reads; a verdict follows in a few seconds.";
    else if (!userTopics) text = internals ? "Ready. There are no topics yet, so nothing is flowing: the three steps below get your first message through." : "Connected. This cluster has no topics yet, so nothing is flowing.";
    else {
      const n = groups.groups.length;
      text = `All good — ${n ? `${plural(n, "consumer group")} keeping up` : "nothing behind"}${internals ? ", every write saved to disk before it's acknowledged." : info.under_replicated ? `, but ${plural(info.under_replicated, "partition")} ${info.under_replicated === 1 ? "is" : "are"} missing replicas.` : `, every partition fully replicated on ${plural(info.brokers, "broker")}.`}`;
      if (!internals && info.under_replicated) tone = "warn";
      if (inRate > 0) text += ` ${compact(inRate)} msg/s coming in now.`;
    }
  }
  return html`<section class=${`status ${tone}`} aria-label="Broker status">
    <span class="status-ic" aria-hidden="true">${tone === "ok" ? I.check : I.alert}</span>
    <p>${text}</p>
  </section>`;
}

// ---- overview: live data-flow diagram ----------------------------------------------
// Producers -> VayuMQ -> topics -> consumer groups. Dots run along each link at a rate that
// follows the real msgs/s (log scale, labels carry the numbers): saffron for writes, blue for reads.
// Reduced motion: no dots; line weight and the labels show the rates.
const pps = (r) => (r > 0 ? Math.min(14, 1 + 2.2 * Math.log10(1 + r)) : 0);
const weight = (r) => (r > 0 ? 1.5 + Math.min(3, Math.log10(1 + r) * 0.6) : 1.25);
const cut = (s, n) => (s.length > n ? s.slice(0, Math.max(1, n - 1)) + "…" : s);
function Flow({ groups, topics, info }) {
  const box = useRef(null), cv = useRef(null), st = useRef({ edges: [] });
  const [w, setW] = useState(0);
  useLive();
  useEffect(() => {
    const ro = new ResizeObserver(([e]) => setW(Math.round(e.contentRect.width)));
    ro.observe(box.current);
    return () => ro.disconnect();
  }, []);
  const s = last() || { in: [0, 0], out: [0, 0] };
  const rates = s.topics || {};
  const rate = (n, i) => (rates[n] || [0, 0, 0, 0])[i];
  const narrow = w < 640, K = narrow ? 3 : 5;
  const gl = groups || [];
  const user = (topics || []).filter((t) => !t.internal);
  // Stable picks: active first, then read by a group, then biggest; shown in name order.
  const tScore = (t) => (rate(t.name, 0) + rate(t.name, 2) > 0 ? 2e15 : 0) + (gl.some((g) => g.topics.includes(t.name)) ? 1e15 : 0) + t.messages;
  const ts = user.slice().sort((a, b) => tScore(b) - tScore(a)).slice(0, K).sort((a, b) => a.name.localeCompare(b.name));
  const shown = new Set(ts.map((t) => t.name));
  const gs = gl.filter((g) => g.topics.some((t) => shown.has(t))).sort((a, b) => b.lag - a.lag).slice(0, K).sort((a, b) => a.group.localeCompare(b.group));
  const rowH = narrow ? 50 : 56;
  const H = Math.max(200, Math.max(ts.length, gs.length, 1) * rowH + 56);
  // Narrow: the producers box sits above the broker in one column, which leaves topic and
  // group names room to show whole; past three rows a "+N more" line takes over.
  const R = narrow ? 24 : 32, nh = narrow ? 36 : 40;
  const pw = narrow ? 76 : Math.min(176, w * 0.17), nw = narrow ? (w - pw - 40) / 2 : pw;
  const pr = pw + 2, gx = w - nw - 2, span = gx - pr;
  const X = narrow ? { p: pw / 2 + 1, b: pw / 2 + 1, t: pw + 20 + nw / 2, g: gx + nw / 2 }
    : { p: pw / 2 + 1, b: pr + span * 0.3, t: pr + span * 0.68, g: gx + nw / 2 };
  const mid = (H + 22) / 2, py = narrow ? mid - R - 16 - nh / 2 : mid;
  const ys = (n) => (i) => mid + (i - (n - 1) / 2) * rowH;
  const ty = ys(Math.max(ts.length, 1)), gy = ys(Math.max(gs.length, 1));
  const chars = Math.floor((nw - 18) / 6.4);
  const edges = [];
  const link = (k, x1, y1, x2, y2, r, color) => edges.push({ k, x1, y1, x2, y2, r, color });
  const inAll = s.in[0], outAll = s.out[0];
  if (narrow) link("p", X.p, py + nh / 2, X.b, mid - R, inAll, "sun");
  else link("p", X.p + pw / 2, mid, X.b - R, mid, inAll, "sun");
  ts.forEach((t, i) => link(`t:${t.name}`, X.b + R, mid, X.t - nw / 2, ty(i), rate(t.name, 0), "sun"));
  gs.forEach((g, j) => ts.forEach((t, i) => {
    if (!g.topics.includes(t.name)) return;
    const readers = gs.filter((x) => x.topics.includes(t.name)).length;
    link(`g:${t.name}>${g.group}`, X.t + nw / 2, ty(i), X.g - nw / 2, gy(j), rate(t.name, 2) / readers, "sky");
  }));
  const d = (e) => { const c = (e.x2 - e.x1) * 0.5; return `M${e.x1} ${e.y1}C${e.x1 + c} ${e.y1} ${e.x2 - c} ${e.y2} ${e.x2} ${e.y2}`; };
  // Keep edge objects across renders so dots in flight survive the 1 s data refresh.
  const map = new Map();
  for (const e of edges) map.set(e.k, Object.assign((st.current.map && st.current.map.get(e.k)) || {}, e));
  st.current.map = map;
  const idle = !(inAll > 0 || outAll > 0);

  // Particles on a canvas over the SVG (same pixel grid); paused off screen and under reduced motion.
  useEffect(() => {
    const c = cv.current, ctx = c.getContext("2d");
    let raf = 0, prev = 0, visible = true, col = {};
    const parts = [];
    const colors = () => { col = { sun: css("--sun"), sky: css("--sky") }; };
    colors();
    const frame = (now) => {
      raf = 0;
      if (prev && now - prev < FRAME_MS) { if (visible && !still()) raf = requestAnimationFrame(frame); return; }
      const dt = Math.min(0.1, prev ? (now - prev) / 1000 : 0);
      prev = now;
      const dpr = devicePixelRatio || 1, cw = c.clientWidth, ch = c.clientHeight;
      if (c.width !== Math.round(cw * dpr) || c.height !== Math.round(ch * dpr)) { c.width = Math.round(cw * dpr); c.height = Math.round(ch * dpr); }
      ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
      ctx.clearRect(0, 0, cw, ch);
      for (const e of st.current.map.values()) {
        e.acc = (e.acc || 0) + pps(e.r) * dt;
        while (e.acc >= 1) { e.acc -= 1; parts.push({ e, t: -Math.random() * 0.05, j: (Math.random() - 0.5) * 2.4 }); }
      }
      for (let i = parts.length - 1; i >= 0; i--) {
        const p = parts[i], e = p.e;
        p.t += dt / 1.35;
        if (p.t >= 1 || st.current.map.get(e.k) !== e) { parts.splice(i, 1); continue; }
        if (p.t < 0) continue;
        const t = p.t, u = 1 - t, cx = (e.x2 - e.x1) * 0.5;
        const x = u * u * u * e.x1 + 3 * u * u * t * (e.x1 + cx) + 3 * u * t * t * (e.x2 - cx) + t * t * t * e.x2;
        const y = u * u * u * e.y1 + 3 * u * u * t * e.y1 + 3 * u * t * t * e.y2 + t * t * t * e.y2 + p.j * Math.sin(Math.PI * t);
        const a = Math.min(1, t * 8, u * 8);
        ctx.globalAlpha = a * 0.22; ctx.fillStyle = col[e.color];
        ctx.beginPath(); ctx.arc(x, y, 5, 0, 7); ctx.fill();
        ctx.globalAlpha = a;
        ctx.beginPath(); ctx.arc(x, y, 2.2, 0, 7); ctx.fill();
      }
      ctx.globalAlpha = 1;
      if (visible && !still()) raf = requestAnimationFrame(frame);
    };
    const start = () => { if (!raf && visible && !still()) { prev = 0; raf = requestAnimationFrame(frame); } };
    const stop = () => { cancelAnimationFrame(raf); raf = 0; parts.length = 0; ctx.clearRect(0, 0, c.width, c.height); };
    const io = new IntersectionObserver(([en]) => { visible = en.isIntersecting; visible ? start() : stop(); });
    io.observe(c);
    const motion = () => (still() ? stop() : start());
    reduceMotion.addEventListener("change", motion);
    addEventListener("prefs", motion);
    const theme = () => colors();
    addEventListener("themechange", theme);
    const mq = matchMedia("(prefers-color-scheme: dark)");
    mq.addEventListener("change", theme);
    start();
    return () => { stop(); io.disconnect(); reduceMotion.removeEventListener("change", motion); removeEventListener("prefs", motion); removeEventListener("themechange", theme); mq.removeEventListener("change", theme); };
  }, []);

  const node = (x, y, label, sub, href, cls = "", bw = nw) => {
    const body = html`<rect x=${x - bw / 2} y=${y - nh / 2} width=${bw} height=${nh} rx="9" /><text x=${x - bw / 2 + 10} y=${sub ? y - 3 : y + 4}>${cut(label, chars)}</text>${sub && html`<text class="sub" x=${x - bw / 2 + 10} y=${y + 12}>${sub}</text>`}<title>${label}</title>`;
    return href ? html`<a class=${`fn ${cls}`} href=${href}>${body}</a>` : html`<g class=${`fn ${cls}`}>${body}</g>`;
  };
  const cc = clusters.find((c) => c.id === currentCluster());
  if (!info && cc && cc.kind) info = { kind: cc.kind, kind_label: cc.kind_label, internals: builtinNow(), brokers: null };
  const kind = info ? info.kind_label : "VayuMQ", internals = (info ? info.internals : builtinNow());
  const summary = `Producers write ${compact(inAll)} messages per second into ${kind}, which stores them in ${plural(user.length, "topic")}; ${plural(gl.length, "consumer group")} read ${compact(outAll)} messages per second.`;
  return html`<section class="panel flow" aria-label="How data flows through the broker">
    <header class="panel-head"><h2>Data flow</h2><span class=${`live-dot${idle ? " off" : ""}`} aria-hidden="true"></span>
      <span class="muted small">${idle ? "Idle: waiting for traffic" : "Live"}</span>
      <div class="panel-actions legend"><span><i class="sw sun"></i>Writes</span><span><i class="sw sky"></i>Reads</span><span class="hide-sm">Thicker line = more messages</span></div></header>
    <div class="flow-pad"><div class="flow-box" ref=${box}>
      <p class="sr">${summary}</p>
      ${w > 0 && html`<svg width=${w} height=${H} viewBox=${`0 0 ${w} ${H}`} class=${`${idle ? "idle" : ""}${narrow ? " narrow" : ""}`} aria-hidden="true">
        <g class="cols">${!narrow && html`<text x=${X.b} y="12">Broker</text>`}<text x=${X.t} y="12">Topics</text><text x=${X.g} y="12">Consumer groups</text></g>
        ${edges.map((e) => html`<path class=${`edge ${e.r > 0 ? e.color : ""}`} d=${d(e)} stroke-width=${weight(e.r)} />`)}
        ${node(X.p, py, "Producers", inAll > 0 ? `${compact(inAll)} msg/s` : "idle", null, "prod", pw)}
        <g class="broker">
          <circle class="core" cx=${X.b} cy=${mid} r=${R} />
          ${info && info.kind !== "vayumq" ? html`<text class="kind-mark" x=${X.b} y=${mid + 5}>${info.kind === "redpanda" ? "RP" : "K"}</text>` : html`<image href="/logo.svg" x=${X.b - R * 0.65} y=${mid - R * 0.6} width=${R * 1.3} height=${R * 1.2} />`}
          <text x=${X.b} y=${mid + R + 18}>${narrow && kind.length > 8 ? kind.split(" ").pop() : kind}</text>
          ${internals ? (narrow ? html`<text class="sub" x=${X.b} y=${mid + R + 32}>saved to disk</text><text class="sub" x=${X.b} y=${mid + R + 45}>before ack</text>`
            : html`<text class="sub" x=${X.b} y=${mid + R + 32}>saved to disk before ack</text>`) : info.brokers != null && html`<text class="sub" x=${X.b} y=${mid + R + 32}>${plural(info.brokers, "broker")}</text>`}
        </g>
        ${ts.length ? ts.map((t, i) => node(X.t, ty(i), t.name, narrow ? null : rate(t.name, 0) > 0 ? `${compact(rate(t.name, 0))}/s in` : `${compact(t.messages)} ${t.messages === 1 ? "msg" : "msgs"}`, `#/topics/${enc(t.name)}`))
          : html`<g class="fn ghost"><rect x=${X.t - nw / 2} y=${mid - nh / 2} width=${nw} height=${nh} rx="9" /><text x=${X.t - nw / 2 + 10} y=${mid + 4}>No topics yet</text></g>`}
        ${gs.length ? gs.map((g, j) => { const h = health(g); return node(X.g, gy(j), g.group, g.lag ? `${compact(g.lag)} behind` : "caught up", `#/groups/${enc(g.group)}`, `grp ${h.tone}`); })
          : html`<g class="fn ghost"><rect x=${X.g - nw / 2} y=${mid - nh / 2} width=${nw} height=${nh} rx="9" /><text x=${X.g - nw / 2 + 10} y=${mid + 4}>No groups yet</text></g>`}
        ${user.length > ts.length && html`<text class="more-n" x=${X.t} y=${H - 4}>+${user.length - ts.length} more</text>`}
        ${gl.length > gs.length && html`<text class="more-n" x=${X.g} y=${H - 4}>+${gl.length - gs.length} more</text>`}
      </svg>`}
      <canvas ref=${cv} aria-hidden="true"></canvas>
    </div></div>
  </section>`;
}

// ---- overview: first run ------------------------------------------------------------
// Shown when the broker has no topics of its own yet; each step ticks off as it happens
// (topics from /api/topics, messages from their counts, reading from groups or live out-rates).
let seenRead = false;
function GetStarted({ info, topics, groups, rates, reload }) {
  const [mode, setMode] = useState(store.get("snip") || "vayu");
  const [creating, setCreating] = useState(false);
  const [producing, setProducing] = useState(null);
  const user = topics.filter((t) => !t.internal);
  const isUser = (n) => user.some((t) => t.name === n);
  if (user.some((t) => (rates[t.name] || [0, 0, 0])[2] > 0) || groups.some((g) => g.topics.some(isUser))) seenRead = true;
  const done = [user.length > 0, user.some((t) => t.messages > 0), seenRead];
  const n = done.filter(Boolean).length, cur = done.indexOf(false);
  const name = (user.find((t) => t.messages > 0) || user[0] || { name: "orders" }).name;
  const b = info.bootstrap;
  const S = {
    vayu: [`vayu topic create ${name} -p 3 -b ${b}`, `echo '{"id": 1, "total": 499}' | vayu produce ${name} -b ${b}`, `vayu consume ${name} -b ${b} --from-beginning`],
    kafka: [`kafka-topics.sh --bootstrap-server ${b} --create --topic ${name} --partitions 3`, `kafka-console-producer.sh --bootstrap-server ${b} --topic ${name}`, `kafka-console-consumer.sh --bootstrap-server ${b} --topic ${name} --group demo --from-beginning`],
    python: [
      `from confluent_kafka.admin import AdminClient, NewTopic\nAdminClient({"bootstrap.servers": "${b}"}).create_topics([NewTopic("${name}", 3)])`,
      `from confluent_kafka import Producer\np = Producer({"bootstrap.servers": "${b}"})\np.produce("${name}", key="1", value='{"total": 499}')\np.flush()`,
      `from confluent_kafka import Consumer\nc = Consumer({"bootstrap.servers": "${b}", "group.id": "demo", "auto.offset.reset": "earliest"})\nc.subscribe(["${name}"])\nprint(c.poll(10).value())`,
    ],
  };
  const steps = [
    ["Create a topic", "A topic is a named stream of messages, like a table for events.", info.writes && html`<button class="btn sm" onClick=${() => setCreating(true)}>${I.plus}Create here</button>`],
    ["Send a message", `Write anything to ${name}. It is saved to disk before the producer hears back.`, info.writes && user.length > 0 && html`<button class="btn sm" onClick=${() => setProducing(name)}>${I.plus}Produce here</button>`],
    ["Read it back", "Consume from the beginning. Using a group.id also shows up under Consumer groups.", null],
  ];
  const finish = () => { store.set("onboard", "done"); dispatchEvent(new Event("onboard")); };
  return html`<section class=${`panel start${n === 3 ? " all" : ""}`} aria-labelledby="start-h">
    <header class="panel-head">
      <h2 id="start-h">${n === 3 ? "Your first messages are flowing" : "Get started in three steps"}</h2>
      <span class="muted small" aria-live="polite">${n} of 3 done</span>
      <div class="panel-actions"><${Seg} label="Snippet language" value=${mode} set=${(m) => { setMode(m); store.set("snip", m); }} options=${[["vayu", "vayu CLI"], ["kafka", "Kafka tools"], ["python", "Python"]]} />
        <button class="btn sm" onClick=${finish}>${n === 3 ? "Done" : "Skip"}</button></div>
    </header>
    <div class="start-bar" aria-hidden="true"><i style=${`transform:scaleX(${n / 3})`}></i></div>
    <ol class="steps">${steps.map(([title, p, action], i) => html`<li class=${done[i] ? "done" : i === cur ? "cur" : ""}>
      <span class="step-n" aria-hidden="true">${done[i] ? I.check : i + 1}</span>
      <div class="step-b"><h3>${title}${done[i] && html`<span class="sr"> (done)</span>`}</h3>
        ${!done[i] && html`<p class="muted">${p}</p><${Snip} text=${S[mode][i]} />${action && html`<div class="actions">${action}</div>`}`}</div></li>`)}</ol>
    ${n === 3 && html`<p class="start-done">Open <a href=${`#/topics/${enc(name)}`}>${name}</a> to see its partitions, or <a href="#/messages">browse the messages</a> you sent.</p>`}
    ${creating && html`<${CreateTopic} onClose=${(ok) => { setCreating(false); ok && reload(); }} />`}
    ${producing && html`<${Produce} topic=${producing} partitions=${(user.find((t) => t.name === producing) || { partitions: 1 }).partitions} onClose=${(ok) => { setProducing(null); ok && reload(); }} />`}
  </section>`;
}

// Details (committed offsets per partition) of a few groups, polled together.
function useGroupDetails(ids, every = 3000) {
  const [detail, setDetail] = useState({});
  const key = ids.join("\n");
  useEffect(() => {
    if (!key) return;
    let live = true;
    const load = () => Promise.all(key.split("\n").map((g) => api(`/api/groups/${enc(g)}`).catch(() => null)))
      .then((all) => live && setDetail(Object.fromEntries(all.filter(Boolean).map((g) => [g.group, g]))));
    load();
    const t = setInterval(load, every);
    return () => { live = false; clearInterval(t); };
  }, [key]);
  return detail;
}

// ---- topic: each partition's log as a tape ------------------------------------------
// Offsets 0..newest across all partitions; segment ticks, retention-deleted head, compacted
// (cleaned) part, and where each group has read to, with its lag after the marker. Positions
// are transforms, so markers glide as consumers move.
function PartitionLogs({ t, readers, internals = true }) {
  const [all, setAll] = useState(false);
  const list = t.partition_list, shown = all ? list : list.slice(0, 12);
  const max = Math.max(1, ...list.map((p) => p.end));
  const pc = (x) => ((Math.max(0, Math.min(max, x)) / max) * 100).toFixed(3);
  const tf = (a, b) => `transform:translateX(${pc(a)}%) scaleX(${(Math.max(0, b - a) / max).toFixed(5)})`;
  const compacted = (t.cleanup_policy || "").includes("compact");
  const gone = list.some((p) => p.start > 0);
  const pos = (r, p) => { const o = r.offsets.find((x) => x.topic === t.name && x.partition === p); return o ? o.committed : null; };
  return html`<${Panel} title=${html`Partition logs`} flush actions=${html`<div class="legend plog-key">
      ${compacted ? html`<span><i class="sw clean"></i>Compacted<${Info} k="compaction" /></span><span><i class="sw dirty"></i>Not yet compacted</span>` : html`<span><i class="sw kept"></i>Stored</span>`}
      ${gone && html`<span><i class="sw gone"></i>Deleted by retention</span>`}
      ${readers.length > 0 && html`<span><i class="sw mk"></i>Group position</span><span><i class="sw lagz"></i>Lag<${Info} k="lag" /></span>`}</div>`}>
    <div class="plogs">
      <p class="plog-cap muted">Oldest offset on the left, newest on the right${internals ? html`. Each tick starts a new segment file<${Info} k="segment" />` : ""}${readers.length ? ". A blue marker is where a group has read up to; the saffron stretch after it is what it still has to read." : "."}</p>
      ${shown.map((p) => {
        const marks = readers.map((r) => [r.group, pos(r, p.partition)]).filter((m) => m[1] != null);
        const low = marks.length ? Math.min(...marks.map((m) => m[1])) : null;
        const ticks = p.segment_bases.length <= 80 ? p.segment_bases.filter((b) => b > p.start) : [];
        const cleaned = compacted ? Math.max(p.start, Math.min(p.end, p.cleaned_to ?? p.start)) : null;
        const label = `Partition ${p.partition}: offsets ${int(p.start)} to ${int(p.end)}${p.segments != null ? `, ${plural(p.segments, "segment")}` : ""}${marks.map(([g, o]) => `; ${g} at ${int(o)}, ${int(p.end - o)} behind`).join("")}`;
        return html`<div class="plog" key=${p.partition}>
          <span class="pnum">${p.partition}</span>
          <div class="tape" role="img" aria-label=${label}>
            ${p.start > 0 && html`<i class="gone" style=${tf(0, p.start)}></i>`}
            ${compacted ? html`<i class="dirty" style=${tf(p.start, p.end)}></i><i class="clean" style=${tf(p.start, cleaned)}></i>` : html`<i class="kept" style=${tf(p.start, p.end)}></i>`}
            ${ticks.map((b) => html`<i class="seg" style=${`transform:translateX(${pc(b)}%)`}></i>`)}
            ${low != null && low < p.end && html`<i class="lagz" style=${tf(low, p.end)}></i>`}
            ${marks.map(([g, o]) => html`<i class="mk" style=${`transform:translateX(${pc(o)}%)`} title=${`${g}: read up to ${int(o)}`}></i>`)}
          </div>
          <span class="plog-n">${int(p.end - p.start)} <span class="muted">msgs</span>${low != null && low < p.end ? html`<b class="lagnum"> · ${compact(p.end - low)} behind</b>` : ""}</span>
        </div>`;
      })}
      ${list.length > 12 && html`<button class="btn sm plog-all" onClick=${() => setAll(!all)}>${all ? "Show fewer" : `Show all ${list.length} partitions`}</button>`}
    </div>
  <//>`;
}

// ---- group: lag per partition with its direction -------------------------------------
function LagBars({ offsets, snaps }) {
  const o = snaps[0], n = snaps[snaps.length - 1], dt = o && n ? (n.t - o.t) / 1000 : 0;
  const rows = offsets.map((x) => {
    const k = `${x.topic}/${x.partition}`;
    const r = dt >= 3 && o.lag[k] != null ? (x.lag - o.lag[k]) / dt : null;
    const h = !x.lag ? { tone: "ok", word: "Caught up" }
      : x.lag < 1000 ? { tone: "ok", word: "Keeping up", dir: 0 }
      : r == null ? { tone: "idle", word: "Measuring" }
      : r > 0.5 ? { tone: "bad", word: "Falling behind", dir: 1 }
      : r < -0.5 ? { tone: x.lag / -r < 120 ? "ok" : "warn", word: "Catching up", dir: -1, eta: x.lag / -r }
      : { tone: "warn", word: "Not shrinking", dir: 0 };
    return { x, h };
  }).sort((a, b) => a.x.topic.localeCompare(b.x.topic) || a.x.partition - b.x.partition);
  const max = Math.max(1, ...rows.map((r) => r.x.lag));
  const many = new Set(offsets.map((x) => x.topic)).size > 1;
  return html`<div class=${`lagbars${many ? "" : " one"}`}>${rows.slice(0, 40).map(({ x, h }) => html`<div class="lb" key=${x.topic + x.partition}>
      <span class="lb-p">${many && html`<span class="trunc muted">${x.topic}</span>`}<span class="pnum">${x.partition}</span></span>
      <span class="lb-track"><i style=${`transform:scaleX(${(x.lag / max).toFixed(4)})`}></i></span>
      <b class=${`lb-n ${x.lag ? "" : "zero"}`}>${int(x.lag)}</b>
      <${Trend} h=${h} />
    </div>`)}
    ${rows.length > 40 && html`<div class="note">${rows.length - 40} more partitions in the table below.</div>`}</div>`;
}

// ---- scheduled: what is due when -----------------------------------------------------
const RANGES = [60e3, 300e3, 900e3, 3600e3, 6 * 3600e3, 86400e3, 7 * 86400e3];
function Timeline({ upcoming, capped }) {
  const ref = useRef(null), st = useRef({});
  const now = Date.now();
  const far = upcoming.length ? upcoming[upcoming.length - 1] - now : 0;
  const range = RANGES.find((r) => r >= far * 1.05) || RANGES[RANGES.length - 1];
  st.current = { up: upcoming, range };
  useEffect(() => {
    const c = ref.current, ctx = c.getContext("2d");
    let timer = 0, raf = 0;
    const draw = () => {
      const { up, range } = st.current, dpr = devicePixelRatio || 1, w = c.clientWidth, hh = c.clientHeight;
      if (!w) return;
      if (c.width !== Math.round(w * dpr) || c.height !== Math.round(hh * dpr)) { c.width = Math.round(w * dpr); c.height = Math.round(hh * dpr); }
      ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
      ctx.clearRect(0, 0, w, hh);
      const l = 6, r = 10, pw = w - l - r, base = hh - 24, t0 = Date.now(), bin = 6, nb = Math.floor(pw / bin);
      const counts = new Array(nb + 1).fill(0);
      for (const d of up) { const f = (d - t0) / range; if (f <= 1) counts[Math.max(0, Math.floor(f * nb))]++; }
      ctx.font = `11px ${css("--sans")}`; ctx.fillStyle = css("--ink-3"); ctx.strokeStyle = css("--line");
      ctx.lineWidth = 1; ctx.textAlign = "center";
      for (const f of [0, 0.25, 0.5, 0.75, 1]) {
        const x = Math.round(l + f * pw) + 0.5;
        ctx.setLineDash(f ? [2, 4] : []);
        ctx.beginPath(); ctx.moveTo(x, 4); ctx.lineTo(x, base); ctx.stroke();
        ctx.textAlign = f === 0 ? "left" : f === 1 ? "right" : "center";
        ctx.fillText(f ? `+${soon(range * f)}` : "now", x, hh - 6);
      }
      ctx.setLineDash([]);
      ctx.beginPath(); ctx.moveTo(l, base + 0.5); ctx.lineTo(l + pw, base + 0.5); ctx.stroke();
      const sun = css("--sun"), now_ = css("--sun-ink");
      counts.forEach((n, i) => {
        if (!n) return;
        const bh = Math.min(base - 8, 8 + Math.log2(n) * 10);
        ctx.fillStyle = i === 0 ? now_ : sun;
        ctx.beginPath(); ctx.roundRect(l + i * bin, base - bh, bin - 2, bh, 2); ctx.fill();
      });
    };
    const loop = () => {
      draw();
      if (still() || st.current.range > 900e3) timer = setTimeout(loop, 1000);
      else raf = requestAnimationFrame(loop);
    };
    loop();
    const ro = new ResizeObserver(draw);
    ro.observe(c);
    addEventListener("themechange", draw);
    return () => { clearTimeout(timer); cancelAnimationFrame(raf); ro.disconnect(); removeEventListener("themechange", draw); };
  }, []);
  const within = (ms) => upcoming.filter((d) => d - now <= ms).length;
  const plus = (n) => (capped && n === upcoming.length ? `${int(n)}+` : int(n));
  const label = `${plus(within(60e3))} deliveries due within a minute, ${plus(within(3600e3))} within an hour.`;
  return html`<div class="tl">
    <div class="tl-sum">
      <span>${upcoming.length && upcoming[0] - now >= 1000 ? html`Next <b>in ${soon(upcoming[0] - now)}</b>` : html`<b>Due now</b>`}</span>
      <span><b>${plus(within(60e3))}</b> in the next minute</span>
      <span><b>${plus(within(3600e3))}</b> in the next hour</span>
      ${capped && html`<span class="muted">Showing the soonest ${int(upcoming.length)}</span>`}
    </div>
    <canvas ref=${ref} role="img" aria-label=${label}></canvas>
  </div>`;
}

// ---- building blocks ------------------------------------------------------------
function Kpis({ items, label }) {
  return html`<dl class="kpis" aria-label=${label}>${items.filter(Boolean).map((k) => html`
    <div class=${`kpi${k.tone ? " " + k.tone : ""}`}>
      <dt>${k.dot && html`<i class=${`dot ${k.dot}`}></i>`}${k.label}${k.info && html`<${Info} k=${k.info} />`}</dt>
      <dd><span class="v">${k.n !== undefined ? (k.fmt || compact)(k.n) : k.value}</span>${k.unit && html`<span class="u">${k.unit}</span>`}</dd>
      ${k.sub != null && html`<dd class="sub">${k.sub}</dd>`}
    </div>`)}</dl>`;
}
const B = (n) => { const [v, u] = bytesParts(n); return { value: v, unit: u }; };
function Meter({ value, max, tone = "sun", label }) {
  const p = max > 0 ? Math.max(0, Math.min(1, value / max)) : 0;
  return html`<span class=${`meter ${tone}`} role=${label ? "img" : undefined} aria-label=${label}><i style=${`transform:scaleX(${p.toFixed(4)})`}></i></span>`;
}
function Panel({ title, actions, children, class: cls = "", flush }) {
  return html`<section class=${`panel ${cls}`}>
    ${title && html`<header class="panel-head"><h2>${title}</h2>${actions && html`<div class="panel-actions">${actions}</div>`}</header>`}
    <div class=${flush ? "" : "panel-body"}>${children}</div>
  </section>`;
}
function Empty({ title, children }) {
  return html`<div class="empty"><strong>${title}</strong><p>${children}</p></div>`;
}
function ErrorNote({ error, retry }) {
  return html`<div class="err" role="alert">${I.alert}<span>${error}</span>${retry && html`<button class="btn sm" onClick=${retry}>Try again</button>`}</div>`;
}
function Skel({ rows = 5, cols = 4 }) {
  return html`<div class="skel" aria-busy="true" aria-label="Loading">${Array.from({ length: rows }, (_, r) => html`
    <div class="skel-row">${Array.from({ length: cols }, (_, c) => html`<i style=${`width:${c === 0 ? 34 : 14 + ((r * 7 + c * 13) % 12)}%`}></i>`)}</div>`)}</div>`;
}
function Seg({ value, set, options, label, cls = "" }) {
  return html`<div class=${`seg ${cls}`} role="group" aria-label=${label}>${options.map(([v, l]) => html`<button type="button" aria-pressed=${value === v} onClick=${() => set(v)}>${l}</button>`)}</div>`;
}
// The active marker of the sidebar and of tabs slides to the chosen item (transform only).
function useSlide(ref, axis) {
  useLayoutEffect(() => {
    const place = () => {
      const box = ref.current, ind = box && box.querySelector(":scope > .ind"), a = box && box.querySelector(':scope > [aria-current="page"]');
      if (!ind) return;
      ind.classList.toggle("off", !a);
      if (!a) return;
      ind.style.transform = axis === "x" ? `translateX(${a.offsetLeft + 8}px) scaleX(${(a.offsetWidth - 16) / 100})` : `translateY(${a.offsetTop}px)`;
      if (axis === "y") ind.style.height = `${a.offsetHeight}px`;
      if (!ind.dataset.ready) requestAnimationFrame(() => { ind.dataset.ready = "1"; });
    };
    place();
    document.fonts && document.fonts.ready.then(place);
  });
}
function Tabs({ tabs, value, base }) {
  const ref = useRef(null);
  useSlide(ref, "x");
  return html`<nav class="tabs" ref=${ref} aria-label="Sections">${tabs.map(([id, label, n]) => html`<a href=${`#${base}${id === tabs[0][0] ? "" : "?tab=" + id}`} aria-current=${value === id ? "page" : undefined}>${label}${n != null && html`<span class="count">${n}</span>`}</a>`)}<i class="ind" aria-hidden="true"></i></nav>`;
}
const STATE_TONE = { PreparingRebalance: "warn", CompletingRebalance: "warn", Empty: "idle", Dead: "idle" };
const STATE_LABEL = { PreparingRebalance: "Rebalancing", CompletingRebalance: "Rebalancing" };
// Stable is the normal case: plain text. Only states that need a look get a pill.
const StatePill = ({ s }) => (s === "Stable" ? html`<span>Stable</span>` : html`<span class=${`pill ${STATE_TONE[s] || "idle"}`}><i></i>${STATE_LABEL[s] || s}</span>`);
function Policy({ p }) {
  if (!p) return null;
  return p.includes("compact") ? html`<span class="badge sun" title=${`cleanup.policy=${p}`}>${p === "compact" ? "Compacted" : "Compact + delete"}</span>` : null;
}
function useSort(initial) {
  const [s, set] = useState(initial);
  const th = (key, label, cls = "") => html`<th class=${cls} aria-sort=${s[0] === key ? (s[1] > 0 ? "ascending" : "descending") : undefined}>
    <button type="button" class="sort" onClick=${() => set([key, s[0] === key ? -s[1] : key === "name" ? 1 : -1])}>${label}<span class="caret" aria-hidden="true">${s[0] === key ? (s[1] > 0 ? "▲" : "▼") : ""}</span></button></th>`;
  const sort = (list, get) => list.slice().sort((a, b) => { const x = get(a, s[0]), y = get(b, s[0]); return (x < y ? -1 : x > y ? 1 : 0) * s[1]; });
  return [th, sort];
}

// ---- overview -------------------------------------------------------------------
function Overview({ info }) {
  const lv = useLive();
  const [unit, setUnitS] = useState(store.get("unit") || "msgs");
  const [win, setWin] = useState(120);
  const [groups] = useApi("/api/groups", 3000);
  const [topicsD, , reloadTopics] = useApi("/api/topics", 4000);
  useEffect(() => { if (groups) for (const g of groups.groups) trackGroup(g.group, g.lag, g.committed); }, [groups]);
  const [ob, setOb] = useState(store.get("onboard"));
  useEffect(() => { const f = () => setOb(store.get("onboard")); addEventListener("onboard", f); return () => removeEventListener("onboard", f); }, []);
  const userN = topicsD ? topicsD.topics.filter((t) => !t.internal).length : null;
  useEffect(() => { if (userN === 0 && !ob) { store.set("onboard", "active"); setOb("active"); } }, [userN]);
  const fresh = topicsD && !topicsD.topics.some((t) => !t.internal && t.messages > 0);
  const showStart = topicsD && groups && info && info.internals && ob !== "done" && (ob === "active" || fresh);
  const idx = unit === "msgs" || (!(info ? info.internals : builtinNow())) ? 0 : 1;
  const fmt = unit === "msgs" ? compact : bytes;
  const setUnit = (u) => { setUnitS(u); store.set("unit", u); };
  const series = useMemo(() => [
    { label: "In", color: "--sun", get: (x) => x.in[idx] },
    { label: "Out", color: "--sky", get: (x) => x.out[idx], wash: 0.16 },
  ], [idx]);
  const latSeries = useMemo(() => [
    { label: "p99", color: "--sun", get: (x) => x.p99, wash: 0.2 },
    { label: "p50", color: "--sky", get: (x) => x.p50, wash: 0.1 },
  ], []);
  const s = last() || { in: [0, 0], out: [0, 0] };
  const busiest = Object.entries(s.topics || {}).slice(0, 7);
  // Bars by bytes on VayuMQ; remote clusters only report message counts.
  const bi = !(info ? info.internals : builtinNow()) ? [0, 2] : [1, 3];
  const maxB = Math.max(1, ...busiest.map(([, r]) => Math.max(r[bi[0]] || 0, r[bi[1]] || 0)));
  const lag = groups ? groups.groups.reduce((a, g) => a + g.lag, 0) : null;
  const lagging = groups ? groups.groups.slice().sort((a, b) => b.lag - a.lag).slice(0, 5) : [];
  const maxLag = Math.max(1, ...lagging.map((g) => g.lag));
  const internals = info ? info.internals : builtinNow();
  const busiestP = html`
      <${Panel} class=${internals ? "span-2" : ""} title="Busiest topics now" actions=${html`<a class="more" href="#/topics">All topics</a>`} flush>
        ${busiest.length ? html`<div class="table-wrap"><table>
          <thead><tr><th>Topic</th><th class="num">In</th><th class="hide-sm bar-col"></th><th class="num">Out</th><th class="hide-sm bar-col"></th></tr></thead>
          <tbody>${busiest.map(([t, r]) => html`
            <tr key=${t} class="link" onClick=${() => go(`/topics/${enc(t)}`)}>
              <td><a class="name" href=${`#/topics/${enc(t)}`}>${t}</a></td>
              <td class=${`num ${r[0] ? "rate-in" : "zero"}`}>${unit === "msgs" ? compact(r[0]) : bytes(r[1]) + "/s"}</td>
              <td class="hide-sm bar-col"><${Meter} value=${r[bi[0]] || 0} max=${maxB} /></td>
              <td class=${`num ${r[2] ? "rate-out" : "zero"}`}>${unit === "msgs" ? compact(r[2]) : bytes(r[3]) + "/s"}</td>
              <td class="hide-sm bar-col"><${Meter} value=${r[bi[1]] || 0} max=${maxB} tone="sky" /></td>
            </tr>`)}</tbody>
        </table></div>` : html`<${Empty} title="Quiet right now">Nothing produced or fetched in the last second. Point a producer at <code>${info ? info.bootstrap : "the broker"}</code> and it shows up here.<//>`}
      <//>`;
  const healthP = html`
      <${Panel} title=${!(info ? info.internals : builtinNow()) ? "Cluster health" : "Broker health"} flush>
        ${!(info ? info.internals : builtinNow()) ? info ? html`<${ClusterHealth} info=${info} connected=${lv.connected} />` : html`<${Skel} rows=${5} cols=${2} />` : info ? html`<ul class="health">
          <li><span class="hi ok">${I.check}</span><span>Durability</span><b>fsync before every ack</b></li>
          <li><span class="hi ok">${I.check}</span><span>Retries</span><b>Stored once, never twice</b></li>
          <li><span class="hi ok">${I.check}</span><span>Partitions online</span><b>${int(info.partitions)} of ${int(info.partitions)}</b></li>
          <li><span class=${`hi ${lv.connected ? "ok" : "bad"}`}>${lv.connected ? I.check : I.alert}</span><span>Live stream</span><b>${lv.connected ? "Connected" : "Reconnecting"}</b></li>
          <li><span class="hi">${I.schedule}</span><span>Uptime</span><b>${dur(info.uptime_s + (Date.now() - info._at) / 1000)}</b></li>
          <li><span class="hi">${I.bolt}</span><span>Scheduled waiting</span><b>${int(s.sched && s.sched.pending)}</b></li>
          <li><span class="hi">${I.disk}</span><span>Data directory</span><b class="mono trunc" title=${info.data_dir}>${info.data_dir}</b></li>
          <li><span class="hi">${I.connect}</span><span>Node</span><b>${info.node_id ?? 0}, v${info.version}</b></li>
        </ul>` : html`<${Skel} rows=${6} cols=${2} />`}
      <//>`;
  const latencyP = internals && html`
      <${Panel} class="span-2" title="Produce latency" actions=${html`<div class="legend" aria-hidden="true"><span><i class="sw sun"></i>p99</span><span><i class="sw sky"></i>p50</span></div>`}>
        <${Chart} samples=${lv.samples} series=${latSeries} windowS=${win} fmt=${(v) => `${ms(v)} ms`} height=${150} label="Produce latency p50 and p99, live" />
      <//>`;
  const lagP = html`
      <${Panel} title="Consumer lag" actions=${html`<a class="more" href="#/groups">All groups</a>`} flush>
        ${!groups ? html`<${Skel} rows=${4} cols=${2} />` : lagging.length ? html`<ul class="lagl">${lagging.map((g) => html`
          <li><a href=${`#/groups/${enc(g.group)}`}><span class="trunc">${g.group}</span><b class=${g.lag ? "" : "zero"}>${int(g.lag)} <span class="muted">msgs</span></b></a><${Meter} value=${g.lag} max=${maxLag} tone=${g.lag ? "sun" : "sky"} /><${Trend} h=${health(g)} /></li>`)}</ul>`
          : html`<${Empty} title="No consumer groups yet">Groups show up when a consumer with a group.id joins or commits.<//>`}
      <//>`;
  return html`
    <${Status} connected=${lv.connected} groups=${groups} info=${info} userTopics=${userN} inRate=${s.in[0]} />
    ${showStart && html`<${GetStarted} info=${info} topics=${topicsD.topics} groups=${groups.groups} rates=${s.topics || {}} reload=${reloadTopics} />`}
    <${Flow} groups=${groups && groups.groups} topics=${topicsD && topicsD.topics} info=${info} />
    ${!(info ? info.internals : builtinNow()) ? !info ? html`<section class="panel"><${Skel} rows=${2} cols=${6} /></section>` : html`<${Kpis} label="Cluster now" items=${[
      { label: "Messages in", n: s.in[0], unit: "msg/s", sub: "into all topics", dot: "sun" },
      { label: "Consumed", n: s.out[0], unit: "msg/s", sub: "groups' committed offsets", dot: "sky" },
      { label: "Brokers", n: info.brokers, fmt: int, unit: "online", sub: `controller is node ${info.controller}` },
      { label: "Consumer lag", n: lag, unit: lag == null ? "" : "msgs", sub: groups ? plural(groups.groups.length, "group") : "", info: "lag" },
      { label: "Data stored", ...B(info.data_bytes), sub: `${plural(info.topics, "topic")}, ${int(info.partitions)} partitions` },
      { label: "Replication", value: info.under_replicated ? int(info.under_replicated) : "Healthy", unit: info.under_replicated ? "under-replicated" : "", sub: info.offline ? `${int(info.offline)} offline partitions` : "every replica in sync", tone: info.under_replicated ? "warnv" : "good", dot: info.under_replicated ? "warn" : "ok", info: "isr" },
    ]} />` : html`<${Kpis} label="Broker now" items=${[
      { label: "Messages in", n: s.in[0], unit: "msg/s", sub: `${bytes(s.in[1])}/s`, dot: "sun" },
      { label: "Messages out", n: s.out[0], unit: "msg/s", sub: `${bytes(s.out[1])}/s`, dot: "sky" },
      { label: "Produce p99", n: s.p99, fmt: ms, unit: "ms", sub: `p50 ${ms(s.p50)} ms`, info: "p99" },
      { label: "Connections", n: s.conns, fmt: int, unit: "open", sub: info ? info.bootstrap : "" },
      { label: "Consumer lag", n: lag, unit: lag == null ? "" : "msgs", sub: groups ? plural(groups.groups.length, "group") : "", info: "lag" },
      { label: "Data on disk", ...B(info && info.data_bytes), sub: info ? `${plural(info.topics, "topic")}, ${int(info.partitions)} partitions` : "" },
      { label: "Durability", value: "fsync", unit: "per ack", sub: "No acked write is lost", tone: "good", dot: "ok", info: "fsync" },
    ]} />`}
    <section class="panel hero" aria-label="Throughput">
      <header class="panel-head">
        <h2>Throughput</h2><span class=${`live-dot${s.in[0] + s.out[0] > 0 ? "" : " off"}`} aria-hidden="true"></span>
        <div class="legend big"><span><i class="sw sun"></i>In <b>${unit === "msgs" ? compact(s.in[0]) + " msg/s" : bytes(s.in[1]) + "/s"}</b></span><span><i class="sw sky"></i>Out <b>${unit === "msgs" ? compact(s.out[0]) + " msg/s" : bytes(s.out[1]) + "/s"}</b></span></div>
        <div class="panel-actions">
          ${((info ? info.internals : builtinNow())) && html`<${Seg} label="Unit" value=${unit} set=${setUnit} options=${[["msgs", "Messages"], ["bytes", "Bytes"]]} />`}
          <${Seg} label="Window" cls="hide-sm" value=${win} set=${setWin} options=${[[60, "1 min"], [120, "2 min"], [300, "5 min"]]} />
        </div>
      </header>
      <${Chart} samples=${lv.samples} series=${series} windowS=${win} fmt=${fmt} height=${300} step=${s.every || 1000} label="Messages in and out per second, live" />
    </section>
    ${internals ? html`<div class="cols-3">${busiestP}${healthP}</div><div class="cols-3">${latencyP}${lagP}</div>`
      : html`${busiestP}<div class="cols-2">${lagP}${healthP}</div>`}`;
}

// ---- topics ---------------------------------------------------------------------
function Topics({ info, query }) {
  const [data, error, reload] = useApi("/api/topics", 5000);
  useLive();
  const [q, setQ] = useState(query.q || "");
  const [internal, setInternal] = useState(false);
  const [creating, setCreating] = useState(false);
  const [th, sort] = useSort(["name", 1]);
  const rates = (last() || {}).topics || {};
  const all = data ? data.topics.filter((t) => internal || !t.internal) : [];
  const list = sort(all.filter((t) => t.name.toLowerCase().includes(q.toLowerCase())), (t, k) => (k === "in" ? (rates[t.name] || [0])[0] : k === "out" ? (rates[t.name] || [0, 0, 0])[2] : k === "retention" ? Number(t.retention_ms) : t[k]));
  const maxBytes = Math.max(1, ...all.map((t) => t.bytes || 0));
  const sum = (k) => all.reduce((a, t) => a + t[k], 0);
  const inNow = all.reduce((a, t) => a + ((rates[t.name] || [0])[0]), 0);
  return html`
    ${data && all.length > 0 && html`<${Kpis} label="Topics summary" items=${[
      { label: "Topics", n: all.length, fmt: int, sub: data.total > all.length ? `${data.total - all.length} internal hidden` : "" },
      { label: "Partitions", n: sum("partitions"), fmt: int },
      { label: "Messages retained", n: sum("messages"), unit: "msgs" },
      { label: "Size on disk", ...B(all.some((t) => t.bytes != null) ? sum("bytes") : null) },
      { label: "Producing now", n: inNow, unit: "msg/s", dot: "sun" },
    ]} />`}
    <section class="panel">
      <div class="toolbar">
        <label class="search"><span class="sr">Filter topics</span>${I.search}<input type="search" value=${q} onInput=${(e) => setQ(e.target.value)} placeholder="Filter topics" data-slash /><kbd>/</kbd></label>
        <label class="check"><input type="checkbox" checked=${internal} onChange=${(e) => setInternal(e.target.checked)} /> Show internal</label>
        <span class="grow"></span>
        ${info && info.writes && html`<button class="btn primary" onClick=${() => setCreating(true)}>${I.plus}Create topic</button>`}
      </div>
      ${error && html`<${ErrorNote} error=${error} retry=${reload} />`}
      ${!data && !error ? html`<${Skel} rows=${6} cols=${6} />` : data && !list.length ? html`<${Empty} title=${q ? "No topic matches" : "No topics yet"}>${q ? "Clear the filter to see every topic." : html`Producing to a new name creates it${info && info.writes ? ", or use Create topic." : "."}`}<//>` : html`
      <div class="table-wrap"><table class="topics">
        <thead><tr>${th("name", "Topic")}${th("partitions", "Partitions", "num hide-sm")}${th("messages", "Messages", "num")}${th("bytes", "Size", "num hide-sm")}<th class="hide-sm bar-col"><span class="sr">Share of disk</span></th>${th("retention", "Retention", "num hide-sm")}${th("in", "In/s", "num")}${th("out", "Out/s", "num hide-sm")}</tr></thead>
        <tbody>${list.map((t) => {
          const r = rates[t.name] || [0, 0, 0, 0];
          return html`<tr key=${t.name} class="link" onClick=${() => go(`/topics/${enc(t.name)}`)}>
            <td><a class="name" href=${`#/topics/${enc(t.name)}`}>${t.name}</a><${Policy} p=${t.cleanup_policy} />${t.internal && html`<span class="badge">internal</span>`}${t.under_replicated > 0 && html`<span class="badge warn" title="Some replicas are not in sync">${t.under_replicated} under-replicated</span>`}</td>
            <td class="num hide-sm">${t.partitions}</td>
            <td class="num">${int(t.messages)}</td>
            <td class="num hide-sm">${bytes(t.bytes)}</td>
            <td class="hide-sm bar-col"><${Meter} value=${t.bytes || 0} max=${maxBytes} tone="ink" /></td>
            <td class="num hide-sm muted">${t.cleanup_policy === "compact" ? "by key" : retention(t.retention_ms)}</td>
            <td class=${`num ${r[0] ? "rate-in" : "zero"}`}>${compact(r[0])}</td>
            <td class=${`num hide-sm ${r[2] ? "rate-out" : "zero"}`}>${compact(r[2])}</td>
          </tr>`;
        })}</tbody>
      </table></div>
      ${data && data.total > data.topics.length && html`<div class="note">Showing ${data.topics.length} of ${data.total} topics.</div>`}`}
    </section>
    ${creating && html`<${CreateTopic} info=${info} onClose=${(ok) => { setCreating(false); ok && reload(); }} />`}`;
}

function topicHistory(samples, name) {
  return samples.filter((s) => s.topics).map((s) => { const r = s.topics[name] || [0, 0, 0, 0]; return { t: s.t, in: [r[0], r[1]], out: [r[2], r[3]] }; });
}

const CONFIG_GROUPS = [
  ["Cleanup and compaction", ["cleanup.policy", "min.cleanable.dirty.ratio", "min.compaction.lag.ms", "max.compaction.lag.ms", "delete.retention.ms"]],
  ["Retention", ["retention.ms", "retention.bytes"]],
  ["Segments", ["segment.bytes", "segment.ms"]],
  ["Messages", ["max.message.bytes", "message.timestamp.type", "message.timestamp.before.max.ms", "message.timestamp.after.max.ms"]],
];
const CFG_INFO = { "Cleanup and compaction": "compaction", Segments: "segment" };
const CONFIG_HELP = {
  "cleanup.policy": "delete drops old segments; compact keeps the latest value per key",
  "min.cleanable.dirty.ratio": "Share of uncompacted log that triggers the cleaner",
  "min.compaction.lag.ms": "A record stays uncompacted at least this long",
  "max.compaction.lag.ms": "A record is compacted within this time at the latest",
  "delete.retention.ms": "How long tombstones (key with a null value, meaning \"delete this key\") are kept after compaction",
  "retention.ms": "Segments older than this are deleted",
  "retention.bytes": "Per partition size limit before old segments go",
  "segment.bytes": "Size at which a new segment file starts",
  "segment.ms": "Age at which a new segment file starts",
  "max.message.bytes": "Largest record batch the topic accepts",
  "message.timestamp.type": "CreateTime keeps the producer's time, LogAppendTime uses the broker's",
  "message.timestamp.before.max.ms": "How far in the past a timestamp may be",
  "message.timestamp.after.max.ms": "How far in the future a timestamp may be",
};
function configHuman(name, v) {
  if (/\.ms$/.test(name)) return msHuman(v);
  if (/bytes$/.test(name)) return Number(v) < 0 ? "no limit" : bytes(Number(v));
  if (name === "min.cleanable.dirty.ratio") return `${Math.round(Number(v) * 100)}%`;
  return v;
}

function Topic({ name, info, query }) {
  const [t, error, reload] = useApi(`/api/topics/${enc(name)}`, 5000);
  const lv = useLive();
  const tab = query.tab || "overview";
  const [producing, setProducing] = useState(false);
  const [deleting, setDeleting] = useState(false);
  const [growing, setGrowing] = useState(false);
  const [trimming, setTrimming] = useState(false);
  const [moving, setMoving] = useState(null);
  const [groups] = useApi("/api/groups", 5000);
  const prev = useRef(null);
  const prates = useRef([]);
  // Per-partition in/s from the cumulative counters between two polls.
  if (t && (!prev.current || prev.current.t !== t)) {
    if (prev.current && t.partition_list[0] && t.partition_list[0].rates) {
      const dt = Math.max(1, (Date.now() - prev.current.at) / 1000);
      prates.current = t.partition_list.map((p, i) => { const o = prev.current.t.partition_list[i]; return o ? Math.max(0, (p.rates[0] - o.rates[0]) / dt) : 0; });
    }
    prev.current = { t, at: Date.now() };
  }
  const hist = useMemo(() => topicHistory(lv.samples, name), [lv.samples.length, last(), name]);
  const series = useMemo(() => [{ label: "In", color: "--sun", get: (x) => x.in[0] }, { label: "Out", color: "--sky", get: (x) => x.out[0], wash: 0.16 }], []);
  const consumers = groups ? groups.groups.filter((g) => g.topics.includes(name)) : null;
  const details = useGroupDetails(tab === "overview" && consumers ? consumers.slice(0, 8).map((g) => g.group) : [], 4000);
  if (error && !t) return html`<section class="panel"><${Empty} title="Can't open this topic">${error}. <a href="#/topics">Back to topics</a><//></section>`;
  if (!t) return html`<section class="panel"><${Skel} rows=${8} cols=${5} /></section>`;
  const r = (last() && last().topics && last().topics[name]) || [0, 0, 0, 0];
  const maxP = Math.max(1, ...t.partition_list.map((p) => p.bytes || 0));
  const segs = t.partition_list.reduce((a, p) => a + (p.segments || 0), 0);
  const internals = (info ? info.internals : builtinNow());
  const offline = t.partition_list.filter((p) => p.leader < 0).length, under = t.partition_list.filter((p) => p.isr && p.isr.length < p.replicas.length).length;
  const cfg = Object.fromEntries(t.configs.map((c) => [c.name, c]));
  const overrides = t.configs.filter((c) => !c.default).length;
  const movable = info && info.writes && info.brokers > 1;
  return html`
    <div class="subhead">
      <div class="badges">
        <${Policy} p=${t.cleanup_policy} />
        ${!(t.cleanup_policy || "").includes("compact") && html`<span class="badge">Delete after ${retention(t.retention_ms)}</span>`}
        <span class="badge">${plural(t.partitions, "partition")}</span>
        ${t.internal && html`<span class="badge">internal</span>`}
        ${offline ? html`<span class="badge bad"><i class="dot bad"></i>${plural(offline, "partition")} offline</span>` : under ? html`<span class="badge warn"><i class="dot warn"></i>${under} under-replicated</span>` : html`<span class="badge ok"><i class="dot ok"></i>All partitions online</span>`}
        ${!internals && html`<span class="badge">Replication ${t.replication}</span>`}
      </div>
      <div class="actions">
        <a class="btn hide-sm" href=${`#/topics/${enc(name)}?tab=messages`}>${I.messages}Browse messages</a>
        ${info && info.writes && html`<button class="btn hide-sm" onClick=${() => setGrowing(true)}>${I.plus}Partitions</button><button class="btn primary" onClick=${() => setProducing(true)}>${I.plus}Produce</button>`}
      </div>
    </div>
    <${Tabs} base=${`/topics/${enc(name)}`} value=${tab} tabs=${[["overview", "Overview"], ["messages", "Messages"], ["consumers", "Consumers", consumers ? consumers.length : null], ["config", "Config", overrides || null]]} />
    <div class="pane" key=${tab}>
    ${tab === "overview" && html`
      <${Kpis} label="Topic now" items=${[
        { label: "In", n: r[0], unit: "msg/s", sub: `${bytes(r[1])}/s`, dot: "sun" },
        { label: "Out", n: r[2], unit: "msg/s", sub: `${bytes(r[3])}/s`, dot: "sky" },
        { label: "Messages retained", n: t.messages, fmt: int, unit: "msgs" },
        { label: "Size on disk", ...B(t.bytes), sub: internals ? plural(segs, "segment") : `${t.replication} ${t.replication === 1 ? "copy" : "copies"} of each partition`, info: internals ? "segment" : "isr" },
        { label: "Consumer groups", n: consumers ? consumers.length : null, fmt: int, sub: consumers && consumers.length ? `${compact(consumers.reduce((a, g) => a + g.lag, 0))} msgs total lag` : "" },
      ]} />
      <${Panel} title="Traffic" actions=${html`<div class="legend" aria-hidden="true"><span><i class="sw sun"></i>In</span><span><i class="sw sky"></i>Out</span></div>`}>
        <${Chart} samples=${hist} series=${series} windowS=${internals ? 60 : 180} fmt=${compact} height=${170} step=${(last() && last().every) || 1000} label=${`${name} messages in and out per second`} />
      <//>
      <${PartitionLogs} t=${t} readers=${Object.values(details)} internals=${internals} />
      <${Panel} title="Partitions" flush actions=${html`<span class="muted">${internals ? `Single node: node ${info ? info.node_id ?? 0 : 0} leads every partition` : "The leader handles a partition's reads and writes"}</span>`}>
        <div class="table-wrap"><table>
          <thead><tr><th>Partition</th><th class="hide-sm">Leader</th><th class="hide-sm">Replicas<${Info} k="isr" /></th><th class="num">First offset<${Info} k="offset" /></th><th class="num">Next offset</th><th class="num">Messages</th><th class="num">Size</th><th class="hide-sm bar-col"><span class="sr">Share</span></th>${internals && html`<th class="num hide-sm">Segments<${Info} k="segment" /></th><th class="num">In/s</th>`}${movable && html`<th><span class="sr">Move</span></th>`}</tr></thead>
          <tbody>${t.partition_list.map((p, i) => html`<tr key=${p.partition} class="link" onClick=${() => go(`/topics/${enc(name)}?tab=messages&partition=${p.partition}`)}>
            <td><a class="name" href=${`#/topics/${enc(name)}?tab=messages&partition=${p.partition}`} aria-label=${`Messages in partition ${p.partition}`}><span class="pnum">${p.partition}</span></a></td>
            <td class="hide-sm">${p.leader < 0 ? html`<span class="pill bad"><i></i>none</span>` : html`<a class="name" href="#/brokers" onClick=${(e) => e.stopPropagation()}>node ${p.leader}</a>`}</td>
            <td class="hide-sm"><span class=${`pill ${(p.isr || []).length < p.replicas.length ? "warn" : "ok"}`} title=${`replicas on nodes ${p.replicas.join(", ")}`}><i></i>${(p.isr || p.replicas).length} of ${p.replicas.length} in sync</span></td>
            <td class="num muted">${int(p.start)}</td><td class="num">${int(p.end)}</td>
            <td class="num">${int(p.end - p.start)}</td><td class="num">${bytes(p.bytes)}</td>
            <td class="hide-sm bar-col"><${Meter} value=${p.bytes || 0} max=${maxP} tone="ink" /></td>
            ${internals && html`<td class="num hide-sm">${p.segments}</td>
            <td class=${`num ${prates.current[i] ? "rate-in" : "zero"}`}>${compact(prates.current[i] || 0)}</td>`}
            ${movable && html`<td class="num"><button class="btn sm" onClick=${(e) => { e.stopPropagation(); setMoving(p); }}>Move</button></td>`}</tr>`)}</tbody>
        </table></div>
      <//>
      <div class="note">Topic ID <code>${t.id}</code></div>`}
    ${tab === "messages" && html`<${Messages} query=${{ ...query, topic: name }} info=${info} fixed />`}
    ${tab === "consumers" && html`<${TopicConsumers} name=${name} groups=${consumers} />`}
    ${tab === "config" && html`<${ConfigTab} t=${t} info=${info} reload=${reload} />
      ${info && info.writes && !t.internal && !(t.cleanup_policy || "delete").split(",").every((x) => x.trim() === "compact") && html`<${DangerRow} label="Delete old records" help="Removes messages below an offset, in one partition or all of them, and keeps the topic. Consumers that were behind skip ahead to the new first offset." action="Delete records" onClick=${() => setTrimming(true)} />`}
      ${info && info.writes && !t.internal && html`<${DangerRow} label="Delete this topic" help=${`Removes ${name} and every message in it from disk. This can't be undone.`} action="Delete topic" onClick=${() => setDeleting(true)} />`}`}
    </div>
    ${producing && html`<${Produce} topic=${name} partitions=${t.partitions} info=${info} onClose=${(ok) => { setProducing(false); ok && reload(); }} />`}
    ${growing && html`<${AddPartitions} t=${t} onClose=${(ok) => { setGrowing(false); ok && reload(); }} />`}
    ${moving && html`<${MoveReplicas} topic=${name} p=${moving} onClose=${(ok) => { setMoving(null); ok && reload(); }} />`}
    ${trimming && html`<${DeleteRecords} t=${t} onClose=${(ok) => { setTrimming(false); ok && reload(); }} />`}
    ${deleting && html`<${DeleteTopic} topic=${name} onClose=${(ok) => { setDeleting(false); ok && go("/topics"); }} />`}`;
}

function TopicConsumers({ name, groups }) {
  const detail = useGroupDetails(groups ? groups.slice(0, 20).map((g) => g.group) : []);
  if (!groups) return html`<section class="panel"><${Skel} rows=${4} cols=${4} /></section>`;
  if (!groups.length) return html`<section class="panel"><${Empty} title="No consumer group reads this topic">Groups appear here once they commit an offset on ${name}. Reading in the console never joins a group.<//></section>`;
  return html`${groups.map((g) => {
    const d = detail[g.group];
    const offs = d ? d.offsets.filter((o) => o.topic === name) : [];
    const lag = offs.reduce((a, o) => a + o.lag, 0);
    return html`<${Panel} title=${html`<a class="name" href=${`#/groups/${enc(g.group)}`}>${g.group}</a>`} flush actions=${html`<${StatePill} s=${g.state} /><span class="muted">${plural(g.members, "member")}</span><b class="lagnum">${d ? int(lag) : "–"} <span class="muted">msgs behind</span></b>`}>
      ${d ? html`<${OffsetTable} offsets=${offs} showTopic=${false} />` : html`<${Skel} rows=${2} cols=${4} />`}
    <//>`;
  })}`;
}

function OffsetTable({ offsets, showTopic = true }) {
  const short = (m) => (m ? (m.length > 22 ? m.slice(0, 22) + "…" : m) : "unassigned");
  return html`<div class="table-wrap"><table>
    <thead><tr>${showTopic && html`<th>Topic</th>`}<th>Partition</th><th class="hide-sm">Member</th><th class="num">Committed<${Info} k="offset" /></th><th class="num hide-sm">End</th><th class="prog-col">Consumed</th><th class="num">Lag</th></tr></thead>
    <tbody>${offsets.map((o) => html`<tr key=${o.topic + o.partition}>
      ${showTopic && html`<td><a class="name" href=${`#/topics/${enc(o.topic)}`}>${o.topic}</a></td>`}<td><span class="pnum">${o.partition}</span></td>
      <td class="hide-sm mono muted" title=${o.member || ""}>${short(o.member)}</td>
      <td class="num">${int(o.committed)}</td><td class="num hide-sm">${int(o.end)}</td>
      <td class="prog-col"><${Meter} value=${o.committed} max=${o.end || 1} tone=${o.lag ? "sun" : "ok"} label=${`${o.end ? Math.round((o.committed / o.end) * 100) : 100}% consumed`} /></td>
      <td class=${`num ${o.lag ? "lagnum" : "zero"}`}>${int(o.lag)}</td></tr>`)}</tbody>
  </table></div>`;
}

// ---- messages -------------------------------------------------------------------
// Bytes as shown: JSON pretty-printed, text as is, binary as base64.
function show(v, mode) {
  if (!v) return { kind: "null", text: "null" };
  if (v.decoded && mode !== "text") {
    let text = v.decoded.text;
    try { text = JSON.stringify(JSON.parse(text), null, 2); } catch {}
    return { kind: "json", text };
  }
  if (v.b64 != null) return { kind: "base64", text: v.b64 };
  if (mode !== "text") {
    const s = v.text.trim();
    if ((s.startsWith("{") || s.startsWith("[")) && !v.cut) {
      try { return { kind: "json", text: JSON.stringify(JSON.parse(s), null, 2) }; } catch {}
    }
  }
  return { kind: "text", text: v.text };
}
const preview = (v) => (!v ? html`<span class="muted">null</span>` : v.decoded ? v.decoded.text.slice(0, 240) : v.b64 != null ? html`<span class="muted">base64 </span>${v.b64.slice(0, 120)}` : v.text.slice(0, 240));
// JSON syntax colours: keys, strings, numbers, literals.
const JSON_RE = /("(?:\\.|[^"\\])*")(\s*:)?|(-?\d+(?:\.\d+)?(?:[eE][+-]?\d+)?)|\b(true|false|null)\b/g;
function JsonText({ text }) {
  const out = [];
  let at = 0;
  for (const m of text.matchAll(JSON_RE)) {
    if (m.index > at) out.push(text.slice(at, m.index));
    if (m[1]) out.push(m[2] ? html`<span class="j-k">${m[1]}</span>${m[2]}` : html`<span class="j-s">${m[1]}</span>`);
    else if (m[3]) out.push(html`<span class="j-n">${m[3]}</span>`);
    else out.push(html`<span class="j-l">${m[4]}</span>`);
    at = m.index + m[0].length;
  }
  out.push(text.slice(at));
  return out;
}

// Filters live in the URL (#/messages?topic=orders&q=paid&path=status&eq=PAID), so a search can be shared.
const FROM_LABEL = { latest: "newest", earliest: "oldest", offset: "an offset", time: "a time" };
const toLocal = (ms) => { if (!ms) return ""; const d = new Date(Number(ms)); return new Date(d.getTime() - d.getTimezoneOffset() * 60000).toISOString().slice(0, 19); };
function Messages({ query, info, fixed }) {
  const [topics] = useApi("/api/topics");
  const topic = query.topic || "";
  const fromQuery = () => ({ partition: query.partition ?? "", from: query.from || "latest", at: query.from === "time" ? toLocal(query.at) : query.at || "", until: toLocal(query.until), limit: query.limit || "50",
    q: query.q || "", in: query.in || "any", path: query.path || "", eq: query.eq || "", scan: query.scan || "10000" });
  const [form, setForm] = useState(fromQuery);
  const [res, setRes] = useState(null);
  const [error, setError] = useState(null);
  const [busy, setBusy] = useState(false);
  const [open, setOpen] = useState(null);
  const [picked, setPicked] = useState(() => new Set());
  const [tail, setTail] = useState(null); // { es, n, skipped, problem }
  const [moreFilters, setMoreFilters] = useState(!!(query.path || query.until));
  const [producing, setProducing] = useState(null);
  const meta = topics && topics.topics.find((t) => t.name === topic);
  const set = (k) => (e) => setForm((f) => ({ ...f, [k]: e.target.value }));
  const params = (f, more) => {
    const p = new URLSearchParams({ limit: f.limit });
    if (f.partition !== "") p.set("partition", f.partition);
    if (more) { p.set("from", "offset"); p.set("at", String(more)); }
    else {
      p.set("from", f.from);
      if (f.from === "offset") p.set("at", f.at || "0");
      if (f.from === "time") p.set("at", String(f.at ? new Date(f.at).getTime() : Date.now() - 3600e3));
    }
    if (f.q.trim()) { p.set("q", f.q.trim()); if (f.in !== "any") p.set("in", f.in); }
    if (f.path.trim()) { p.set("path", f.path.trim()); if (f.eq !== "") p.set("eq", f.eq); }
    if (f.until) p.set("until", String(new Date(f.until).getTime()));
    if (f.q.trim() || f.path.trim() || f.until) p.set("scan", f.scan);
    return p;
  };
  const filtering = (f) => !!(f.q.trim() || f.path.trim() || f.until);
  const share = (f) => {
    // Keep the address bar in step with the form, without reloading (replaceState fires no hashchange).
    const p = params(f);
    ["limit"].forEach((k) => f[k] === "50" && p.delete(k));
    if (p.get("from") === "latest") p.delete("from");
    if (f.scan === "10000") p.delete("scan");
    const base = fixed ? `#/topics/${enc(topic)}?tab=messages` : `#/messages?topic=${enc(topic)}`;
    const qs = p.toString();
    history.replaceState(null, "", `${location.search}${base}${qs ? "&" + qs : ""}`);
  };
  const load = async (more, f = form) => {
    if (!topic) return;
    setBusy(true); setError(null);
    try {
      const r = await api(`/api/topics/${enc(topic)}/messages?${params(f, more)}`);
      setRes(more && res ? { ...r, records: res.records.concat(r.records), scanned: res.scanned + r.scanned } : r);
      if (!more) { setOpen(null); setPicked(new Set()); share(f); }
    } catch (e) { setError(e.message); }
    setBusy(false);
  };
  const stopTail = () => setTail((t) => { if (t) t.es.close(); return null; });
  const startTail = () => {
    stopTail();
    const p = params(form);
    ["from", "at", "limit", "scan", "until"].forEach((k) => p.delete(k));
    const es = new EventSource(withC(`/api/topics/${enc(topic)}/tail?${p}`));
    const t = { es, n: 0, skipped: 0, problem: null };
    setRes((r) => r || { records: [], count: 0, next: {}, scanned: 0 });
    es.onmessage = (e) => {
      const d = JSON.parse(e.data);
      t.n += d.records.length; t.skipped += d.skipped;
      setRes((r) => ({ ...(r || {}), records: d.records.slice().reverse().concat((r && r.records) || []).slice(0, 500), tailing: true }));
      setTail({ ...t });
    };
    es.addEventListener("problem", (e) => { t.problem = JSON.parse(e.data).error; setTail({ ...t }); });
    setTail(t);
  };
  useEffect(() => () => tail && tail.es.close(), [tail && tail.es]);
  useEffect(() => { stopTail(); setRes(null); const f = fromQuery(); setForm(f); if (topic) load(undefined, f); }, [topic, query.partition, query.q, query.path, query.eq]);
  const recs = res ? res.records : [];
  const single = form.partition !== "" && res && res.next && res.next[form.partition];
  const canMore = single && form.from !== "latest" && recs.length && meta && !tail;
  const id = (r) => `${r.partition}:${r.offset}`;
  const sel = open && recs.find((r) => id(r) === open);
  const move = (d) => { const i = recs.findIndex((r) => id(r) === open); const n = recs[Math.max(0, Math.min(recs.length - 1, i + d))]; n && setOpen(id(n)); };
  const chosen = picked.size ? recs.filter((r) => picked.has(id(r))) : recs;
  const toggle = (r) => setPicked((s) => { const n = new Set(s); n.has(id(r)) ? n.delete(id(r)) : n.add(id(r)); return n; });
  const masked = recs.some((r) => r.value && r.value.text && r.value.text.includes("••••"));
  const clear = () => { const f = { ...form, q: "", in: "any", path: "", eq: "", until: "" }; setForm(f); load(undefined, f); };
  return html`
    <section class="panel msgs">
      <form class="toolbar" onSubmit=${(e) => { e.preventDefault(); stopTail(); load(); }}>
        ${!fixed && html`<label class="field"><span>Topic</span>
          <select value=${topic} onChange=${(e) => go(`/messages?topic=${enc(e.target.value)}`)}>
            <option value="" disabled>Choose a topic</option>
            ${topics && topics.topics.map((t) => html`<option value=${t.name}>${t.name}</option>`)}
          </select></label>`}
        <label class="field"><span>Partition</span>
          <select value=${form.partition} onChange=${set("partition")}>
            <option value="">All</option>
            ${meta && Array.from({ length: Math.min(meta.partitions, 1000) }, (_, i) => html`<option value=${i}>${i}</option>`)}
          </select></label>
        <label class="field"><span>Start from</span>
          <select value=${form.from} onChange=${set("from")}>
            <option value="latest">Newest</option><option value="earliest">Oldest</option>
            <option value="offset">Offset</option><option value="time">Time</option>
          </select></label>
        ${form.from === "offset" && html`<label class="field"><span>Offset</span><input inputmode="numeric" value=${form.at} onInput=${set("at")} placeholder="0" class="w-off" /></label>`}
        ${form.from === "time" && html`<label class="field"><span>Since</span><input type="datetime-local" step="1" value=${form.at} onInput=${set("at")} /></label>`}
        <label class="field"><span>Show</span>
          <select value=${form.limit} onChange=${set("limit")}>${["20", "50", "100", "200", "500"].map((n) => html`<option value=${n}>${n}</option>`)}</select></label>
        <div class="field grow"><span id="sl">Containing text</span>
          <div class="search joined">
            ${I.search}<input type="search" value=${form.q} onInput=${set("q")} placeholder=${form.in === "any" ? "Key, value or header text" : `Text in the ${form.in}`} aria-labelledby="sl" data-slash />
            <select value=${form.in} onChange=${set("in")} aria-label="Search in"><option value="any">Anywhere</option><option value="key">Key</option><option value="value">Value</option><option value="headers">Headers</option></select>
          </div></div>
        <button class="btn primary" disabled=${!topic || busy}>${busy ? "Reading" : filtering(form) ? "Search" : "Read"}</button>
        <button type="button" class=${`btn${tail ? " live-on" : ""}`} disabled=${!topic} onClick=${() => (tail ? stopTail() : startTail())} aria-pressed=${!!tail}
          title="Show new messages as they arrive (uses the text and JSON filters)">${tail ? I.pause : I.play}${tail ? "Stop live" : "Live tail"}</button>
      </form>
      <div class="filters">
        <button type="button" class="link-btn" aria-expanded=${moreFilters} onClick=${() => setMoreFilters(!moreFilters)}>${moreFilters ? "Fewer filters" : "More filters: JSON field, time range, how far to search"}</button>
        ${moreFilters && html`<div class="toolbar sub">
          <label class="field"><span>JSON field</span><input value=${form.path} onInput=${set("path")} placeholder="customer.city" class="w-path" /></label>
          <label class="field"><span>equals</span><input value=${form.eq} onInput=${set("eq")} placeholder="Pune (empty: field exists)" /></label>
          <label class="field"><span>Until</span><input type="datetime-local" step="1" value=${form.until} onInput=${set("until")} /></label>
          <label class="field"><span>Search up to</span><select value=${form.scan} onChange=${set("scan")}>${[["1000", "1,000 messages"], ["10000", "10,000 messages"], ["100000", "100,000 messages"], ["200000", "200,000 messages"]].map(([v, l]) => html`<option value=${v}>${l}</option>`)}</select></label>
          ${filtering(form) && html`<button type="button" class="btn sm" onClick=${clear}>Clear filters</button>`}
        </div>`}
      </div>
      ${tail && html`<div class="tailbar" role="status"><span class="live-dot"></span><b>Live</b><span class="muted">${tail.n ? `${int(tail.n)} new ${tail.n === 1 ? "message" : "messages"}${filtering(form) ? " matching" : ""}` : "Waiting for new messages…"}${tail.skipped ? `, ${int(tail.skipped)} more arrived too fast to show` : ""}</span>${tail.problem && html`<span class="lag">${tail.problem}</span>`}</div>`}
      ${error && html`<${ErrorNote} error=${error} retry=${() => load()} />`}
      ${!topic ? html`<${Empty} title="Pick a topic to read">Reading here never joins a consumer group or commits offsets.<//>`
        : !res && !error ? html`<${Skel} rows=${8} cols=${5} />`
        : res && !recs.length && !tail ? html`<${Empty} title=${filtering(form) ? "No message matches" : "No messages in this range"}>${filtering(form) ? `Looked at ${int(res.scanned)} messages starting from the ${FROM_LABEL[form.from]}. Search further back (Start from: Oldest), or raise "Search up to".` : "Try starting from Oldest, or another partition."}<//>`
        : res && recs.length > 0 && html`
      <div class="selbar">
        <label class="check"><input type="checkbox" checked=${picked.size > 0 && picked.size === recs.length} onChange=${(e) => setPicked(e.target.checked ? new Set(recs.map(id)) : new Set())} aria-label="Select all loaded messages" /> ${picked.size ? `${int(picked.size)} selected` : "Select"}</label>
        <span class="grow"></span>
        <button class="btn sm" onClick=${() => copyText(JSON.stringify(chosen.map(plainRecord), null, 2), `${plural(chosen.length, "message")} copied as JSON`)}>${I.copy}Copy JSON</button>
        <button class="btn sm" onClick=${() => download(`${topic}.json`, JSON.stringify(chosen.map(plainRecord), null, 2), "application/json")}>${I.download}JSON</button>
        <button class="btn sm" onClick=${() => download(`${topic}.csv`, toCsv(chosen), "text/csv")}>${I.download}CSV</button>
        <button class="btn sm hide-sm" onClick=${() => copyText(location.href, "Link to this search copied")}>${I.link}Copy link</button>
      </div>
      <div class=${`split${sel ? " has-sel" : ""}`}>
        <div class="table-wrap list"><table>
          <thead><tr><th class="pick"><span class="sr">Select</span></th><th class="num">Partition</th><th class="num">Offset</th><th>Time</th><th>Key</th><th>Value</th><th class="num hide-sm">Size</th></tr></thead>
          <tbody>${recs.map((r) => {
            const rid = id(r), isOpen = open === rid;
            return html`<tr key=${rid} class=${`link${isOpen ? " open" : ""}`} onClick=${() => setOpen(isOpen ? null : rid)} tabindex="0" aria-selected=${isOpen}
                onKeyDown=${(e) => { if (e.key === "Enter" || e.key === " ") { e.preventDefault(); setOpen(isOpen ? null : rid); } else if (e.key === "ArrowDown" || e.key === "ArrowUp") { e.preventDefault(); const n = e.key === "ArrowDown" ? e.currentTarget.nextElementSibling : e.currentTarget.previousElementSibling; n && n.focus(); } }}>
                <td class="pick" onClick=${(e) => e.stopPropagation()}><input type="checkbox" checked=${picked.has(rid)} onChange=${() => toggle(r)} aria-label=${`Select offset ${r.offset}`} /></td>
                <td class="num p">${r.partition}</td><td class="num o">${r.offset}</td>
                <td class="t">${time(r.timestamp)}</td>
                <td class="key">${preview(r.key)}</td><td class="val">${preview(r.value)}</td>
                <td class="num hide-sm muted">${bytes((r.value ? r.value.size : 0) + (r.key ? r.key.size : 0))}</td></tr>`;
          })}</tbody>
        </table></div>
        ${sel && html`<${MessageDetail} r=${sel} topic=${topic} onClose=${() => setOpen(null)} onMove=${move} onResend=${info && info.writes ? () => setProducing(sel) : null} />`}
      </div>
      <div class="note">${tail ? `Showing the newest ${int(recs.length)} (up to 500). ` : `${int(res.count)} shown${res.filtered ? ` out of ${int(res.scanned)} looked at` : ""}${res.filtered && res.stopped === "budget" ? ` (stopped at the ${int(res.scanned)}-message search limit; raise "Search up to" or start later)` : res.filtered && res.stopped === "time" ? " (stopped after 8 seconds of searching)" : ""}${res.truncated ? `, stopped at the ${bytes(res.max_bytes)} response cap` : ""}. `}Values over 4 KiB are cut; the full size is shown.${masked ? html` <span class="badge">Some text hidden by Data safety rules</span>` : ""}
        ${canMore && html` <button class="btn sm" onClick=${() => load(res.next[form.partition])}>Load more</button>`}</div>`}
    </section>
    ${producing && html`<${Produce} topic=${topic} partitions=${meta ? meta.partitions : 1} info=${info} initial=${resendForm(producing)} onClose=${() => setProducing(null)} />`}`;
}

// Exports carry what the screen shows: text (or base64), already masked.
const plainVal = (v) => (!v ? null : v.decoded ? v.decoded.text : v.text != null ? v.text : `base64:${v.b64}`);
const plainRecord = (r) => ({ partition: r.partition, offset: r.offset, timestamp: r.timestamp, time: new Date(r.timestamp).toISOString(), key: plainVal(r.key), value: plainVal(r.value), headers: Object.fromEntries(r.headers.map(([k, v]) => [k, plainVal(v)])) });
const csvCell = (v) => { const s = v == null ? "" : typeof v === "string" ? v : JSON.stringify(v); return /[",\n\r]/.test(s) ? `"${s.replace(/"/g, '""')}"` : s; };
const toCsv = (rs) => ["partition,offset,time,key,value,headers"].concat(rs.map(plainRecord).map((r) => [r.partition, r.offset, r.time, r.key, r.value, JSON.stringify(r.headers)].map(csvCell).join(","))).join("\r\n");
function download(name, text, type) {
  const a = document.createElement("a");
  a.href = URL.createObjectURL(new Blob([text], { type }));
  a.download = name;
  a.click();
  setTimeout(() => URL.revokeObjectURL(a.href), 1000);
  toast(`Saved ${name}`);
}
async function copyText(text, done = "Copied to clipboard") {
  try { await navigator.clipboard.writeText(text); toast(done); } catch { toast("Copy failed: select the text instead", "bad"); }
}
const resendForm = (r) => ({ key: r.key && r.key.text != null ? r.key.text : "", value: r.value && r.value.text != null ? r.value.text : "", headers: r.headers.map(([k, v]) => `${k}=${v && v.text != null ? v.text : ""}`).join("\n"), partition: String(r.partition) });
function looksJson(v) {
  const s = v.trim();
  if (!(s.startsWith("{") || s.startsWith("["))) return null;
  try { JSON.parse(s); return true; } catch { return false; }
}

function MessageDetail({ r, topic, onClose, onMove, onResend }) {
  const [mode, setMode] = useState("auto");
  const v = show(r.value, mode);
  const ref = useRef(null);
  useEffect(() => {
    const k = (e) => { if (e.key === "Escape" && !document.querySelector("dialog[open]")) onClose(); };
    addEventListener("keydown", k);
    return () => removeEventListener("keydown", k);
  }, []);
  return html`<aside class="detail" ref=${ref} aria-label=${`Message ${r.partition}:${r.offset}`}>
    <div class="detail-back"><button type="button" onClick=${onClose}><span class="rot">${I.chev}</span>Messages</button><span class="trunc">${topic}</span></div>
    <header class="detail-head">
      <div><h3>Offset ${int(r.offset)}</h3><p class="muted">Partition ${r.partition}, ${time(r.timestamp)}</p></div>
      <div class="actions">
        <button class="icon-btn sm" onClick=${() => onMove(-1)} aria-label="Previous message"><span class="rot">${I.chev}</span></button>
        <button class="icon-btn sm" onClick=${() => onMove(1)} aria-label="Next message">${I.chev}</button>
        <button class="icon-btn sm hide-sm" onClick=${onClose} aria-label="Close message">${I.close}</button>
      </div>
    </header>
    <div class="detail-body">
      <div class="detail-bar">
        <${Seg} label="Value format" value=${mode} set=${setMode} options=${[["auto", "Formatted"], ["text", "Raw"]]} />
        <span class="badge">${v.kind}</span>
        <span class="muted small">${r.value ? bytes(r.value.size) : ""}${r.value && r.value.cut && !r.value.decoded ? ", cut at 4 KiB" : ""}</span>
        <${SchemaNote} v=${r.value} />
        <span class="grow"></span>
        <${Copy} text=${v.text} label="Copy value" />
        <button class="icon-btn sm" onClick=${() => copyText(`${location.origin}/${location.search}#/topics/${enc(topic)}?tab=messages&partition=${r.partition}&from=offset&at=${r.offset}&limit=1`, "Link to this message copied")} aria-label="Copy a link to this message" title="Copy link">${I.link}</button>
        ${onResend && html`<button class="icon-btn sm" onClick=${onResend} aria-label="Send a copy of this message" title="Send a copy">${I.rewind}</button>`}
      </div>
      <pre class="code">${v.kind === "json" ? html`<${JsonText} text=${v.text} />` : v.text}</pre>
      <h4>Key</h4>
      <div class="kvline"><code>${r.key ? show(r.key, r.key.decoded ? "auto" : "text").text : "null"}</code>${r.key && html`<${Copy} text=${show(r.key, r.key.decoded ? "auto" : "text").text} label="Copy" />`}</div>
      ${r.key && html`<${SchemaNote} v=${r.key} />`}
      <h4>Headers <span class="muted">${r.headers.length}</span></h4>
      ${r.headers.length ? html`<dl class="kv">${r.headers.map(([k, hv]) => html`<dt>${k}</dt><dd>${hv ? show(hv, "text").text : "null"}</dd>`)}</dl>` : html`<p class="muted small">No headers</p>`}
      <h4>Timestamp</h4>
      <dl class="kv"><dt>Epoch ms</dt><dd>${r.timestamp}</dd><dt>UTC</dt><dd>${new Date(r.timestamp).toISOString()}</dd></dl>
    </div>
  </aside>`;
}

// Which schema decoded a record (Schema Registry wire format), or why it did not decode.
function SchemaNote({ v }) {
  if (v && v.decoded) { const s = v.decoded.schema; return html`<span class="muted small">schema id ${s.id}, <a href=${`#/schemas/${enc(s.subject)}?v=${s.version}`}>${s.subject}</a> version ${s.version}</span>`; }
  return v && v.decode_error ? html`<span class="lag small" title="Shown as stored">Not decoded: ${v.decode_error}</span>` : null;
}

// ---- schemas --------------------------------------------------------------------
// The Schema Registry's own REST API, through the console (the same rules as over HTTP).
const reg = (path) => `/api/registry${path}`;
const LEVELS = ["BACKWARD", "BACKWARD_TRANSITIVE", "FORWARD", "FORWARD_TRANSITIVE", "FULL", "FULL_TRANSITIVE", "NONE"];
const prettySchema = (doc) => {
  if ((doc.schemaType || "AVRO") === "PROTOBUF") return doc.schema;
  try { return JSON.stringify(JSON.parse(doc.schema), null, 2); } catch { return doc.schema; }
};
// Line diff by longest common subsequence: [" " | "-" | "+", line]. Null when too large to compare.
function lineDiff(a, b) {
  const x = a.split("\n"), y = b.split("\n"), n = x.length, m = y.length;
  if (n * m > 4e6) return null;
  const L = Array.from({ length: n + 1 }, () => new Uint32Array(m + 1));
  for (let i = n - 1; i >= 0; i--) for (let j = m - 1; j >= 0; j--) L[i][j] = x[i] === y[j] ? L[i + 1][j + 1] + 1 : Math.max(L[i + 1][j], L[i][j + 1]);
  const out = [];
  let i = 0, j = 0;
  while (i < n && j < m) {
    if (x[i] === y[j]) { out.push([" ", x[i]]); i++; j++; }
    else if (L[i + 1][j] >= L[i][j + 1]) out.push(["-", x[i++]]);
    else out.push(["+", y[j++]]);
  }
  while (i < n) out.push(["-", x[i++]]);
  while (j < m) out.push(["+", y[j++]]);
  return out;
}
const registryOff = (e) => e && /--schema-registry|built-in console/.test(e);

function Schemas({ info, query }) {
  const [state, setState] = useState(null);
  const [tick, setTick] = useState(0);
  const [q, setQ] = useState(query.q || "");
  const [deleted, setDeleted] = useState(false);
  const [creating, setCreating] = useState(false);
  const [th, sort] = useSort(["subject", 1]);
  useEffect(() => {
    let live = true;
    (async () => {
      try {
        const [all, current, global] = await Promise.all([api(reg("/subjects?deleted=true")), api(reg("/subjects")), api(reg("/config"))]);
        const rows = await Promise.all(all.map(async (subject) => {
          const [v, c] = await Promise.all([api(reg(`/subjects/${enc(subject)}/versions/latest?deleted=true`)).catch(() => null), api(reg(`/config/${enc(subject)}?defaultToGlobal=true`)).catch(() => null)]);
          return { subject, deleted: !current.includes(subject), type: v ? v.schemaType || "AVRO" : "", version: v ? v.version : null, id: v ? v.id : null, refs: v && v.references ? v.references.length : 0, level: c ? c.compatibilityLevel : "" };
        }));
        live && setState({ rows, global: global.compatibilityLevel });
      } catch (e) { live && setState({ error: e.message }); }
    })();
    return () => { live = false; };
  }, [tick]);
  if (state && registryOff(state.error)) return html`<section class="panel"><${Empty} title="The Schema Registry is off">Start the broker with --schema-registry to keep Avro, Protobuf and JSON schemas here.<//></section>`;
  const rows = state && state.rows ? sort(state.rows.filter((r) => (deleted || !r.deleted) && r.subject.toLowerCase().includes(q.toLowerCase())), (r, k) => r[k]) : [];
  const hidden = state && state.rows ? state.rows.filter((r) => r.deleted).length : 0;
  return html`<section class="panel">
      <div class="toolbar">
        <label class="search"><span class="sr">Filter subjects</span>${I.search}<input type="search" value=${q} onInput=${(e) => setQ(e.target.value)} placeholder="Filter subjects" data-slash /><kbd>/</kbd></label>
        <label class="check"><input type="checkbox" checked=${deleted} onChange=${(e) => setDeleted(e.target.checked)} /> Show deleted${hidden ? ` (${hidden})` : ""}</label>
        <span class="grow"></span>
        ${info && info.writes && html`<button class="btn primary" onClick=${() => setCreating(true)}>${I.plus}Register schema</button>`}
      </div>
      ${state && state.error && html`<${ErrorNote} error=${state.error} retry=${() => setTick((n) => n + 1)} />`}
      ${!state ? html`<${Skel} rows=${5} cols=${6} />` : state.rows && !rows.length ? html`<${Empty} title=${q ? "No subject matches" : "No schemas yet"}>${q ? "Clear the filter to see every subject." : "Serializers register schemas when they first write, under the subject topic-value or topic-key."}<//>` : state.rows && html`
      <header class="panel-head"><h2>${plural(rows.length, "subject")}</h2><span class="muted">Default compatibility ${state.global}</span></header>
      <div class="table-wrap"><table>
        <thead><tr>${th("subject", "Subject")}${th("type", "Type")}${th("version", "Latest version", "num")}${th("id", "ID", "num")}${th("level", "Compatibility", "hide-sm")}${th("refs", "References", "num hide-sm")}</tr></thead>
        <tbody>${rows.map((r) => html`<tr key=${r.subject} class="link" onClick=${() => go(`/schemas/${enc(r.subject)}`)}>
          <td><a class="name" href=${`#/schemas/${enc(r.subject)}`}>${r.subject}</a>${r.deleted && html` <span class="badge">deleted</span>`}</td>
          <td>${r.type}</td><td class="num">${r.version ?? ""}</td><td class="num">${r.id ?? ""}</td>
          <td class="hide-sm">${r.level}</td><td class="num hide-sm">${r.refs || ""}</td></tr>`)}</tbody>
      </table></div>`}
    </section>
    ${creating && html`<${RegisterSchema} onClose=${(done) => { setCreating(false); if (done) { setTick((n) => n + 1); go(`/schemas/${enc(done)}`); } }} />`}`;
}

function Subject({ name, info, query }) {
  const s = enc(name);
  const [versions, error, reload] = useApi(reg(`/subjects/${s}/versions?deleted=true`));
  const [current] = useApi(reg(`/subjects/${s}/versions`));
  const latest = versions && versions.length ? versions[versions.length - 1] : null;
  const v = query.v || latest;
  const [doc, docError] = useApi(v ? reg(`/subjects/${s}/versions/${v}?deleted=true`) : null);
  const [refBy] = useApi(v ? reg(`/subjects/${s}/versions/${v}/referencedby`) : null);
  const [cfg, , reloadCfg] = useApi(reg(`/config/${s}?defaultToGlobal=true`));
  const [other] = useApi(query.cmp ? reg(`/subjects/${s}/versions/${query.cmp}?deleted=true`) : null);
  const [modal, setModal] = useState(null);
  const [level, setLevel] = useState("");
  const [msg, setMsg] = useState(null);
  const writes = info && info.writes;
  const live = (n) => (current || []).includes(n);
  const refresh = () => { reload(); reloadCfg(); };
  if (registryOff(error)) return html`<section class="panel"><${Empty} title="The Schema Registry is off">Start the broker with --schema-registry to keep schemas here.<//></section>`;
  if (error) return html`<section class="panel"><${ErrorNote} error=${error} retry=${reload} /></section>`;
  if (!versions) return html`<section class="panel"><${Skel} rows=${6} cols=${3} /></section>`;
  const text = doc ? prettySchema(doc) : "";
  const diff = doc && other ? lineDiff(prettySchema(other), text) : null;
  const href = (q) => `#/schemas/${s}?${new URLSearchParams(Object.entries({ v, ...q }).filter(([, x]) => x != null && x !== "")).toString()}`;
  const saveLevel = async () => {
    try { await api(reg(`/config/${s}`), { method: "PUT", body: JSON.stringify({ compatibility: level }) }); toast(`Compatibility of ${name} set to ${level}`); setLevel(""); reloadCfg(); } catch (e) { setMsg(e.message); }
  };
  return html`<section class="panel">
      <header class="panel-head"><h2>Version ${v}${doc && html` <span class="muted">· id ${doc.id} · ${doc.schemaType || "AVRO"}</span>`}${!live(Number(v)) && html` <span class="badge">deleted</span>`}</h2>
        <div class="actions">
          <label class="field inline"><span>Compare with</span><select value=${query.cmp || ""} onChange=${(e) => go(href({ cmp: e.target.value }).slice(1))}><option value="">none</option>${versions.filter((n) => String(n) !== String(v)).map((n) => html`<option value=${n}>version ${n}</option>`)}</select></label>
          <${Copy} text=${text} label="Copy schema" />
          ${writes && html`<button class="btn sm" onClick=${() => setModal({ kind: "register" })}>${I.plus}New version</button>`}
          ${writes && html`<button class="btn sm danger" onClick=${() => setModal({ kind: "delete", version: Number(v), permanent: !live(Number(v)) })}>${I.trash}${live(Number(v)) ? "Delete version" : "Delete permanently"}</button>`}
        </div></header>
      <div class="panel-body"><nav class="chips" aria-label="Versions">${versions.map((n) => html`<a class=${`chip${String(n) === String(v) ? " on" : ""}`} href=${href({ v: n, cmp: query.cmp })}>${n}${!live(n) ? " (deleted)" : ""}</a>`)}</nav>
      ${docError && html`<${ErrorNote} error=${docError} />`}
      ${diff ? html`<pre class="code diff">${diff.map(([op, line]) => html`<span class=${op === "+" ? "add" : op === "-" ? "del" : ""}>${op} ${line}
</span>`)}</pre><div class="note">Lines marked - are only in version ${query.cmp}, + only in version ${v}.</div>`
        : doc && html`<pre class="code">${(doc.schemaType || "AVRO") === "PROTOBUF" ? text : html`<${JsonText} text=${text} />`}</pre>`}
      </div>
    </section>
    <section class="panel">
      <header class="panel-head"><h2>References</h2></header>
      <div class="panel-body">
      ${doc && doc.references && doc.references.length ? html`<dl class="kv">${doc.references.map((r) => html`<dt>${r.name}</dt><dd><a href=${`#/schemas/${enc(r.subject)}?v=${r.version}`}>${r.subject} version ${r.version}</a></dd>`)}</dl>` : html`<p class="muted small">This version refers to no other schema.</p>`}
      <h4>Referenced by</h4>
      ${refBy && refBy.length ? html`<p>${refBy.map((id) => html`<${SchemaLink} id=${id} /> `)}</p>` : html`<p class="muted small">No other schema refers to this version.</p>`}
      </div>
    </section>
    <section class="panel">
      <header class="panel-head"><h2>Compatibility</h2><span class="muted">${cfg ? cfg.compatibilityLevel : ""}</span></header>
      <div class="panel-body">
      <p class="muted small">Which changes a new version may make. BACKWARD: new readers read old data. FORWARD: old readers read new data. FULL: both. TRANSITIVE checks every version, not only the latest.</p>
      ${writes && html`<div class="actions"><label class="field inline"><span>Set to</span><select value=${level || (cfg && cfg.compatibilityLevel) || ""} onChange=${(e) => setLevel(e.target.value)}>${LEVELS.map((l) => html`<option value=${l}>${l}</option>`)}</select></label><button class="btn sm" disabled=${!level || (cfg && level === cfg.compatibilityLevel)} onClick=${saveLevel}>Save</button></div>`}
      ${msg && html`<${ErrorNote} error=${msg} />`}
      ${writes && current && !current.length && html`<div class="actions"><button class="btn sm danger" onClick=${() => setModal({ kind: "delete", permanent: true })}>${I.trash}Delete subject permanently</button></div>`}
      ${writes && current && current.length > 0 && html`<div class="actions"><button class="btn sm danger" onClick=${() => setModal({ kind: "delete", permanent: false })}>${I.trash}Delete subject</button></div>`}
      </div>
    </section>
    ${modal && modal.kind === "register" && html`<${RegisterSchema} subject=${name} doc=${doc} onClose=${(done) => { setModal(null); if (done) { refresh(); go(`/schemas/${s}`); } }} />`}
    ${modal && modal.kind === "delete" && html`<${DeleteSchema} subject=${name} version=${modal.version} permanent=${modal.permanent} onClose=${(done) => { setModal(null); if (done) { refresh(); go(modal.version ? `/schemas/${s}` : "/schemas"); } }} />`}`;
}

function SchemaLink({ id }) {
  const [where] = useApi(reg(`/schemas/ids/${id}/versions`));
  const w = where && where[0];
  return w ? html`<a class="chip" href=${`#/schemas/${enc(w.subject)}?v=${w.version}`}>${w.subject} version ${w.version}</a>` : html`<span class="chip">id ${id}</span>`;
}

// Register a version, after the registry's compatibility check passes (its messages shown if not).
function RegisterSchema({ subject, doc, onClose }) {
  const [form, setForm] = useState({ subject: subject || "", type: doc ? doc.schemaType || "AVRO" : "AVRO", schema: doc ? prettySchema(doc) : "", refs: doc && doc.references ? JSON.stringify(doc.references, null, 2) : "" });
  const [check, setCheck] = useState(null);
  const [err, setErr] = useState(null);
  const [busy, setBusy] = useState(false);
  const set = (k) => (e) => { setForm({ ...form, [k]: e.target.value }); setCheck(null); };
  const body = () => {
    const b = { schema: form.schema, schemaType: form.type };
    if (form.refs.trim()) b.references = JSON.parse(form.refs);
    return JSON.stringify(b);
  };
  const compatible = async () => {
    try { return await api(reg(`/compatibility/subjects/${enc(form.subject)}/versions?verbose=true`), { method: "POST", body: body() }); }
    catch (e) { if (/not found/i.test(e.message)) return { is_compatible: true, messages: [], first: true }; throw e; }
  };
  const run = async (register) => {
    setErr(null); setBusy(true);
    try {
      const c = await compatible();
      setCheck(c);
      if (register && c.is_compatible) {
        const r = await api(reg(`/subjects/${enc(form.subject)}/versions`), { method: "POST", body: body() });
        toast(`Registered ${form.subject} with id ${r.id}`);
        onClose(form.subject);
      }
    } catch (e) { setErr(e.message); }
    setBusy(false);
  };
  return html`<${Modal} onClose=${() => onClose(false)}><form class="form wide" onSubmit=${(e) => { e.preventDefault(); run(true); }}>
    <h2>${subject ? `New version of ${subject}` : "Register a schema"}</h2>
    ${!subject && html`<label class="field"><span>Subject</span><input value=${form.subject} onInput=${set("subject")} placeholder="orders-value" required autofocus /></label>`}
    <label class="field"><span>Type</span><select value=${form.type} onChange=${set("type")}>${[["AVRO", "Avro"], ["PROTOBUF", "Protobuf"], ["JSON", "JSON Schema"]].map(([v, l]) => html`<option value=${v}>${l}</option>`)}</select></label>
    <label class="field"><span>Schema</span><textarea class="mono" rows="14" value=${form.schema} onInput=${set("schema")} required></textarea></label>
    <label class="field"><span>References (optional JSON list of name, subject, version)</span><textarea class="mono" rows="3" value=${form.refs} onInput=${set("refs")}></textarea></label>
    ${check && (check.is_compatible ? html`<p class="muted small">${I.check} ${check.first ? "New subject: nothing to check against." : "Compatible with the versions this subject checks against."}</p>` : html`<div class="note"><b>Not compatible</b>${(check.messages || []).map((m) => html`<div class="mono small">${m}</div>`)}</div>`)}
    ${err && html`<${ErrorNote} error=${err} />`}
    <div class="actions end"><button class="btn" type="button" onClick=${() => onClose(false)}>Cancel</button><button class="btn" type="button" disabled=${busy || !form.subject || !form.schema} onClick=${() => run(false)}>Check compatibility</button><button class="btn primary solid" disabled=${busy || !form.subject || !form.schema}>Register</button></div>
  </form><//>`;
}

// Soft delete keeps the ids readable; permanent delete (only after soft) removes them.
function DeleteSchema({ subject, version, permanent, onClose }) {
  const [typed, setTyped] = useState("");
  const [err, setErr] = useState(null);
  const what = version ? `version ${version} of ${subject}` : subject;
  const submit = async (e) => {
    e.preventDefault();
    try {
      await api(reg(`/subjects/${enc(subject)}${version ? `/versions/${version}` : ""}${permanent ? "?permanent=true" : ""}`), { method: "DELETE" });
      toast(`${permanent ? "Permanently deleted" : "Deleted"} ${what}`);
      onClose(true);
    } catch (x) { setErr(x.message); }
  };
  return html`<${Modal} onClose=${onClose}><form class="form" onSubmit=${submit}>
    <h2>${permanent ? "Permanently delete" : "Delete"} ${what}?</h2>
    <p class="muted">${permanent ? "The schema text and its id are removed. Messages written with it can no longer be decoded. This can't be undone." : "Readers can still fetch it by id, and it can be deleted permanently later."}</p>
    ${permanent && html`<label class="field"><span>Type the subject name to confirm</span><input value=${typed} onInput=${(e) => setTyped(e.target.value)} autofocus /></label>`}
    ${err && html`<${ErrorNote} error=${err} />`}
    <div class="actions end"><button class="btn" type="button" onClick=${() => onClose(false)}>Cancel</button><button class="btn danger solid" disabled=${permanent && typed !== subject}>${permanent ? "Delete permanently" : "Delete"}</button></div>
  </form><//>`;
}

// ---- groups ---------------------------------------------------------------------
function Groups() {
  const [data, error, reload] = useApi("/api/groups", 2000);
  useEffect(() => { if (data) for (const g of data.groups) trackGroup(g.group, g.lag, g.committed); }, [data]);
  const [th, sort] = useSort(["lag", -1]);
  const list = data ? sort(data.groups, (g, k) => (k === "name" ? g.group : g[k])) : [];
  const maxLag = Math.max(1, ...list.map((g) => g.lag));
  // One line instead of a strip of counters: "5 groups · all stable · 220k total lag".
  const states = {};
  for (const g of list) { const l = (STATE_LABEL[g.state] || g.state).toLowerCase(); states[l] = (states[l] || 0) + 1; }
  const kinds = Object.entries(states);
  const stateText = kinds.length === 1 ? (list.length === 1 ? kinds[0][0] : `all ${kinds[0][0]}`) : kinds.map(([l, n]) => `${n} ${l}`).join(", ");
  const total = list.reduce((a, g) => a + g.lag, 0);
  return html`
    <section class="panel">
      ${error && html`<${ErrorNote} error=${error} retry=${reload} />`}
      ${!data && !error ? html`<${Skel} rows=${5} cols=${5} />` : data && !data.groups.length ? html`<${Empty} title="No consumer groups yet">Groups appear when a consumer with a group.id joins or commits offsets.<//>` : html`
      <header class="panel-head"><h2>${plural(list.length, "group")}</h2><span class="muted">${stateText} · ${total ? `${compact(total)} messages behind in total` : "nothing behind"}</span></header>
      <div><div class="table-wrap"><table>
        <thead><tr>${th("name", "Group")}${th("state", "State")}${th("members", "Members", "num")}<th class="hide-sm">Topics</th>${th("lag", "Lag", "num")}<th class="hide-sm bar-col"><span class="sr">Lag share</span></th><th>Trend</th></tr></thead>
        <tbody>${list.map((g) => html`<tr key=${g.group} class="link" onClick=${() => go(`/groups/${enc(g.group)}`)}>
          <td><a class="name" href=${`#/groups/${enc(g.group)}`}>${g.group}</a></td>
          <td><${StatePill} s=${g.state} /></td>
          <td class="num">${g.members}</td>
          <td class="hide-sm">${g.topics.length ? g.topics.slice(0, 4).map((t) => html`<span class="chip">${t}</span>`) : html`<span class="muted">none committed</span>`}${g.topics.length > 4 && html`<span class="muted"> +${g.topics.length - 4}</span>`}</td>
          <td class=${`num ${!g.lag ? "zero" : ["warn", "bad"].includes(health(g).tone) ? "lag" : "lagnum"}`}>${int(g.lag)}</td>
          <td class="hide-sm bar-col"><${Meter} value=${g.lag} max=${maxLag} /></td>
          <td><${Trend} h=${health(g)} /></td></tr>`)}</tbody>
      </table></div></div>`}
      ${list.length > 0 && html`<div class="note">Refreshes every 2 seconds. Lag is the newest offset minus the committed offset; the trend compares the last 30 seconds.</div>`}
    </section>`;
}

function Group({ id, info }) {
  const [g, error, reload] = useApi(`/api/groups/${enc(id)}`, 2000);
  const [resetting, setResetting] = useState(false);
  const [forgetting, setForgetting] = useState(false);
  const [deleting, setDeleting] = useState(false);
  const lagHist = useRef([]);
  const snaps = useRef([]);
  if (g && (!lagHist.current.length || lagHist.current[lagHist.current.length - 1].at !== g)) {
    const t = Date.now();
    lagHist.current = lagHist.current.concat({ at: g, t, lag: g.lag }).slice(-90);
    snaps.current = snaps.current.concat({ t, lag: Object.fromEntries(g.offsets.map((o) => [`${o.topic}/${o.partition}`, o.lag])) }).filter((x) => t - x.t <= 31000);
    trackGroup(g.group, g.lag, g.offsets.reduce((a, o) => a + Math.max(0, o.committed), 0));
  }
  const series = useMemo(() => [{ label: "Lag", color: "--sun", get: (x) => x.lag }], []);
  if (error && !g) return html`<section class="panel"><${Empty} title="Can't open this group">${error}. <a href="#/groups">Back to groups</a><//></section>`;
  if (!g) return html`<section class="panel"><${Skel} rows=${6} cols=${5} /></section>`;
  const parts = g.offsets.length, caught = g.offsets.filter((o) => !o.lag).length;
  const h = health({ group: g.group, lag: g.lag, members: g.members.length });
  const eta = !g.lag ? "Caught up" : h.eta ? dur(h.eta) : h.word === "Falling behind" ? "Not at this pace" : h.word === "Measuring speed" ? "Measuring…" : "Not while stalled";
  return html`
    <div class="subhead">
      <div class="badges">${g.members.length === 0 && html`<span class="muted small">No consumers running: offsets can be reset or the group deleted.</span>`}</div>
      <div class="actions">
        <button class="btn" onClick=${() => setResetting(true)}>${I.rewind}Reset offsets</button>
      </div>
    </div>
    ${resetting && html`<${ResetOffsets} g=${g} info=${info} onClose=${(ok) => { setResetting(false); ok && reload(); }} />`}
    ${forgetting && html`<${DeleteOffsets} g=${g} onClose=${(ok) => { setForgetting(false); ok && reload(); }} />`}
    ${deleting && html`<${DeleteGroup} id=${g.group} onClose=${(ok) => { setDeleting(false); ok && go("/groups"); }} />`}
    <${Kpis} label="Group now" items=${[
      { label: "Total lag", n: g.lag, fmt: int, unit: "msgs", dot: g.lag ? "sun" : "ok", info: "lag" },
      { label: "Time to catch up", value: eta, sub: html`<${Trend} h=${{ ...h, eta: null }} />`, dot: h.tone === "idle" ? "idle" : h.tone },
      { label: "Reading", n: (trend(g.group) || {}).rate ?? null, unit: "msg/s", sub: "committed offsets per second" },
      { label: "State", value: html`<${StatePill} s=${g.state} />`, sub: `${plural(g.members.length, "member")}${g.protocol ? `, ${g.protocol} assignor` : ""}` },
      { label: "Partitions caught up", n: caught, fmt: int, unit: `of ${parts}` },
    ]} />
    ${parts > 0 && html`<${Panel} title="Lag by partition" flush actions=${html`<span class="muted">Trend over the last 30 s</span>`}>
      <${LagBars} offsets=${g.offsets} snaps=${snaps.current} />
    <//>`}
    <${Panel} title="Lag over time" actions=${html`<span class="muted">Sampled every 2 s while this page is open</span>`}>
      <${Chart} samples=${lagHist.current} series=${series} windowS=${120} fmt=${compact} height=${160} step=${2000} label="Total consumer lag" />
    <//>
    <${Panel} title="Partitions" flush>
      ${parts ? html`<${OffsetTable} offsets=${g.offsets} />` : html`<${Empty} title="No committed offsets yet">The group has not committed any offsets.<//>`}
    <//>
    <${Panel} title="Members" flush>
      ${g.members.length ? html`<div class="table-wrap"><table>
        <thead><tr><th>Member</th><th class="hide-sm">Client</th><th>Assigned partitions</th></tr></thead>
        <tbody>${g.members.map((m) => html`<tr key=${m.member_id}><td class="mono">${m.member_id}${m.instance_id && html`<span class="badge">static ${m.instance_id}</span>`}</td>
          <td class="hide-sm"><span class="mono">${m.client_id || "–"}</span>${m.host && html`<span class="muted small"> ${m.host.replace(/^\//, "")}</span>`}</td>
          <td>${m.assigned.length ? m.assigned.map((a) => html`<span class="chip">${a.topic} <b>${a.partitions.join(", ")}</b></span>`) : html`<span class="muted">rebalancing or none</span>`}</td></tr>`)}</tbody>
      </table></div>` : html`<${Empty} title="No members">The group keeps its committed offsets until they expire.<//>`}
    <//>
    ${info && info.writes && parts > 0 && html`<${DangerRow} label="Forget a topic" help="Removes the group's committed offsets for one topic and keeps the rest, like kafka-consumer-groups.sh --delete-offsets. Members must not be reading that topic." action="Delete offsets" onClick=${() => setForgetting(true)} />`}
    ${info && info.writes && g.members.length === 0 && html`<${DangerRow} label="Delete this group" help="Removes its committed offsets. If its consumers start again, they begin from their auto.offset.reset setting." action="Delete group" onClick=${() => setDeleting(true)} />`}`;
}

// ---- scheduled ------------------------------------------------------------------
function Schedule({ info }) {
  // The built-in console of a cluster node shows that node's scheduler.
  if (!(builtinNow() || (info && info.internals))) return html`<${VayuFeature} k="schedule" info=${info} big />`;
  return html`<${ScheduleLive} info=${info} />`;
}
function ScheduleLive({ info }) {
  const [data, error, reload] = useApi("/api/schedule", 2000);
  const lv = useLive();
  const s = last() || {};
  const series = useMemo(() => [{ label: "Delivered", color: "--sun", get: (x) => (x.sched ? x.sched.delivered : 0) }], []);
  const pending = data ? data.partitions.reduce((a, p) => a + p.pending, 0) : null;
  const next = data ? data.partitions.map((p) => p.next_due).filter((x) => x != null).sort((a, b) => a - b)[0] : null;
  const rel = (t) => (t - Date.now() < 1000 ? "Now" : `in ${soon(t - Date.now())}`);
  const h_ = data && data.headers;
  const maxP = data ? Math.max(1, ...data.partitions.map((p) => p.pending)) : 1;
  return html`
    <${Kpis} label="Scheduler now" items=${[
      { label: "Waiting", n: pending, fmt: int, unit: "msgs", dot: "sun" },
      { label: "Next delivery", value: next ? rel(next) : "Nothing waiting", sub: next ? time(next) : "" },
      { label: "Delivering", n: s.sched ? s.sched.delivered : null, unit: "msg/s" },
      { label: "Delivered since start", n: data ? data.delivered_total : null, fmt: int, unit: "msgs" },
    ]} />
    ${data && html`<${Panel} title="Upcoming deliveries" actions=${html`<span class="muted">Each bar is a moment; taller = more messages due then</span>`}>
      ${data.upcoming && data.upcoming.length ? html`<${Timeline} upcoming=${data.upcoming} capped=${data.upcoming.length >= 200} />`
        : html`<${Empty} title="Nothing scheduled">Messages produced with a delivery time line up here, soonest on the left.<//>`}
    <//>`}
    ${error && html`<${ErrorNote} error=${error} retry=${reload} />`}
    <${Panel} title="Deliveries" actions=${html`<span class="muted">Moved from ${data ? data.topic : "vayu.schedule"} to their target topic</span>`}>
      <${Chart} samples=${lv.samples} series=${series} windowS=${120} fmt=${compact} height=${160} straight label="Scheduled messages delivered per second" />
    <//>
    <div class="cols-2">
      <${Panel} title="Schedule partitions" flush>
        ${!data ? html`<${Skel} rows=${3} cols=${4} />` : data.partitions.length ? html`<div class="table-wrap"><table>
          <thead><tr><th>Partition</th><th class="num">Waiting</th><th class="hide-sm bar-col"></th><th>Next due</th><th class="num">Log size</th></tr></thead>
          <tbody>${data.partitions.map((p) => html`<tr key=${p.partition}>
            <td><span class="pnum">${p.partition}</span></td><td class="num">${int(p.pending)}${p.more_beyond_index ? "+" : ""}</td>
            <td class="hide-sm bar-col"><${Meter} value=${p.pending} max=${maxP} /></td>
            <td>${p.next_due ? html`${rel(p.next_due)} <span class="muted hide-sm">${time(p.next_due)}</span>` : html`<span class="muted">–</span>`}</td>
            <td class="num">${bytes(p.log_bytes)}</td></tr>`)}</tbody>
        </table></div>
        <div class="note">A + means more records are due beyond the in-memory index; they are read back from the log in time.</div>`
        : html`<${Empty} title="Scheduler is idle">Nothing is waiting. Messages produced with a delivery time show up here.<//>`}
      <//>
      <${Panel} title="Schedule a message">
        <div class="snips">
          <p>Any Kafka client can: produce to <code>${data ? data.topic : "vayu.schedule"}</code> with two headers.</p>
          ${h_ && html`<${Snip} text=${`${h_.target}: orders\n${h_.at}: 2026-12-01T09:30:00Z   (or epoch ms)\n# or instead of ${h_.at}:\n${h_.after}: 60000                 (ms after the record timestamp)`} />`}
          ${info && html`<${Snip} text=${`echo retry-42 | vayu produce orders -b ${info.bootstrap} --deliver-after 60s`} />`}
          ${info && info.writes && html`<p>Or open a topic and use Produce with Deliver later.</p>`}
        </div>
      <//>
    </div>`;
}

// ---- security -------------------------------------------------------------------
const RES = { 2: "Topic", 3: "Group", 4: "Cluster", 5: "Transactional ID" };
const PAT = { 3: "", 4: "prefix " };
const OP = { 2: "All", 3: "Read", 4: "Write", 5: "Create", 6: "Delete", 7: "Alter", 8: "Describe", 9: "Cluster action", 10: "Describe configs", 11: "Alter configs", 12: "Idempotent write" };
// ---- connect --------------------------------------------------------------------
function Connect({ info }) {
  if (!info) return html`<section class="panel"><${Skel} rows=${6} cols=${2} /></section>`;
  const b = info.bootstrap;
  const mcpStdio = JSON.stringify({ mcpServers: { vayu: { command: "vayu", args: ["mcp", "-b", b] } } }, null, 2);
  const card = (title, p, text) => html`<${Panel} title=${title}><div class="snips">${p && html`<p>${p}</p>`}<${Snip} text=${text} /></div><//>`;
  return html`
    <section class="panel bootstrap">
      <div><h2>Bootstrap server</h2><p class="muted">Every Kafka client connects with this one address.</p></div>
      <${Snip} text=${b} />
    </section>
    <div class="cols-2 stretch">
      ${card("Try it from a terminal", null, `echo hello | vayu produce demo -b ${b}\nvayu consume demo -b ${b} --from-beginning`)}
      ${card("Java, Python, Go, Node", "Use your usual Kafka client and set:", `bootstrap.servers=${b}`)}
      ${card("Claude Code", html`Works with any Kafka-compatible cluster. Lets the agent list topics, read messages and check consumer lag. It only reads unless you add <code>--allow-writes</code>.`, `claude mcp add vayu -- vayu mcp -b ${b}`)}
      ${info.internals && card("Prometheus", "The same counters as this page, in Prometheus text format.", `scrape_configs:\n  - job_name: vayu\n    static_configs:\n      - targets: ["${location.host}"]`)}
      ${!info.internals && (info.sasl || info.tls) && card("Client security settings", "This console connects with these settings; your apps need the same (and their own password).", [`security.protocol=${info.sasl ? (info.tls ? "SASL_SSL" : "SASL_PLAINTEXT") : "SSL"}`, info.sasl && `sasl.mechanism=${info.sasl}`, info.sasl && `sasl.username=${info.user || ""}`].filter(Boolean).join("\n"))}
      ${card("Cursor and Claude Desktop", html`Add to <code>.cursor/mcp.json</code> or <code>claude_desktop_config.json</code>.`, mcpStdio)}
      ${info.mcp ? card("MCP over HTTP", "This broker also serves MCP at:", `http://${info.mcp}/mcp`) : info.internals && card("Metrics endpoint", "Scrape or curl it directly.", `curl ${location.origin}/metrics`)}
    </div>
    ${info.kind !== "vayumq" && html`<p class="note">Scheduled messages, change capture and the live durability check are VayuMQ features, so they don't appear for this ${info.kind_label} cluster.</p>`}`;
}

function Snip({ text }) {
  return html`<div class="snip"><pre><code>${text}</code></pre><${Copy} text=${text} icon /></div>`;
}
function Copy({ text, label = "Copy", icon }) {
  const [done, setDone] = useState(false);
  const copy = async (e) => {
    e.stopPropagation();
    try { await navigator.clipboard.writeText(text); setDone(true); toast("Copied to clipboard"); setTimeout(() => setDone(false), 1500); } catch { toast("Copy failed: select the text instead", "bad"); }
  };
  return html`<button class=${`btn sm${icon ? " copy" : ""}`} type="button" onClick=${copy} aria-label=${icon ? "Copy to clipboard" : undefined}>${done ? I.check : I.copy}${icon ? "" : done ? "Copied" : label}</button>`;
}

// ---- write dialogs (only offered with --console-allow-writes) ------------------
function Modal({ onClose, children }) {
  const ref = useRef(null);
  useEffect(() => { ref.current.showModal(); }, []);
  return html`<dialog ref=${ref} onClose=${() => onClose(false)} onClick=${(e) => e.target === ref.current && ref.current.close()}>${children}</dialog>`;
}
function DeleteTopic({ topic, onClose }) {
  const [typed, setTyped] = useState("");
  const [err, setErr] = useState(null);
  const submit = async (e) => {
    e.preventDefault();
    try { await api(`/api/topics/${enc(topic)}`, { method: "DELETE" }); toast(`Topic ${topic} deleted`); onClose(true); } catch (x) { setErr(x.message); }
  };
  return html`<${Modal} onClose=${onClose}><form class="form" onSubmit=${submit}>
    <h2>Delete ${topic}?</h2>
    <p class="muted">All its messages are removed from disk. This can't be undone.</p>
    <label class="field"><span>Type the topic name to confirm</span><input value=${typed} onInput=${(e) => setTyped(e.target.value)} autofocus /></label>
    ${err && html`<${ErrorNote} error=${err} />`}
    <div class="actions end"><button class="btn" type="button" onClick=${() => onClose(false)}>Cancel</button><button class="btn danger solid" disabled=${typed !== topic}>Delete topic</button></div>
  </form><//>`;
}
// Kafka AlterPartitionReassignments for one partition (kafka-reassign-partitions.sh without the JSON).
function MoveReplicas({ topic, p, onClose }) {
  const [d] = useApi("/api/brokers");
  const [order, setOrder] = useState(p.replicas);
  const [err, setErr] = useState(null);
  const [busy, setBusy] = useState(false);
  const ids = d ? d.brokers.map((b) => b.id) : [];
  const toggle = (id) => setOrder(order.includes(id) ? order.filter((x) => x !== id) : [...order, id]);
  const lead = (id) => setOrder([id, ...order.filter((x) => x !== id)]);
  const same = order.join() === p.replicas.join();
  const submit = async (e) => {
    e.preventDefault(); setBusy(true);
    try { await api(`/api/topics/${enc(topic)}/reassign`, { method: "POST", body: JSON.stringify({ partition: p.partition, replicas: order }) }); toast(`Moving ${topic}-${p.partition} to nodes ${order.join(", ")}`); onClose(true); } catch (x) { setErr(x.message); setBusy(false); }
  };
  return html`<${Modal} onClose=${onClose}><form class="form" onSubmit=${submit}>
    <h2>Move partition ${p.partition} of ${topic}</h2>
    <p class="muted">Pick the brokers that should hold its ${p.replicas.length} ${p.replicas.length === 1 ? "copy" : "copies"}. New copies catch up first, then the old ones are removed; producers and consumers keep working. The first broker is the preferred leader.</p>
    <fieldset class="choices"><legend>Now on nodes ${p.replicas.join(", ")}</legend>
      ${ids.map((id) => html`<label class=${`choice${order.includes(id) ? " on" : ""}`}><input type="checkbox" checked=${order.includes(id)} onChange=${() => toggle(id)} /><span><b>Node ${id}${order[0] === id ? " (leader)" : ""}</b><small>${p.replicas.includes(id) ? "has a copy now" : "no copy yet"}</small></span></label>`)}
    </fieldset>
    ${order.length > 1 && html`<label class="field"><span>Preferred leader</span><select value=${order[0]} onChange=${(e) => lead(Number(e.target.value))}>${order.map((id) => html`<option value=${id}>Node ${id}</option>`)}</select></label>`}
    ${order.length !== p.replicas.length && html`<p class="muted">Pick exactly ${p.replicas.length} ${p.replicas.length === 1 ? "broker" : "brokers"}: the replication factor stays the same.</p>`}
    ${err && html`<${ErrorNote} error=${err} />`}
    <div class="actions end"><button class="btn" type="button" onClick=${() => onClose(false)}>Cancel</button><button class="btn primary" disabled=${busy || same || order.length !== p.replicas.length}>Move partition</button></div>
  </form><//>`;
}
// Kafka DeleteRecords: everything below an offset goes; the topic and later messages stay.
function DeleteRecords({ t, onClose }) {
  const [part, setPart] = useState("all");
  const [mode, setMode] = useState("all");
  const [at, setAt] = useState("");
  const [typed, setTyped] = useState("");
  const [err, setErr] = useState(null);
  const [busy, setBusy] = useState(false);
  const one = part === "all" ? null : t.partition_list.find((p) => p.partition === Number(part));
  const scope = one ? [one] : t.partition_list;
  const off = mode === "all" ? -1 : Number(at);
  const bad = mode === "offset" && (!/^\d+$/.test(at) || (one && off > one.end));
  // Messages removed, from the offsets the console last saw (the server has the final word).
  const gone = bad ? 0 : scope.reduce((a, p) => a + Math.max(0, Math.min(off < 0 ? p.end : off, p.end) - p.start), 0);
  const submit = async (e) => {
    e.preventDefault(); setBusy(true);
    try {
      const r = await api(`/api/topics/${enc(t.name)}/delete-records`, { method: "POST", body: JSON.stringify({ partition: one ? one.partition : null, offset: off }) });
      toast(r.partitions.length === 1 ? `Partition ${r.partitions[0].partition} now starts at offset ${int(r.partitions[0].low_watermark)}` : `${plural(r.partitions.length, "partition")} trimmed`);
      onClose(true);
    } catch (x) { setErr(x.message); setBusy(false); }
  };
  return html`<${Modal} onClose=${onClose}><form class="form" onSubmit=${submit}>
    <h2>Delete records from ${t.name}</h2>
    <p class="muted">Messages below the offset are removed for good. The topic, its settings and newer messages stay; consumer groups that were behind continue from the new first offset.</p>
    <label class="field"><span>Partition</span><select value=${part} onChange=${(e) => { setPart(e.target.value); if (e.target.value === "all") setMode("all"); }}>
      <option value="all">All ${t.partitions} partitions</option>
      ${t.partition_list.map((p) => html`<option value=${p.partition}>Partition ${p.partition} (offsets ${int(p.start)} to ${int(p.end)})</option>`)}
    </select></label>
    <fieldset class="choices"><legend>Delete</legend>
      <label class=${`choice${mode === "all" ? " on" : ""}`}><input type="radio" name="del" checked=${mode === "all"} onChange=${() => setMode("all")} /><span><b>Everything so far</b><small>Every message written up to now.</small></span></label>
      <label class=${`choice${mode === "offset" ? " on" : ""}`}><input type="radio" name="del" checked=${mode === "offset"} disabled=${!one} onChange=${() => setMode("offset")} /><span><b>Below an offset</b><small>${one ? "Keep the offset you enter and everything after it." : "Pick one partition first."}</small></span></label>
    </fieldset>
    ${mode === "offset" && one && html`<label class="field"><span>Offset (${int(one.start)} to ${int(one.end)})</span><input inputmode="numeric" value=${at} onInput=${(e) => setAt(e.target.value)} autofocus /></label>`}
    <p>${bad ? html`<span class="muted">Enter an offset up to ${one ? int(one.end) : ""}.</span>` : html`About <b>${int(gone)}</b> ${gone === 1 ? "message" : "messages"} will be deleted.`}</p>
    <label class="field"><span>Type the topic name to confirm</span><input value=${typed} onInput=${(e) => setTyped(e.target.value)} /></label>
    ${err && html`<${ErrorNote} error=${err} />`}
    <div class="actions end"><button class="btn" type="button" onClick=${() => onClose(false)}>Cancel</button><button class="btn danger solid" disabled=${busy || bad || typed !== t.name}>Delete records</button></div>
  </form><//>`;
}
function Produce({ topic, partitions, onClose, info, initial }) {
  const [f, setF] = useState({ key: "", value: "", headers: "", partition: "", later: false, at: "", after: "", tombstone: false, ...initial });
  const [err, setErr] = useState(null);
  const set = (k) => (e) => setF({ ...f, [k]: e.target.type === "checkbox" ? e.target.checked : e.target.value });
  const submit = async (e) => {
    e.preventDefault();
    const body = { value: f.value };
    if (f.tombstone) body.tombstone = true;
    if (f.key) body.key = f.key;
    if (f.partition !== "") body.partition = Number(f.partition);
    const hs = f.headers.split("\n").map((l) => l.trim()).filter(Boolean);
    if (hs.length) body.headers = Object.fromEntries(hs.map((l) => { const i = l.indexOf("="); return i < 0 ? [l, ""] : [l.slice(0, i), l.slice(i + 1)]; }));
    if (f.later) {
      if (f.after) body.deliver_after_ms = Math.round(Number(f.after) * 1000);
      else if (f.at) body.deliver_at = new Date(f.at).toISOString();
      else return setErr("Pick a delivery time or a delay.");
    }
    try {
      const r = await api(`/api/topics/${enc(topic)}/produce`, { method: "POST", body: JSON.stringify(body) });
      toast(r.scheduled ? `Scheduled for ${topic} (${r.topic} offset ${r.offset})` : `Produced to ${topic}, partition ${r.partition}, offset ${r.offset}`);
      onClose(true);
    } catch (x) { setErr(x.message); }
  };
  return html`<${Modal} onClose=${onClose}><form class="form" onSubmit=${submit}>
    <h2>Produce to ${topic}</h2>
    <div class="row">
      <label class="field"><span>Key (optional)</span><input value=${f.key} onInput=${set("key")} /></label>
      <label class="field"><span>Partition</span><select value=${f.partition} onChange=${set("partition")} disabled=${f.later}>
        <option value="">By key, or any</option>${Array.from({ length: Math.min(partitions, 1000) }, (_, i) => html`<option value=${i}>${i}</option>`)}</select></label>
    </div>
    <label class="field"><span>Value</span><textarea value=${f.value} onInput=${set("value")} placeholder='{"hello": "vayu"}' autofocus disabled=${f.tombstone}></textarea>
      ${looksJson(f.value) === false && html`<small class="hint warn">Starts like JSON but doesn't parse. It will be sent as plain text.</small>`}</label>
    <label class="field"><span>Headers, one name=value per line</span><textarea value=${f.headers} onInput=${set("headers")} class="short"></textarea></label>
    <label class="check"><input type="checkbox" checked=${f.tombstone} onChange=${set("tombstone")} /> Send a tombstone (null value: deletes the key on a compacted topic)</label>
    ${((info ? info.internals : builtinNow())) && html`<label class="check"><input type="checkbox" checked=${f.later} onChange=${set("later")} /> Deliver later (scheduled message)</label>`}
    ${f.later && html`<div class="row">
      <label class="field"><span>Deliver at</span><input type="datetime-local" step="1" value=${f.at} onInput=${set("at")} /></label>
      <label class="field"><span>Or after (seconds)</span><input type="number" min="0" value=${f.after} onInput=${set("after")} /></label>
    </div>`}
    ${err && html`<${ErrorNote} error=${err} />`}
    <div class="actions end"><button class="btn" type="button" onClick=${() => onClose(false)}>Cancel</button><button class="btn primary">${f.later ? "Schedule message" : "Produce message"}</button></div>
  </form><//>`;
}

let toastEl, toastTimer;
function toast(text, tone = "ok") {
  const out = (el) => { el.dataset.state = "out"; setTimeout(() => el.remove(), 260); };
  if (toastEl) out(toastEl);
  const el = (toastEl = document.createElement("div"));
  el.className = `toast ${tone}`;
  el.setAttribute("role", "status");
  el.textContent = text;
  document.body.append(el);
  requestAnimationFrame(() => requestAnimationFrame(() => { if (el.dataset.state !== "out") el.dataset.state = "in"; }));
  clearTimeout(toastTimer);
  toastTimer = setTimeout(() => { out(el); if (toastEl === el) toastEl = null; }, 3200);
}

// ---- command palette (Cmd-K / Ctrl-K) ------------------------------------------
function Palette({ onClose }) {
  const ref = useRef(null);
  const [q, setQ] = useState("");
  const [sel, setSel] = useState(0);
  const [items, setItems] = useState(screensFor(null).map(([id, label, path]) => ({ label, kind: "Screen", path, icon: I[id] })));
  useEffect(() => {
    ref.current.showModal();
    Promise.all([api("/api/topics").catch(() => ({ topics: [] })), api("/api/groups").catch(() => ({ groups: [] }))]).then(([t, g]) => {
      setItems((cur) => cur.concat(
        t.topics.map((x) => ({ label: x.name, kind: "Topic", path: `/topics/${enc(x.name)}`, icon: I.topics })),
        t.topics.map((x) => ({ label: `Messages in ${x.name}`, kind: "Browse", path: `/topics/${enc(x.name)}?tab=messages`, icon: I.messages })),
        g.groups.map((x) => ({ label: x.group, kind: "Group", path: `/groups/${enc(x.group)}`, icon: I.groups })),
        clusters.filter((c) => c.id !== currentCluster()).map((c) => ({ label: `Switch to ${c.name}`, kind: c.kind_label || "Cluster", href: clusterHref(c.id, "#/"), icon: I.brokers })),
        [["clusters", "Clusters"], ["display", "Display"], ["safety", "Data safety (masking)"], ["access", "Access and login"]].map(([id, l]) => ({ label: `Settings: ${l}`, kind: "Settings", path: `/settings?tab=${id}`, icon: I.settings })),
        [{ label: "Toggle light and dark theme", kind: "Action", run: toggleTheme, icon: I.sun },
         { label: prefs.motion === "off" ? "Turn live animation on" : "Turn live animation off (saves CPU)", kind: "Action", run: () => setPref("motion", prefs.motion === "off" ? "on" : "off"), icon: I.pause }],
      ));
    });
  }, []);
  const words = q.toLowerCase().split(/\s+/).filter(Boolean);
  const topicsOnly = items.filter((i) => i.kind === "Topic").slice(0, 3);
  const finds = q.trim().length > 1 ? topicsOnly.map((t) => ({ label: `Find "${q.trim()}" in ${t.label}`, kind: "Search messages", path: `/topics/${enc(t.label)}?tab=messages&q=${enc(q.trim())}&from=earliest`, icon: I.search })) : [];
  const shown = items.filter((i) => words.every((w) => (i.label + " " + i.kind).toLowerCase().includes(w))).concat(finds).slice(0, 50);
  const pick = (i) => { if (!i) return; ref.current.close(); i.run ? i.run() : i.href ? location.assign(i.href) : go(i.path); };
  const key = (e) => {
    if (e.key === "ArrowDown") { e.preventDefault(); setSel((s) => Math.min(s + 1, shown.length - 1)); }
    else if (e.key === "ArrowUp") { e.preventDefault(); setSel((s) => Math.max(s - 1, 0)); }
    else if (e.key === "Enter") { e.preventDefault(); pick(shown[sel]); }
  };
  useEffect(() => { const el = ref.current.querySelector('[aria-selected="true"]'); el && el.scrollIntoView({ block: "nearest" }); }, [sel]);
  return html`<dialog class="palette" ref=${ref} onClose=${onClose} onClick=${(e) => e.target === ref.current && ref.current.close()} aria-label="Jump to">
    <div class="pal-in">${I.search}<input value=${q} onInput=${(e) => { setQ(e.target.value); setSel(0); }} onKeyDown=${key} placeholder="Jump to a topic, group, cluster or setting, or search messages" aria-label="Search" role="combobox" aria-controls="pal-list" aria-expanded="true" aria-activedescendant=${`pal-${sel}`} autofocus /></div>
    <ul id="pal-list" role="listbox">${shown.map((i, n) => html`<li id=${`pal-${n}`} role="option" aria-selected=${n === sel} onMouseMove=${() => setSel(n)} onClick=${() => pick(i)}>${i.icon}<span class="trunc">${i.label}</span><span class="kind">${i.kind}</span></li>`)}
      ${!shown.length && html`<li class="muted none">Nothing matches "${q}"</li>`}</ul>
    <div class="hint"><span><kbd>↑</kbd><kbd>↓</kbd> move</span><span><kbd>Enter</kbd> open</span><span><kbd>Esc</kbd> close</span></div>
  </dialog>`;
}

// ---- shell ----------------------------------------------------------------------
const mac = /Mac|iPhone|iPad/.test(navigator.platform || navigator.userAgent);
// Where "Enterprise" links point (SSO, roles, audit log, support). Hidden in the enterprise build.
const ENT_URL = "https://vayumq.com/enterprise/";
const TALK = [
  ["Discord", "https://discord.gg/brnpkXtCba"],
  ["Slack", "https://join.slack.com/t/vayumqworkspace/shared_invite/zt-4jw9li3o0-tWbfVRhmNfl6SwMQkuZ8jw"],
  ["Ko-fi", "https://ko-fi.com/vayumq"],
];
const community = () => features.edition !== "enterprise";
const Brand = () => html`<a class="brand" href="#/" aria-label="VayuMQ overview"><img src="/logo.svg" alt="" width="30" height="28" /><span>Vayu<b>MQ</b></span></a>`;
function App() {
  const { parts, query } = useRoute();
  const [info] = useApi(clusters.length ? "/api/overview" : null, 10000);
  const [palette, setPalette] = useState(false);
  const [menu, setMenu] = useState(false);
  const [, setTheme] = useState(0);
  const lv = useLive();
  const nav = useRef(null);
  useSlide(nav, "y");
  if (info && !info._at) info._at = Date.now();
  useEffect(() => {
    const onKey = (e) => {
      if ((e.metaKey || e.ctrlKey) && e.key.toLowerCase() === "k") { e.preventDefault(); setPalette((p) => !p); }
      else if (e.key === "/" && !/INPUT|TEXTAREA|SELECT/.test(document.activeElement.tagName)) {
        const el = document.querySelector("[data-slash]");
        if (el) { e.preventDefault(); el.focus(); }
      }
    };
    addEventListener("keydown", onKey);
    const t = () => setTheme((n) => n + 1);
    addEventListener("themechange", t);
    return () => { removeEventListener("keydown", onKey); removeEventListener("themechange", t); };
  }, []);
  useEffect(() => setMenu(false), [parts.join("/"), query.tab]);
  const screen = parts[0] || "overview";
  let title = SCREENS.find((s) => s[0] === screen)?.[1] || "Not found", crumb = null, body;
  if (screen === "overview") body = html`<${Overview} info=${info} />`;
  else if (screen === "topics" && parts[1]) { crumb = ["Topics", "#/topics"]; title = parts[1]; body = html`<${Topic} name=${parts[1]} info=${info} query=${query} key=${parts[1]} />`; }
  else if (screen === "topics") body = html`<${Topics} info=${info} query=${query} />`;
  else if (screen === "messages") body = html`<${Messages} query=${query} info=${info} />`;
  else if (screen === "groups" && parts[1]) { crumb = ["Consumer groups", "#/groups"]; title = parts[1]; body = html`<${Group} id=${parts[1]} info=${info} key=${parts[1]} />`; }
  else if (screen === "brokers") body = html`<${Brokers} info=${info} query=${query} />`;
  else if (screen === "schemas" && parts[1]) { crumb = ["Schemas", "#/schemas"]; title = parts[1]; body = html`<${Subject} name=${parts[1]} info=${info} query=${query} key=${parts[1]} />`; }
  else if (screen === "schemas") body = html`<${Schemas} info=${info} query=${query} />`;
  else if (screen === "settings") body = html`<${SettingsPage} query=${query} />`;
  else if (screen === "groups") body = html`<${Groups} />`;
  else if (screen === "schedule") body = html`<${Schedule} info=${info} />`;
  else if (screen === "security") body = html`<${Security} info=${info} />`;
  else if (screen === "connect") body = html`<${Connect} info=${info} />`;
  else body = html`<section class="panel"><${Empty} title="No such page"><a href="#/">Go to the overview</a><//></section>`;
  if (!clusters.length && screen !== "settings") { title = "Welcome"; body = html`<${FirstCluster} />`; }
  const lede = !clusters.length && screen !== "settings" ? null : LEDE[parts[1] && (screen === "topics" || screen === "groups") ? screen.slice(0, -1) : parts[1] && screen === "schemas" ? "subject" : screen];
  useEffect(() => { document.title = `${title} · ${info && info.name && !info.internals ? info.name + " · " : ""}VayuMQ`; }, [title, info && info.name]);
  const dark = effectiveTheme() === "dark";
  const user = session.user;
  const now = last() || { in: [0], out: [0] }, flowing = now.in[0] + now.out[0] > 0;
  return html`<div class=${`shell${menu ? " menu-open" : ""}`}>
    <nav class="rail" aria-label="Main" id="rail">
      <div class="rail-top"><${Brand} /><button class="icon-btn only-sm" onClick=${() => setMenu(false)} aria-label="Close menu">${I.close}</button></div>
      <div class="nav" ref=${nav}>${screensFor(info).map(([id, label, path]) => html`${(id === "security" || id === "settings") && html`<hr />`}<a href=${"#" + path} aria-current=${screen === id ? "page" : undefined}>${I[id]}<span>${label}</span></a>`)}
        ${(features.nav || []).map((n) => html`<a href=${n.path} aria-current=${screen === n.id ? "page" : undefined}>${I.bolt}<span>${n.label}</span></a>`)}<i class="ind" aria-hidden="true"></i></div>
      <div class="rail-foot">
        <div class="node">
          <span class=${`pulse${!clusters.length ? " idle" : lv.connected ? "" : " off"}`} aria-hidden="true"></span>
          <div><b>${!clusters.length ? "No cluster yet" : !lv.connected ? "Reconnecting" : flowing ? `Live · ${compact(now.in[0] + now.out[0])} msg/s` : "Live · idle"}</b><span class="mono">${info ? info.bootstrap : clusters.length ? "…" : "add one in Settings"}</span></div>
        </div>
        ${community() && html`<a class="ent-link" href=${ENT_URL} target="_blank" rel="noopener" title="Single sign-on, roles, audit log and support for teams">Enterprise: SSO, roles, support</a>`}
        ${community() && html`<p class="talk">${TALK.map(([n, u], i) => html`${i ? " · " : ""}<a href=${u} target="_blank" rel="noopener">${n}</a>`)}</p>`}
        <span class="ver">${info ? (info.internals ? `v${info.version}, up ${dur(info.uptime_s + (Date.now() - info._at) / 1000)}` : `${info.kind_label}, ${plural(info.brokers, "broker")}`) : ""}</span>
        <span class="ver">© 2026 Cubiconix Technologies Private Limited</span>
      </div>
    </nav>
    <div class="scrim" onClick=${() => setMenu(false)}></div>
    <main class="main">
      <header class="top">
        <button class="icon-btn only-sm" onClick=${() => setMenu(true)} aria-label="Open menu" aria-controls="rail" aria-expanded=${menu}>${I.menu}</button>
        <div class="title">
          ${crumb && html`<a class="crumb" href=${crumb[1]}>${crumb[0]}</a>`}
          <h1>${title}</h1>
        </div>
        <${ClusterSwitch} info=${info} />
        <span class=${`mode${info && info.writes ? " rw" : ""}`} title=${info && info.writes ? "This console may change this cluster" : info && info.internals ? "Start with --console-allow-writes to create topics or produce" : "Allow changes for this cluster in Settings → Clusters"}>${info ? (info.writes ? "Changes allowed" : "View only") : ""}</span>
        <button class="jump" onClick=${() => setPalette(true)} aria-label="Jump to (Ctrl K)">${I.search}<span>Jump to</span><kbd>${mac ? "⌘K" : "Ctrl K"}</kbd></button>
        <button class="icon-btn" onClick=${toggleTheme} aria-label=${dark ? "Switch to light theme" : "Switch to dark theme"} title="Toggle theme">${dark ? I.sun : I.moon}</button>
        ${user && html`<div class="who"><span class="avatar" title=${`Signed in as ${user}`}>${user.slice(0, 1).toUpperCase()}</span><span class="hide-sm">${user}</span>
          <button class="icon-btn" onClick=${() => api("/api/logout", { method: "POST", body: "{}" }).finally(() => location.reload())} aria-label="Sign out" title="Sign out">${I.logout}</button></div>`}
      </header>
      <div class="content" key=${screen + "/" + (parts[1] || "")}>${lede && html`<p class="lede">${lede}</p>`}${body}</div>
    </main>
    ${palette && html`<${Palette} onClose=${() => setPalette(false)} />`}
  </div>`;
}

// Login (when the broker has SASL users): same user store as Kafka clients.
function Login({ methods = [] }) {
  const [err, setErr] = useState(null);
  const [busy, setBusy] = useState(false);
  const submit = async (e) => {
    e.preventDefault();
    const f = new FormData(e.target);
    setErr(null); setBusy(true);
    try { await api("/api/login", { method: "POST", body: JSON.stringify({ username: f.get("username"), password: f.get("password") }) }); location.reload(); }
    catch (x) { setErr(x.message); setBusy(false); }
  };
  return html`<main class="login-page">
    <form class="login" onSubmit=${submit}>
      <img src="/logo.svg" alt="" width="64" height="59" />
      <h1>Sign in to VayuMQ</h1>
      <p class="muted">${session.edition === "enterprise" || methods.length ? "Sign in with your console account." : "Use your console user and password (for the built-in console: the same as your Kafka clients)."}</p>
      <label class="field"><span>User</span><input name="username" autocomplete="username" required autofocus /></label>
      <label class="field"><span>Password</span><input name="password" type="password" autocomplete="current-password" required /></label>
      ${err && html`<${ErrorNote} error=${err === "wrong user name or password" ? "Wrong user name or password." : err} />`}
      <button class="btn primary lg" type="submit" disabled=${busy}>${busy ? "Signing in" : "Sign in"}</button>
      ${methods.map((m) => html`<a class="btn lg" href=${m.url}>${m.label}</a>`)}
      <p class="fine">${location.host}</p>
    </form>
  </main>`;
}

// ---- security (ACL viewer and editor) ---------------------------------------------
function Security({ info }) {
  const [d, error, reload] = useApi("/api/security", 10000);
  const [adding, setAdding] = useState(false);
  const [removing, setRemoving] = useState(null);
  if (error && !d) return html`<section class="panel">${error.includes("ACL") || error.includes("AUTHORIZATION") ? html`<${Empty} title="Your user can't view security settings">Viewing users and ACLs needs Describe on the cluster, as with Kafka's DescribeAcls.<//>` : html`<${ErrorNote} error=${error} retry=${reload} />`}</section>`;
  if (!d) return html`<section class="panel"><${Skel} rows=${5} cols=${4} /></section>`;
  const b = info ? info.bootstrap : "localhost:9092";
  const writes = info && info.writes && d.authorizer;
  // One sentence about where security stands, instead of a strip of counters.
  const users = d.users.length, rules = d.authorizer ? `ACLs are enforced (${plural(d.acl_total, "rule")}; when no rule matches: ${d.allow_if_no_acl ? "allow" : "deny"})` : "ACLs are not enforced, so every user may do anything";
  const sentence = d.remote
    ? `The console signs in as ${d.connected_as || "anonymous"}${d.mechanisms.length ? ` with SASL ${d.mechanisms[0]}` : ", without SASL"} over a ${d.tls ? "TLS-encrypted" : "plain, unencrypted"} connection. ${d.authorizer ? `ACLs are enforced: ${plural(d.acl_total, "rule")}.` : d.acl_error ? `ACLs could not be read: ${d.acl_error}.` : "This cluster has no authorizer, so ACLs are not enforced."}`
    : `${users ? `Clients sign in with SASL (${d.mechanisms.length ? d.mechanisms.join(", ") : "SCRAM"}), ${plural(users, "user")}.` : "There are no users yet, so clients connect without a password."} ${rules}. Console login is ${d.login_required ? "required" : "off"}.`;
  const tone = d.authorizer && (d.remote || users) ? "ok" : "warn";
  // A broker with neither users nor ACLs: one panel that says so and how to turn both on.
  if (!d.remote && !users && !d.authorizer) return html`<${Panel} title="Security is off">
    <div class="snips"><p>Any client that can reach this broker may read, write and delete every topic, and the console needs no login. Turn on passwords and access rules in two steps:</p>
      <p><b>1.</b> Add a user, with the broker stopped:</p><${Snip} text=${"vayu user add admin --data-dir ./data"} />
      <p><b>2.</b> Start with a SASL listener and ACLs enforced (admin bypasses the rules):</p><${Snip} text=${"vayu start --data-dir ./data --listen SASL_PLAINTEXT://0.0.0.0:9092 \\\n  --authorizer --super-users User:admin --console"} /></div>
  <//>`;
  return html`
    <section class=${`status ${tone}`} aria-label="Security status"><span class="status-ic" aria-hidden="true">${tone === "ok" ? I.check : I.alert}</span><p>${sentence}</p></section>
    <div class="cols-2">
      <${Panel} title="Users" flush actions=${html`<span class="muted">${plural(d.users.length, "user")}</span>`}>
        ${d.users.length ? html`<div class="table-wrap"><table>
          <thead><tr><th>User</th><th>Credentials</th><th class="hide-sm">Role</th></tr></thead>
          <tbody>${d.users.map((u) => html`<tr key=${u.name}><td><span class="avatar" aria-hidden="true">${u.name.slice(0, 1).toUpperCase()}</span><b>${u.name}</b></td>
            <td>${u.mechanisms.map((m) => html`<span class="chip" title=${`${m.iterations} iterations`}>${m.mechanism}</span>`)}</td>
            <td class="hide-sm">${d.super_users.includes(`User:${u.name}`) ? html`<span class="badge sun">super user</span>` : html`<span class="muted">by ACLs</span>`}</td></tr>`)}</tbody>
        </table></div>` : d.remote ? html`<${Empty} title="No SCRAM users listed">The cluster lists users through DescribeUserScramCredentials. It returned none, or doesn't offer that API.<//>`
          : html`<${Empty} title="No users yet">Add a user with the broker stopped, then start it with a SASL listener. The console asks for a login once a user exists.
          <${Snip} text=${`vayu user add alice --data-dir ./data\nvayu start --listen SASL_PLAINTEXT://0.0.0.0:9092 --console 127.0.0.1:9080`} /><//>`}
      <//>
      <${Panel} title=${html`Access control`} flush actions=${html`${d.authorizer && html`<span class="muted">${plural(d.acl_total, "rule")}</span>`}${writes && html`<button class="btn sm primary" onClick=${() => setAdding(true)}>${I.plus}Add ACL</button>`}`}>
        ${!d.authorizer ? html`<${Empty} title="ACLs are not enforced">${d.remote ? "This cluster has no authorizer, so every client may do anything. Turn one on in the cluster's own settings to limit users." : "Start the broker with an authorizer to limit what each user may read, write or create. Bindings use the Kafka admin API, so kafka-acls.sh works too."}<//>`
          : d.acls.length ? html`<div class="table-wrap"><table>
          <thead><tr><th>Who</th><th>May</th><th>On</th><th class="hide-sm">From host</th>${writes && html`<th><span class="sr">Remove</span></th>`}</tr></thead>
          <tbody>${d.acls.map((a, i) => html`<tr key=${i}><td class="mono">${a.principal}</td>
            <td><span class=${`pill ${a.permission === 3 ? "ok" : "bad"}`}><i></i>${a.permission === 3 ? "Allow" : "Deny"}</span> ${OP[a.operation] || a.operation}</td>
            <td><span class="muted">${RES[a.resource_type] || a.resource_type} </span>${a.pattern === 4 ? html`<span class="muted">starting with </span>` : ""}<b>${a.name === "*" ? "any" : a.name}</b></td>
            <td class="hide-sm mono muted">${a.host === "*" ? "any" : a.host}</td>
            ${writes && html`<td class="num"><button class="icon-btn sm" onClick=${() => setRemoving(a)} aria-label=${`Remove this ACL for ${a.principal}`} title="Remove">${I.trash}</button></td>`}</tr>`)}</tbody>
        </table></div>` : html`<${Empty} title="No ACL bindings">${d.remote ? "With an authorizer and no bindings, only super users can do anything." : d.allow_if_no_acl ? "Everything is allowed until a binding matches." : "Only super users can do anything until you add bindings."}
          ${!d.remote && html`<${Snip} text=${`vayu acl add --allow-principal User:alice --operation Read --topic orders -b ${b}`} />`}<//>`}
      <//>
    </div>
    ${d.super_users.length > 0 && html`<div class="note">Super users: ${d.super_users.join(", ")}</div>`}
    ${adding && html`<${AclDialog} onClose=${(ok) => { setAdding(false); ok && reload(); }} />`}
    ${removing && html`<${Confirm} title="Remove this ACL?" danger action="Remove ACL" body=${`${aclSentence(removing)}. Clients relying on it lose that access at once.`}
      run=${() => api("/api/acls/delete", { method: "POST", body: JSON.stringify(removing) }).then(() => toast("ACL removed"))} onClose=${(ok) => { setRemoving(null); ok && reload(); }} />`}`;
}
const aclSentence = (a) => `${a.permission === 3 ? "Allow" : "Deny"} ${a.principal} to ${(OP[a.operation] || "do anything").toLowerCase()} ${a.resource_type === 4 ? "the cluster" : `${(RES[a.resource_type] || "").toLowerCase()} ${a.pattern === 4 ? `names starting with "${a.name}"` : a.name === "*" ? "(any)" : `"${a.name}"`}`} from ${a.host === "*" ? "any host" : a.host}`;
function AclDialog({ onClose }) {
  const [f, setF] = useState({ principal: "User:", resource_type: 2, name: "", pattern: 3, operation: 3, permission: 3, host: "*" });
  const [err, setErr] = useState(null);
  const set = (k, num) => (e) => setF({ ...f, [k]: num ? Number(e.target.value) : e.target.value });
  const submit = async (e) => {
    e.preventDefault();
    try { await api("/api/acls", { method: "POST", body: JSON.stringify(f) }); toast("ACL added"); onClose(true); } catch (x) { setErr(x.message); }
  };
  return html`<${Modal} onClose=${onClose}><form class="form" onSubmit=${submit}>
    <h2>Add an ACL</h2>
    <p class="muted">A rule that lets (or stops) one user doing one thing on a topic, group or the cluster.</p>
    <label class="field"><span>User</span><input required value=${f.principal} onInput=${set("principal")} placeholder="User:alice" autofocus /><small class="hint">Kafka principal: User: followed by the SASL user name (User:* means everyone).</small></label>
    <div class="row">
      <label class="field"><span>Permission</span><select value=${f.permission} onChange=${set("permission", 1)}><option value="3">Allow</option><option value="2">Deny</option></select></label>
      <label class="field"><span>Operation</span><select value=${f.operation} onChange=${set("operation", 1)}>${Object.entries(OP).map(([k, v]) => html`<option value=${k}>${v}</option>`)}</select></label>
    </div>
    <div class="row">
      <label class="field"><span>On</span><select value=${f.resource_type} onChange=${set("resource_type", 1)}>${Object.entries(RES).map(([k, v]) => html`<option value=${k}>${v}</option>`)}</select></label>
      ${f.resource_type !== 4 && html`<label class="field"><span>Name match</span><select value=${f.pattern} onChange=${set("pattern", 1)}><option value="3">Exactly</option><option value="4">Starts with</option></select></label>`}
    </div>
    ${f.resource_type !== 4 && html`<label class="field"><span>${RES[f.resource_type]} name</span><input required value=${f.name} onInput=${set("name")} placeholder=${f.pattern === 4 ? "orders." : "orders (or * for all)"} /></label>`}
    <label class="field"><span>From host</span><input value=${f.host} onInput=${set("host")} /><small class="hint">* means any host. Kafka matches the client's IP address exactly.</small></label>
    <p class="sentence">${aclSentence({ ...f, name: f.resource_type === 4 ? "kafka-cluster" : f.name || "…" })}.</p>
    ${err && html`<${ErrorNote} error=${err} />`}
    <div class="actions end"><button class="btn" type="button" onClick=${() => onClose(false)}>Cancel</button><button class="btn primary">Add ACL</button></div>
  </form><//>`;
}
function Confirm({ title, body, action, danger, run, onClose, typed }) {
  const [err, setErr] = useState(null);
  const [busy, setBusy] = useState(false);
  const [txt, setTxt] = useState("");
  const submit = async (e) => {
    e.preventDefault(); setBusy(true);
    try { await run(); onClose(true); } catch (x) { setErr(x.message); setBusy(false); }
  };
  return html`<${Modal} onClose=${onClose}><form class="form" onSubmit=${submit}>
    <h2>${title}</h2><p class="muted">${body}</p>
    ${typed && html`<label class="field"><span>Type ${typed} to confirm</span><input value=${txt} onInput=${(e) => setTxt(e.target.value)} autofocus /></label>`}
    ${err && html`<${ErrorNote} error=${err} />`}
    <div class="actions end"><button class="btn" type="button" onClick=${() => onClose(false)}>Cancel</button><button class=${`btn ${danger ? "danger solid" : "primary"}`} disabled=${busy || (typed && txt !== typed)}>${action}</button></div>
  </form><//>`;
}

// ---- topics: create (with plain-language retention), partitions, config editing -----
const KEEP = [["86400000", "1 day"], ["604800000", "7 days"], ["2592000000", "30 days"], ["-1", "Forever"]];
function CreateTopic({ onClose, info }) {
  const internals = (info ? info.internals : builtinNow());
  const [f, setF] = useState({ name: "", partitions: "3", rf: "", keep: "", policy: "delete" });
  const [err, setErr] = useState(null);
  const set = (k) => (e) => setF({ ...f, [k]: e.target.value });
  const submit = async (e) => {
    e.preventDefault();
    const body = { name: f.name, partitions: Number(f.partitions), configs: {} };
    if (f.rf) body.replication_factor = Number(f.rf);
    if (f.keep) body.configs["retention.ms"] = f.keep;
    if (f.policy !== "delete") body.configs["cleanup.policy"] = f.policy;
    try { await api("/api/topics", { method: "POST", body: JSON.stringify(body) }); toast(`Topic ${f.name} created`); onClose(true); } catch (x) { setErr(x.message); }
  };
  return html`<${Modal} onClose=${onClose}><form class="form" onSubmit=${submit}>
    <h2>Create topic</h2>
    <label class="field"><span>Name</span><input required pattern="[a-zA-Z0-9._\\-]{1,249}" value=${f.name} onInput=${set("name")} autofocus placeholder="orders" /><small class="hint">Letters, digits, dots, dashes and underscores.</small></label>
    <div class="row">
      <label class="field"><span>Partitions</span><input type="number" min="1" max="10000" value=${f.partitions} onInput=${set("partitions")} /></label>
      ${!internals && html`<label class="field"><span>Copies (replication)<${Info} k="isr" /></span><input type="number" min="1" max="10" value=${f.rf} onInput=${set("rf")} placeholder="cluster default" /></label>`}
    </div>
    <div class="row">
      <label class="field"><span>Keep messages for</span><select value=${f.keep} onChange=${set("keep")}><option value="">Cluster default</option>${KEEP.map(([v, l]) => html`<option value=${v}>${l}</option>`)}</select></label>
      <label class="field"><span>Old messages<${Info} k="compaction" /></span><select value=${f.policy} onChange=${set("policy")}><option value="delete">Deleted when too old</option><option value="compact">Latest per key kept</option><option value="compact,delete">Both</option></select></label>
    </div>
    ${err && html`<${ErrorNote} error=${err} />`}
    <div class="actions end"><button class="btn" type="button" onClick=${() => onClose(false)}>Cancel</button><button class="btn primary">Create topic</button></div>
  </form><//>`;
}
function AddPartitions({ t, onClose }) {
  const [n, setN] = useState(String(t.partitions + 1));
  const [err, setErr] = useState(null);
  const submit = async (e) => {
    e.preventDefault();
    try { await api(`/api/topics/${enc(t.name)}/partitions`, { method: "POST", body: JSON.stringify({ count: Number(n) }) }); toast(`${t.name} now has ${n} partitions`); onClose(true); } catch (x) { setErr(x.message); }
  };
  return html`<${Modal} onClose=${onClose}><form class="form" onSubmit=${submit}>
    <h2>Add partitions to ${t.name}</h2>
    <p class="muted">More partitions let more consumers read in parallel. You can't remove partitions later, and messages with a key may land on a different partition from now on, so per-key order restarts.</p>
    <label class="field"><span>New partition count (now ${t.partitions})</span><input type="number" min=${t.partitions + 1} max="10000" value=${n} onInput=${(e) => setN(e.target.value)} autofocus /></label>
    ${err && html`<${ErrorNote} error=${err} />`}
    <div class="actions end"><button class="btn" type="button" onClick=${() => onClose(false)}>Cancel</button><button class="btn primary" disabled=${Number(n) <= t.partitions}>Add ${Math.max(0, Number(n) - t.partitions) || ""} partitions</button></div>
  </form><//>`;
}
// Mirrors the server's check (console/ops.rs validate_config) for instant feedback.
function checkConfig(name, v) {
  v = String(v).trim();
  const int = (min) => (/^-?\d+$/.test(v) ? (Number(v) >= min ? null : `Must be at least ${min}`) : "Must be a whole number");
  if (name === "cleanup.policy") return v.split(",").every((p) => ["delete", "compact"].includes(p.trim())) ? null : "delete, compact or compact,delete";
  if (/^(local\.)?retention\.(ms|bytes)$/.test(name)) return int(-2);
  if (name === "min.cleanable.dirty.ratio") return v !== "" && Number(v) >= 0 && Number(v) <= 1 ? null : "A number from 0 to 1, for example 0.5";
  if (name === "min.insync.replicas") return int(1);
  if (name === "message.timestamp.type") return ["CreateTime", "LogAppendTime"].includes(v) ? null : "CreateTime or LogAppendTime";
  if (name === "compression.type") return ["producer", "uncompressed", "gzip", "snappy", "lz4", "zstd"].includes(v) ? null : "producer, uncompressed, gzip, snappy, lz4 or zstd";
  if (/\.(ms|bytes)$/.test(name)) return int(0);
  return null;
}
// -1 and Long.MAX_VALUE mean "no limit"; the words say it, the raw number only adds noise.
const sentinel = (v) => v === "-1" || Number(v) >= 9.2e18;
const firstSentence = (d) => (d ? d.split(/(?<=\.)\s/)[0].replace(/<[^>]+>/g, "") : "");
function ConfigTab({ t, info, reload }) {
  const [q, setQ] = useState("");
  const [editing, setEditing] = useState(null);
  const [all, setAll] = useState(false);
  const cfg = Object.fromEntries(t.configs.map((c) => [c.name, c]));
  const writes = info && info.writes;
  const known = new Set(CONFIG_GROUPS.flatMap((g) => g[1]));
  const match = (c) => !q || (c.name + " " + (CONFIG_HELP[c.name] || c.doc || "")).toLowerCase().includes(q.toLowerCase());
  const others = t.configs.filter((c) => !known.has(c.name) && match(c));
  const row = (c) => html`<div key=${c.name}>
    <dt><code>${c.name}</code><span>${CONFIG_HELP[c.name] || firstSentence(c.doc)}</span></dt>
    <dd><b>${c.sensitive ? "hidden" : c.value == null ? "not set" : configHuman(c.name, c.value)}</b>${c.value != null && configHuman(c.name, c.value) !== c.value && c.value.length < 16 && !sentinel(c.value) && html`<code class="raw">${c.value}</code>`}
      ${!c.default && html`<span class="badge sun" title=${c.source ? `Set by: ${c.source}` : ""}>set on topic</span>`}
      ${writes && !c.read_only && html`<button class="icon-btn sm" onClick=${() => setEditing(c)} aria-label=${`Change ${c.name}`} title="Change">${I.edit}</button>`}</dd>
  </div>`;
  return html`
    <div class="toolbar flat">
      <label class="search"><span class="sr">Find a setting</span>${I.search}<input type="search" value=${q} onInput=${(e) => setQ(e.target.value)} placeholder="Find a setting: retention, compaction, size…" data-slash /><kbd>/</kbd></label>
      <span class="grow"></span>
      <span class="muted small">${writes ? "Settings marked \"set on topic\" override the cluster default." : "View only: allow changes to edit settings."}</span>
    </div>
    <div class="cols-2">${CONFIG_GROUPS.map(([title, keys]) => {
      const rows = keys.filter((k) => cfg[k] && match(cfg[k]));
      return rows.length > 0 && html`<${Panel} title=${html`${title}${CFG_INFO[title] && html`<${Info} k=${CFG_INFO[title]} />`}`} flush><dl class="cfg">${rows.map((k) => row(cfg[k]))}</dl><//>`;
    })}</div>
    ${others.length > 0 && html`<${Panel} title="All other settings" flush actions=${html`<span class="muted">${plural(others.length, "setting")}</span>`}>
      <dl class="cfg">${(all || q ? others : others.slice(0, 12)).map(row)}</dl>
      ${!q && others.length > 12 && html`<div class="note"><button class="btn sm" onClick=${() => setAll(!all)}>${all ? "Show fewer" : `Show all ${others.length}`}</button></div>`}
    <//>`}
    ${editing && html`<${EditConfig} topic=${t.name} c=${editing} onClose=${(ok) => { setEditing(null); ok && reload(); }} />`}`;
}
function EditConfig({ topic, c, onClose }) {
  const [v, setV] = useState(c.value || "");
  const [err, setErr] = useState(null);
  const problem = checkConfig(c.name, v);
  const save = async (body, msg) => {
    try { await api(`/api/topics/${enc(topic)}/configs`, { method: "POST", body: JSON.stringify(body) }); toast(msg); onClose(true); } catch (x) { setErr(x.message); }
  };
  const human = !problem && v !== "" ? configHuman(c.name, v) : null;
  return html`<${Modal} onClose=${onClose}><form class="form" onSubmit=${(e) => { e.preventDefault(); save({ set: { [c.name]: v } }, `${c.name} changed`); }}>
    <h2>Change <code>${c.name}</code></h2>
    <p class="muted">${CONFIG_HELP[c.name] || firstSentence(c.doc) || "A topic setting, checked by the cluster when you save."}</p>
    ${c.doc && CONFIG_HELP[c.name] && html`<details class="doc"><summary>Full description</summary><p>${c.doc.replace(/<[^>]+>/g, "")}</p></details>`}
    <label class="field"><span>New value</span>${c.name === "cleanup.policy" ? html`<select value=${v} onChange=${(e) => setV(e.target.value)}><option value="delete">delete: drop old segments</option><option value="compact">compact: keep the latest per key</option><option value="compact,delete">compact,delete: both</option></select>`
      : html`<input value=${v} onInput=${(e) => setV(e.target.value)} autofocus aria-invalid=${!!problem} />`}
      ${problem ? html`<small class="hint warn">${problem}</small>` : human && human !== v ? html`<small class="hint">= ${human}</small>` : null}</label>
    ${/\.ms$/.test(c.name) && html`<div class="presets">${[["3600000", "1 hour"], ["86400000", "1 day"], ["604800000", "7 days"], ["2592000000", "30 days"], ...(c.name.startsWith("retention") ? [["-1", "forever"]] : [])].map(([x, l]) => html`<button type="button" class="chip" onClick=${() => setV(x)}>${l}</button>`)}</div>`}
    ${err && html`<${ErrorNote} error=${err} />`}
    <div class="actions end">
      ${!c.default && html`<button class="btn" type="button" onClick=${() => save({ delete: [c.name] }, `${c.name} back to the default`)}>Use the default</button>`}
      <span class="grow"></span>
      <button class="btn" type="button" onClick=${() => onClose(false)}>Cancel</button><button class="btn primary" disabled=${!!problem || v === c.value}>Save</button></div>
  </form><//>`;
}

// ---- groups: offset reset with a dry-run preview, delete -------------------------
function ResetOffsets({ g, info, onClose }) {
  const topics = [...new Set(g.offsets.map((o) => o.topic))];
  const [f, setF] = useState({ topic: topics.length === 1 ? topics[0] : "", partitions: "", to: "earliest", offset: "0", by: "-100", at: toLocal(Date.now() - 3600e3) });
  const [plan, setPlan] = useState(null);
  const [err, setErr] = useState(null);
  const [busy, setBusy] = useState(false);
  const set = (k) => (e) => { setF({ ...f, [k]: e.target.value }); setPlan(null); };
  const body = () => {
    const b = { to: f.to };
    if (f.topic) b.topic = f.topic;
    if (f.topic && f.partitions.trim()) b.partitions = f.partitions.split(/[\s,]+/).filter(Boolean).map(Number);
    if (f.to === "offset") b.offset = Number(f.offset);
    if (f.to === "shift") b.by = Number(f.by);
    if (f.to === "time") b.at = new Date(f.at).getTime();
    return JSON.stringify(b);
  };
  const preview = async () => {
    setBusy(true); setErr(null);
    try { setPlan(await api(`/api/groups/${enc(g.group)}/reset/preview`, { method: "POST", body: body() })); } catch (x) { setErr(x.message); setPlan(null); }
    setBusy(false);
  };
  const apply = async () => {
    setBusy(true); setErr(null);
    try { const r = await api(`/api/groups/${enc(g.group)}/reset`, { method: "POST", body: body() }); toast(`Offsets of ${g.group} reset on ${plural(r.rows.length, "partition")}`); onClose(true); } catch (x) { setErr(x.message); setBusy(false); }
  };
  useEffect(() => { preview(); }, []);
  const active = g.state !== "Empty" && g.state !== "Dead";
  const moved = plan ? plan.rows.reduce((a, r) => a + (r.moves || 0), 0) : 0;
  const lagAfter = plan ? plan.rows.reduce((a, r) => a + r.lag_after, 0) : 0;
  return html`<${Modal} onClose=${onClose}><div class="form wide">
    <h2>Reset offsets of ${g.group}</h2>
    <p class="muted">Choose where this group resumes reading. Nothing changes until you apply; the table shows exactly what would. Works like <code>kafka-consumer-groups.sh --reset-offsets</code>.</p>
    ${active && html`<div class="err warnbox" role="alert">${I.alert}<span>The group is <b>${STATE_LABEL[g.state] || g.state}</b> with ${plural(g.members.length, "consumer")} running. Kafka only moves offsets of a stopped group: stop its consumers, then apply. You can still preview.</span></div>`}
    <div class="row">
      <label class="field"><span>Topic</span><select value=${f.topic} onChange=${set("topic")}><option value="">Every topic it has read (${topics.length})</option>${topics.map((t) => html`<option value=${t}>${t}</option>`)}</select></label>
      ${f.topic && html`<label class="field"><span>Partitions</span><input value=${f.partitions} onInput=${set("partitions")} placeholder="All partitions (or e.g. 0, 2)" /></label>`}
    </div>
    <fieldset class="choices"><legend>Move to</legend>
      ${[["earliest", "The oldest message", "Re-read everything still stored."], ["latest", "The newest message", "Skip everything waiting; read only new messages."], ["time", "A date and time", "The first message at or after it."], ["offset", "A specific offset", "Same offset on every partition (kept within what's stored)."], ["shift", "Back or forward by", "Move each partition's position by a number of messages."]].map(([v, l, h]) => html`
        <label class=${`choice${f.to === v ? " on" : ""}`}><input type="radio" name="to" value=${v} checked=${f.to === v} onChange=${set("to")} /><span><b>${l}</b><small>${h}</small></span></label>`)}
    </fieldset>
    ${f.to === "time" && html`<label class="field"><span>Date and time</span><input type="datetime-local" step="1" value=${f.at} onInput=${set("at")} /></label>`}
    ${f.to === "offset" && html`<label class="field"><span>Offset</span><input inputmode="numeric" value=${f.offset} onInput=${set("offset")} /></label>`}
    ${f.to === "shift" && html`<label class="field"><span>Messages (negative goes back)</span><input inputmode="numeric" value=${f.by} onInput=${set("by")} /></label>`}
    <div class="actions"><button class="btn" type="button" onClick=${preview} disabled=${busy}>${busy && !plan ? "Working…" : "Preview"}</button>
      ${plan && html`<span class="muted small">${plural(plan.rows.length, "partition")}; ${moved < 0 ? `${compact(-moved)} messages will be read again` : moved > 0 ? `${compact(moved)} messages skipped` : "no change"}; lag after: ${compact(lagAfter)}</span>`}</div>
    ${plan && html`<div class="table-wrap plan"><table>
      <thead><tr><th>Topic</th><th class="num">Partition</th><th class="num">Now at</th><th class="num">Moves to</th><th class="num">Change</th><th class="num hide-sm">Lag after</th></tr></thead>
      <tbody>${plan.rows.map((r) => html`<tr key=${r.topic + r.partition}><td>${r.topic}</td><td class="num"><span class="pnum">${r.partition}</span></td>
        <td class="num muted">${r.current == null ? "none" : int(r.current)}</td><td class="num"><b>${int(r.target)}</b></td>
        <td class=${`num ${r.moves < 0 ? "lag" : r.moves ? "" : "zero"}`}>${r.moves < 0 ? `re-reads ${int(-r.moves)}` : r.moves > 0 ? `+${int(r.moves)} skipped` : "no change"}</td><td class="num hide-sm">${int(r.lag_after)}</td></tr>`)}</tbody>
    </table></div>`}
    ${err && html`<${ErrorNote} error=${err} />`}
    <div class="actions end"><button class="btn" type="button" onClick=${() => onClose(false)}>Cancel</button>
      ${info && info.writes ? html`<button class="btn primary" onClick=${apply} disabled=${!plan || busy || active}>Apply to ${plan ? plural(plan.rows.length, "partition") : "partitions"}</button>`
        : html`<span class="muted small">Preview only: this cluster is view only in the console.</span>`}</div>
  </div><//>`;
}
function DeleteOffsets({ g, onClose }) {
  const topics = [...new Set(g.offsets.map((o) => o.topic))].sort();
  const [topic, setTopic] = useState(topics[0] || "");
  const [err, setErr] = useState(null);
  const [busy, setBusy] = useState(false);
  const reading = g.members.some((m) => m.assigned.some((a) => a.topic === topic));
  const n = g.offsets.filter((o) => o.topic === topic).length;
  const submit = async (e) => {
    e.preventDefault(); setBusy(true);
    try { await api(`/api/groups/${enc(g.group)}/offsets/delete`, { method: "POST", body: JSON.stringify({ topic }) }); toast(`${g.group} no longer has offsets on ${topic}`); onClose(true); } catch (x) { setErr(x.message); setBusy(false); }
  };
  return html`<${Modal} onClose=${onClose}><form class="form" onSubmit=${submit}>
    <h2>Delete offsets of ${g.group}</h2>
    <p class="muted">The group forgets where it was in this topic. If it reads the topic again, it starts from its auto.offset.reset setting. Its offsets on other topics stay.</p>
    <label class="field"><span>Topic</span><select value=${topic} onChange=${(e) => setTopic(e.target.value)} autofocus>${topics.map((t) => html`<option value=${t}>${t}</option>`)}</select></label>
    ${reading ? html`<div class="err warnbox" role="alert">${I.alert}<span>A member of the group is reading <b>${topic}</b> right now. Kafka refuses to delete offsets of a topic the group still reads: stop those consumers first.</span></div>`
      : html`<p>Committed offsets on ${plural(n, "partition")} will be deleted.</p>`}
    ${err && html`<${ErrorNote} error=${err} />`}
    <div class="actions end"><button class="btn" type="button" onClick=${() => onClose(false)}>Cancel</button><button class="btn danger solid" disabled=${busy || !topic}>Delete offsets</button></div>
  </form><//>`;
}
function DeleteGroup({ id, onClose }) {
  return html`<${Confirm} title=${`Delete group ${id}?`} danger action="Delete group" typed=${id} body="Its committed offsets are removed. If its consumers start again they begin from their auto.offset.reset setting."
    run=${() => api(`/api/groups/${enc(id)}`, { method: "DELETE" }).then(() => toast(`Group ${id} deleted`))} onClose=${onClose} />`;
}

// ---- brokers ------------------------------------------------------------------------
function Brokers({ info, query }) {
  const [d, error, reload] = useApi("/api/brokers", 10000);
  const sel = query.broker;
  if (error && !d) return html`<section class="panel"><${ErrorNote} error=${error} retry=${reload} /></section>`;
  if (!d) return html`<section class="panel"><${Skel} rows=${4} cols=${6} /></section>`;
  const maxL = Math.max(1, ...d.brokers.map((b) => b.leaders));
  return html`
    <${Kpis} label="Cluster" items=${[
      { label: "Brokers", n: d.brokers.length, fmt: int, sub: d.kind_label },
      { label: "Controller", value: `node ${d.controller}`, sub: "coordinates the cluster" },
      { label: "Partitions", n: d.partitions, fmt: int },
      { label: "Under-replicated", n: d.under_replicated, fmt: int, dot: d.under_replicated ? "warn" : "ok", info: "isr" },
      { label: "Offline", n: d.offline, fmt: int, dot: d.offline ? "bad" : "ok", sub: "partitions with no leader" },
    ]} />
    <section class="panel">
      <div class="table-wrap"><table>
        <thead><tr><th>Broker</th><th>Address</th><th class="hide-sm">Rack</th><th class="num">Leads</th><th class="hide-sm bar-col"><span class="sr">Share</span></th><th class="num hide-sm">Replicas</th><th class="num">Data</th><th class="hide-sm">Disk</th><th>Status</th></tr></thead>
        <tbody>${d.brokers.map((b) => html`<tr key=${b.id} class=${`link${String(b.id) === sel ? " open" : ""}`} onClick=${() => go(`/brokers?broker=${b.id}`)}>
          <td><a class="name" href=${`#/brokers?broker=${b.id}`} aria-label=${`Settings of broker ${b.id}`}><span class="pnum">${b.id}</span></a>${b.controller && html`<span class="badge sun">controller</span>`}</td>
          <td class="mono">${b.host}:${b.port}</td><td class="hide-sm muted">${b.rack || "–"}</td>
          <td class="num">${int(b.leaders)}</td><td class="hide-sm bar-col"><${Meter} value=${b.leaders} max=${maxL} tone="ink" /></td>
          <td class="num hide-sm">${int(b.replicas)}</td><td class="num">${bytes(b.bytes)}</td>
          <td class="hide-sm">${b.disk_total ? html`<${Meter} value=${b.disk_total - b.disk_usable} max=${b.disk_total} tone=${b.disk_usable / b.disk_total < 0.1 ? "sun" : "ok"} label=${`${Math.round((1 - b.disk_usable / b.disk_total) * 100)}% used`} /><span class="muted small"> ${bytes(b.disk_usable)} free</span>` : html`<span class="muted">–</span>`}</td>
          <td>${b.maintenance && html`<span class="pill warn">Maintenance</span>`}${b.fenced ? html`<span class="pill warn"><i></i>Fenced</span>` : html`<span class="pill ok"><i></i>Online</span>`}</td></tr>`)}</tbody>
      </table></div>
      <div class="note">Select a broker to see its settings.${info && info.internals ? " A single VayuMQ node leads every partition." : ""}</div>
    </section>
    <${Moves} info=${info} />
    ${sel != null && html`<${BrokerConfigs} id=${sel} key=${sel} />`}
    <${Diagnostics} />`;
}
// Partitions being moved between brokers (by the console, vayu cluster remove-node or kafka-reassign-partitions.sh).
function Moves({ info }) {
  const [d, , reload] = useApi("/api/reassignments", 3000);
  if (!d || !d.moves.length) return null;
  const cancel = (m) => api(`/api/topics/${enc(m.topic)}/reassign`, { method: "POST", body: JSON.stringify({ partition: m.partition, replicas: null }) })
    .then(() => { toast(`Move of ${m.topic}-${m.partition} cancelled`); reload(); }, (x) => toast(x.message, "bad"));
  return html`<${Panel} title="Partitions being moved" flush actions=${html`<span class="muted">${plural(d.moves.length, "partition")}</span>`}>
    <div class="table-wrap"><table>
      <thead><tr><th>Topic</th><th>Partition</th><th>Replicas</th><th>Adding</th><th>Removing</th>${info && info.writes && html`<th><span class="sr">Cancel</span></th>`}</tr></thead>
      <tbody>${d.moves.map((m) => html`<tr key=${m.topic + m.partition}><td><a class="name" href=${`#/topics/${enc(m.topic)}`}>${m.topic}</a></td><td><span class="pnum">${m.partition}</span></td>
        <td class="mono">${m.replicas.join(", ")}</td><td class="mono">${m.adding.join(", ") || "–"}</td><td class="mono">${m.removing.join(", ") || "–"}</td>
        ${info && info.writes && html`<td class="num"><button class="btn sm" onClick=${() => cancel(m)}>Cancel</button></td>`}</tr>`)}</tbody>
    </table></div>
  <//>`;
}
// One JSON file describing the cluster, for a bug report or a support ticket.
function Diagnostics() {
  const [busy, setBusy] = useState(false);
  const download = async () => {
    setBusy(true);
    try {
      const d = await api("/api/bundle");
      const a = document.createElement("a");
      a.href = URL.createObjectURL(new Blob([JSON.stringify(d, null, 2)], { type: "application/json" }));
      a.download = `vayumq-diagnostics-${d.cluster}-${new Date(d.generated_ms).toISOString().slice(0, 19).replace(/[:T]/g, "-")}.json`;
      a.click();
      URL.revokeObjectURL(a.href);
      toast("Diagnostics bundle downloaded");
    } catch (x) { toast(`Bundle failed: ${x.message}`, "bad"); }
    setBusy(false);
  };
  return html`<section class="panel"><${SetRow} label="Diagnostics bundle" help=${html`One JSON file with brokers, topics, configs, consumer groups, lag and ACLs. No messages and no passwords. Attach it to a GitHub issue${community() ? html`, or to a ticket if you have <a href=${ENT_URL} target="_blank" rel="noopener">VayuMQ support</a>` : ""}.`}>
    <button class="btn" onClick=${download} disabled=${busy}>${I.download}${busy ? "Collecting…" : "Download"}</button><//></section>`;
}
function BrokerConfigs({ id }) {
  const [d, error] = useApi(`/api/brokers/${enc(id)}/configs`);
  const [q, setQ] = useState("");
  const [changed, setChanged] = useState(true);
  if (error) return html`<section class="panel"><${ErrorNote} error=${error} /></section>`;
  if (!d) return html`<section class="panel"><${Skel} rows=${6} cols=${3} /></section>`;
  const rows = d.configs.slice().sort((a, b) => a.name.localeCompare(b.name)).filter((c) => (!changed || !c.default || c.source !== "default") && (!q || c.name.includes(q.toLowerCase()) || (c.doc || "").toLowerCase().includes(q.toLowerCase())));
  return html`<${Panel} title=${`Settings of broker ${id}`} flush actions=${html`<span class="muted">${plural(rows.length, "setting")}</span>`}>
    <div class="toolbar">
      <label class="search"><span class="sr">Find a setting</span>${I.search}<input type="search" value=${q} onInput=${(e) => setQ(e.target.value)} placeholder="Find a setting" /></label>
      <label class="check"><input type="checkbox" checked=${changed} onChange=${(e) => setChanged(e.target.checked)} /> Only settings changed from the built-in default</label>
    </div>
    <dl class="cfg">${rows.slice(0, 300).map((c) => html`<div key=${c.name} title=${c.read_only ? "Read-only while the broker runs: change it in the broker's config file and restart" : ""}>
      <dt><code>${c.name}</code><span>${CONFIG_HELP[c.name] || firstSentence(c.doc)}</span></dt>
      <dd><b>${c.sensitive ? "hidden" : c.value == null ? "not set" : configHuman(c.name, c.value)}</b>${c.source !== "default" && html`<span class="badge">${c.source}</span>`}</dd></div>`)}</dl>
    ${rows.length > 300 && html`<div class="note">Showing 300 of ${rows.length}; narrow the search.</div>`}
  <//>`;
}

// ---- VayuMQ-only features: honest cards instead of empty panels ----------------------
function VayuFeature({ k, info, big }) {
  const [title, text] = VAYU[k];
  return html`<section class=${`panel vf${big ? " big" : ""}`}><div class="panel-body">
    <h2>${title}</h2><p>${text}</p>
    ${info && info.kind === "vayumq" ? html`<p class="muted">This cluster runs VayuMQ, so the feature works here. The live view is in its built-in console: <code>vayu start --console</code>.</p>`
      : html`<p class="muted">You're looking at ${info ? info.kind_label : "another"} cluster through the Kafka protocol, which has nothing to show here. Switch to a VayuMQ cluster to use it.</p>`}
    ${k === "schedule" && html`<${Snip} text=${"# Produce to vayu.schedule with two headers\nvayu-target: orders\nvayu-deliver-at: 2026-12-01T09:30:00Z"} />`}
  </div></section>`;
}
function ClusterHealth({ info, connected }) {
  const row = (ok, label, value, icon) => html`<li><span class=${`hi ${ok === true ? "ok" : ok === false ? "bad" : ""}`}>${icon || (ok === false ? I.alert : I.check)}</span><span>${label}</span><b>${value}</b></li>`;
  return html`<ul class="health">
    ${row(info.offline === 0, "Partitions online", info.offline ? `${int(info.offline)} offline` : `${int(info.partitions)} of ${int(info.partitions)}`)}
    ${row(info.under_replicated === 0, html`Replicas in sync<${Info} k="isr" />`, info.under_replicated ? `${int(info.under_replicated)} behind` : "All")}
    ${row(true, html`Brokers`, `${int(info.brokers)}, controller ${info.controller}`, I.brokers)}
    ${row(connected, "Live sampling", connected ? "Every 3 s" : "Reconnecting")}
    ${row(null, "Connection", `${info.tls ? "TLS" : "Plain"}${info.sasl ? `, SASL ${info.sasl}` : ""}`, I.security)}
    ${row(null, "Cluster ID", html`<span class="mono trunc" title=${info.cluster_id}>${info.cluster_id || "–"}</span>`, I.connect)}
    ${row(null, "Runs", info.kind_label, I.bolt)}
  </ul>`;
}

// ---- cluster switcher ---------------------------------------------------------------
const currentCluster = () => CLUSTER || (clusters[0] && clusters[0].id);
// Before /api/overview answers: the built-in broker is the only cluster with VayuMQ internals.
const builtinNow = () => currentCluster() === "local";
const KindTag = ({ c }) => (c && c.kind ? html`<span class=${`kind k-${c.kind}`}>${c.kind_label}</span>` : null);
function ClusterSwitch({ info }) {
  const ref = useRef(null);
  const cur = clusters.find((c) => c.id === currentCluster());
  if (!clusters.length) return null;
  const close = () => ref.current && ref.current.removeAttribute("open");
  useEffect(() => {
    const out = (e) => ref.current && !ref.current.contains(e.target) && close();
    const esc = (e) => e.key === "Escape" && close();
    addEventListener("pointerdown", out); addEventListener("keydown", esc);
    return () => { removeEventListener("pointerdown", out); removeEventListener("keydown", esc); };
  }, []);
  const screen = (location.hash.match(/^#\/[a-z]*/) || ["#/"])[0];
  return html`<details class="cl-sw" ref=${ref}>
    <summary aria-label=${`Cluster: ${cur ? cur.name : ""}. Switch cluster`}><span class=${`dot ${cur && cur.status === "error" ? "bad" : "ok"}`}></span><span class="trunc">${cur ? cur.name : "Cluster"}</span><${KindTag} c=${cur || (info && { kind: info.kind, kind_label: info.kind_label })} />${I.chev}</summary>
    <div class="cl-menu" role="menu">
      ${clusters.map((c) => html`<a role="menuitem" href=${clusterHref(c.id, screen)} aria-current=${c.id === currentCluster() ? "true" : undefined}>
        <span class=${`dot ${c.status === "error" ? "bad" : "ok"}`}></span><span class="cl-n"><b class="trunc">${c.name}</b><span class="mono muted trunc">${c.status === "error" ? c.error : c.bootstrap}</span></span><${KindTag} c=${c} /></a>`)}
      <a role="menuitem" class="cl-manage" href="#/settings" onClick=${close}>${I.settings}Manage clusters</a>
    </div>
  </details>`;
}
function FirstCluster() {
  return html`<section class="panel first"><div class="panel-body">
    ${CLOUD}
    <h2>Connect your first cluster</h2>
    <p>This console works with any Kafka-compatible cluster: Apache Kafka, Redpanda or VayuMQ. Give it an address; it only uses the Kafka protocol, and it stays view only until you allow changes.</p>
    <div class="actions"><a class="btn primary lg" href="#/settings?tab=clusters&add=1">${I.plus}Add a cluster</a></div>
    <p class="muted small">Or start it with one: <code>vayu console -b prod=kafka1:9092</code></p>
  </div></section>`;
}

// ---- settings ----------------------------------------------------------------------
function SettingsPage({ query }) {
  const tab = query.tab || "clusters";
  const [s, error, reload] = useApi("/api/settings");
  return html`
    <${Tabs} base="/settings" value=${tab} tabs=${[["clusters", "Clusters", s ? s.clusters.length + (s.builtin ? 1 : 0) : null], ["display", "Display"], ["safety", "Data safety", s && s.masks.length ? s.masks.length : null], ["access", "Access"]]} />
    <div class="pane" key=${tab}>
      ${error && html`<${ErrorNote} error=${error} retry=${reload} />`}
      ${tab === "clusters" && (s ? html`<${ClusterSettings} s=${s} reload=${reload} adding=${query.add === "1"} />` : html`<section class="panel"><${Skel} rows=${3} cols=${4} /></section>`)}
      ${tab === "display" && html`<${DisplaySettings} />`}
      ${tab === "safety" && (s ? html`<${SafetySettings} s=${s} reload=${reload} />` : html`<section class="panel"><${Skel} rows=${3} cols=${3} /></section>`)}
      ${tab === "access" && html`<${AccessSettings} s=${s} />`}
    </div>`;
}
// One setting: label, one-line explanation, control.
// A destructive action, kept at the bottom of its page rather than next to everyday buttons.
const DangerRow = ({ label, help, action, onClick }) => html`<section class="panel"><${SetRow} label=${label} help=${help}><button class="btn danger" onClick=${onClick}>${action}</button><//></section>`;
const SetRow = ({ label, help, children, id }) => html`<div class="set-row"><div class="set-l"><b id=${id}>${label}</b><p class="muted">${help}</p></div><div class="set-c">${children}</div></div>`;
function ClusterSettings({ s, reload, adding }) {
  const [edit, setEdit] = useState(adding ? {} : null);
  const [removing, setRemoving] = useState(null);
  const sec = (c) => [c.tls && "TLS", c.sasl_mechanism && `SASL ${c.sasl_mechanism}${c.username ? ` as ${c.username}` : ""}`].filter(Boolean).join(", ") || "Plain, no login";
  const done = (ok) => { setEdit(null); if (ok) { reload(); refreshClusters(); } };
  return html`
    <${Panel} title="Clusters" flush actions=${s.can_edit && html`<button class="btn sm primary" onClick=${() => setEdit({})}>${I.plus}Add cluster</button>`}>
      <div class="table-wrap"><table class="clusters">
        <thead><tr><th>Name</th><th>Bootstrap servers</th><th class="hide-sm">Connection</th><th>Changes</th><th><span class="sr">Actions</span></th></tr></thead>
        <tbody>
          ${s.builtin && html`<tr><td><b>This broker</b> <span class="kind k-vayumq">VayuMQ</span></td><td class="mono">built in</td><td class="hide-sm muted">in-process</td><td><span class="muted">set with <code>--console-allow-writes</code></span></td><td><div class="row-actions"><a class="btn sm" href=${clusterHref("local", "#/")}>Open</a></div></td></tr>`}
          ${s.clusters.map((c) => html`<tr key=${c.id}>
            <td><b>${c.name}</b>${c.source === "command line" && html`<span class="badge" title="From --bootstrap; change it on the command line">command line</span>`}</td>
            <td class="mono trunc">${c.bootstrap}</td><td class="hide-sm">${sec(c)}</td>
            <td>${c.writes ? html`<span class="pill warn"><i></i>Changes allowed</span>` : html`<span class="pill idle"><i></i>View only</span>`}</td>
            <td><div class="row-actions"><a class="btn sm" href=${clusterHref(c.id, "#/")}>Open</a>
              ${s.can_edit && c.source !== "command line" && html`<button class="icon-btn sm" onClick=${() => setEdit(c)} aria-label=${`Edit ${c.name}`} title="Edit">${I.edit}</button><button class="icon-btn sm" onClick=${() => setRemoving(c)} aria-label=${`Remove ${c.name}`} title="Remove">${I.trash}</button>`}</div></td></tr>`)}
        </tbody>
      </table></div>
      ${!s.clusters.length && !s.builtin && html`<${Empty} title="No clusters yet">Add one with its bootstrap address. The console only talks the Kafka protocol to it.<//>`}
      <div class="note">Saved in <code>${s.path}</code>, a file only your user can read (mode 600). Passwords stay in that file and are never sent to the browser.</div>
    <//>
    ${edit && html`<${ClusterForm} c=${edit} onClose=${done} />`}
    ${removing && html`<${Confirm} title=${`Remove ${removing.name}?`} action="Remove" danger body="The console forgets this cluster and its saved password. The cluster itself is not touched."
      run=${() => api(`/api/settings/clusters/${enc(removing.id)}`, { method: "DELETE" }).then(() => toast(`${removing.name} removed`))} onClose=${(ok) => { setRemoving(null); if (ok) { reload(); refreshClusters(); } }} />`}`;
}
async function refreshClusters() { clusters = await api("/api/clusters").then((c) => c.clusters).catch(() => clusters); dispatchEvent(new Event("prefs")); }
function ClusterForm({ c, onClose }) {
  const isNew = !c.id;
  const [f, setF] = useState({ name: c.name || "", bootstrap: c.bootstrap || "", tls: !!c.tls, ca: c.ca || "", sasl_mechanism: c.sasl_mechanism || "", username: c.username || "", password: "", password_env: c.password_env || "", writes: !!c.writes });
  const [test, setTest] = useState(null);
  const [err, setErr] = useState(null);
  const [busy, setBusy] = useState(false);
  const set = (k) => (e) => { setF({ ...f, [k]: e.target.type === "checkbox" ? e.target.checked : e.target.value }); setTest(null); };
  const payload = () => JSON.stringify({ ...f, id: c.id, sasl_mechanism: f.sasl_mechanism || null, ca: f.tls ? f.ca : "" });
  const runTest = async () => {
    setBusy(true); setTest({ busy: true });
    try { setTest(await api("/api/settings/test", { method: "POST", body: payload() })); } catch (x) { setTest({ ok: false, error: x.message }); }
    setBusy(false);
  };
  const save = async (e) => {
    e.preventDefault(); setErr(null);
    try { const r = await api("/api/settings/clusters", { method: "POST", body: payload() }); toast(`${r.cluster.name} saved`); onClose(true); } catch (x) { setErr(x.message); }
  };
  return html`<${Modal} onClose=${onClose}><form class="form wide" onSubmit=${save}>
    <h2>${isNew ? "Add a cluster" : `Edit ${c.name}`}</h2>
    <label class="field"><span>Name</span><input required value=${f.name} onInput=${set("name")} placeholder="Production (Mumbai)" autofocus /><small class="hint">What you'll see in the cluster switcher.</small></label>
    <label class="field"><span>Bootstrap servers</span><input required value=${f.bootstrap} onInput=${set("bootstrap")} placeholder="kafka1.internal:9092, kafka2.internal:9092" class="mono" /><small class="hint">One or more host:port, comma-separated. Any broker of the cluster will do; the console finds the rest.</small></label>
    <label class="check"><input type="checkbox" checked=${f.tls} onChange=${set("tls")} /> Use TLS (encrypted connection)</label>
    ${f.tls && html`<label class="field"><span>CA certificate file (PEM) on this server</span><input required value=${f.ca} onInput=${set("ca")} placeholder="/etc/kafka/ca.pem" class="mono" /><small class="hint">The certificate authority that signed the brokers' certificates.</small></label>`}
    <label class="field"><span>Login (SASL)</span><select value=${f.sasl_mechanism} onChange=${set("sasl_mechanism")}><option value="">None</option><option value="SCRAM-SHA-512">SCRAM-SHA-512 (recommended)</option><option value="SCRAM-SHA-256">SCRAM-SHA-256</option><option value="PLAIN">PLAIN (use with TLS)</option></select><small class="hint">How the console proves who it is. The cluster's ACLs then apply to this user.</small></label>
    ${f.sasl_mechanism && html`<div class="row">
      <label class="field"><span>User name</span><input required value=${f.username} onInput=${set("username")} autocomplete="off" /></label>
      <label class="field"><span>Password</span><input type="password" value=${f.password} onInput=${set("password")} autocomplete="new-password" placeholder=${c.has_password ? "saved (leave empty to keep)" : ""} /></label>
    </div>
    <label class="field"><span>Or read the password from an environment variable</span><input value=${f.password_env} onInput=${set("password_env")} placeholder="PROD_KAFKA_PASSWORD" class="mono" /><small class="hint">Keeps the password out of the settings file. The variable is read on this server.</small></label>
    ${f.sasl_mechanism === "PLAIN" && !f.tls && html`<small class="hint warn">PLAIN without TLS sends the password readable on the network.</small>`}`}
    <label class="check switch"><input type="checkbox" role="switch" checked=${f.writes} onChange=${set("writes")} /><span><b>Allow changes from the console</b><small>Off: view only. On: create and delete topics, send messages, change settings, reset offsets and edit ACLs.</small></span></label>
    ${test && html`<div class=${`test ${test.busy ? "" : test.ok ? "ok" : "bad"}`} role="status">${test.busy ? "Connecting…" : test.ok ? html`${I.check}<span>Connected to <b>${test.kind_label}</b>: ${plural(test.brokers, "broker")}, ${plural(test.topics, "topic")}, answered in ${test.ms} ms.</span>` : html`${I.alert}<span>${test.hint ? html`<b>${test.hint}</b> <span class="mono small">${test.error}</span>` : html`<b>${test.error}</b>`}</span>`}</div>`}
    ${err && html`<${ErrorNote} error=${err} />`}
    <div class="actions end"><button class="btn" type="button" onClick=${runTest} disabled=${busy || !f.bootstrap}>Test connection</button><span class="grow"></span>
      <button class="btn" type="button" onClick=${() => onClose(false)}>Cancel</button><button class="btn primary">${isNew ? "Add cluster" : "Save"}</button></div>
  </form><//>`;
}
function DisplaySettings() {
  const [, force] = useState(0);
  useEffect(() => { const f = () => force((n) => n + 1); addEventListener("prefs", f); return () => removeEventListener("prefs", f); }, []);
  const seg = (k, label, options) => html`<${Seg} label=${label} value=${prefs[k]} set=${(v) => setPref(k, v)} options=${options} />`;
  const sample = Date.now();
  return html`<${Panel} title="Display" flush actions=${html`<span class="muted small">Saved in this browser only</span>`}>
    <${SetRow} label="Theme" help="Light or dark, or follow your computer's setting.">${seg("theme", "Theme", [["system", "System"], ["light", "Light"], ["dark", "Dark"]])}<//>
    <${SetRow} label="Live animation" help="Turn off to save battery and CPU: charts stop scrolling between updates and the data-flow dots stop.">${seg("motion", "Live animation", [["on", "On"], ["off", "Off"]])}<//>
    <${SetRow} label="Refresh rate" help="How often lists and numbers reload. Slow is easier on big clusters and slow links.">${seg("refresh", "Refresh rate", [["fast", "Fast"], ["normal", "Normal"], ["slow", "Slow"]])}<//>
    <${SetRow} label="Numbers" help=${`Short or full, for example ${shortNum(1234567)} or ${int(1234567)}.`}>${seg("numbers", "Numbers", [["short", "Short"], ["full", "Full"]])}<//>
    <${SetRow} label="Time zone" help=${`Times in messages and charts. Now: ${time(sample)}.`}>${seg("tz", "Time zone", [["local", "This computer"], ["utc", "UTC"]])}<//>
  <//>`;
}
const PRESETS = [
  ["Card numbers", { pattern: "\\b(?:\\d[ -]?){13,19}\\b" }],
  ["Email addresses", { pattern: "[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\\.[A-Za-z]{2,}" }],
  ["Indian phone numbers", { pattern: "(?:\\+91[ -]?)?\\b[6-9]\\d{9}\\b" }],
  ["Aadhaar numbers", { pattern: "\\b\\d{4}[ -]?\\d{4}[ -]?\\d{4}\\b" }],
  ["PAN numbers", { pattern: "\\b[A-Z]{5}\\d{4}[A-Z]\\b" }],
  ["UPI IDs", { pattern: "\\b[\\w.-]+@ok[a-z]+\\b" }],
];
function SafetySettings({ s, reload }) {
  const [rules, setRules] = useState(s.masks.length ? s.masks.map((m) => ({ kind: m.field ? "field" : "pattern", value: m.field || m.pattern, topic: m.topic })) : []);
  const [sample, setSample] = useState('{"order": "ord-7", "email": "asha@example.in", "card": {"number": "4111 1111 1111 1111"}, "phone": "+91 98765 43210"}');
  const [tryTopic, setTryTopic] = useState("orders");
  const [out, setOut] = useState(null);
  const [err, setErr] = useState(null);
  const body = () => ({ masks: rules.filter((r) => r.value.trim()).map((r) => ({ [r.kind]: r.value.trim(), topic: r.topic || "" })) });
  useEffect(() => {
    const t = setTimeout(() => api("/api/settings/masks/preview", { method: "POST", body: JSON.stringify({ ...body(), sample, topic: tryTopic }) }).then((r) => { setOut(r.masked); setErr(null); }, (e) => setErr(e.message)), 250);
    return () => clearTimeout(t);
  }, [JSON.stringify(rules), sample, tryTopic]);
  const upd = (i, k) => (e) => setRules(rules.map((r, j) => (j === i ? { ...r, [k]: e.target.value } : r)));
  const save = async () => {
    try { await api("/api/settings/masks", { method: "POST", body: JSON.stringify(body()) }); toast("Masking rules saved; they apply at once"); reload(); } catch (x) { setErr(x.message); }
  };
  const dirty = JSON.stringify(body().masks) !== JSON.stringify(s.masks.map((m) => (m.field ? { field: m.field, topic: m.topic } : { pattern: m.pattern, topic: m.topic })));
  return html`
    <${Panel} title=${html`Hide sensitive data`} flush actions=${s.can_edit && html`<button class="btn sm primary" onClick=${save} disabled=${!dirty || !!err}>Save rules</button>`}>
      <p class="set-intro">Text that matches a rule is replaced with <b>••••</b> on the server before it reaches any browser, so screenshots, screen shares and exports never show it. What's stored in the cluster is not changed. Rules apply to every cluster in this console.</p>
      <div class="rules">
        ${rules.map((r, i) => html`<div class="rule" key=${i}>
          <select value=${r.kind} onChange=${upd(i, "kind")} aria-label="Match by"><option value="pattern">Text matching</option><option value="field">JSON field</option></select>
          <input value=${r.value} onInput=${upd(i, "value")} class="mono" placeholder=${r.kind === "field" ? "email, or card.number" : "regular expression"} aria-label=${r.kind === "field" ? "Field name or path" : "Pattern"} />
          <input value=${r.topic} onInput=${upd(i, "topic")} class="mono" placeholder="all topics" aria-label="Only topics matching (regular expression)" title="Only topics matching this regular expression (empty = all)" />
          <button class="icon-btn sm" onClick=${() => setRules(rules.filter((_, j) => j !== i))} aria-label="Remove rule" title="Remove">${I.trash}</button>
        </div>`)}
        ${!rules.length && html`<p class="muted">No rules yet: nothing is hidden.</p>`}
        <div class="presets"><span class="muted small">Add:</span>
          ${PRESETS.map(([l, m]) => html`<button type="button" class="chip" onClick=${() => setRules(rules.concat({ kind: "pattern", value: m.pattern, topic: "" }))}>${I.plus}${l}</button>`)}
          <button type="button" class="chip" onClick=${() => setRules(rules.concat({ kind: "field", value: "", topic: "" }))}>${I.plus}A JSON field</button>
          <button type="button" class="chip" onClick=${() => setRules(rules.concat({ kind: "pattern", value: "", topic: "" }))}>${I.plus}My own pattern</button>
        </div>
      </div>
    <//>
    <${Panel} title="Try it" actions=${html`<span class="muted small">Uses the rules above, saved or not</span>`}>
      <label class="field try-topic"><span>As if it were in topic</span><input value=${tryTopic} onInput=${(e) => setTryTopic(e.target.value)} class="mono" /><small class="hint">Rules limited to some topics apply only when this name matches.</small></label>
      <div class="cols-2 tight">
        <label class="field"><span>Sample message</span><textarea value=${sample} onInput=${(e) => setSample(e.target.value)} class="mono"></textarea></label>
        <div class="field"><span>Shown as</span><pre class="code masked">${out == null ? "…" : out}</pre></div>
      </div>
      ${err && html`<${ErrorNote} error=${err} />`}
    <//>`;
}
function AccessSettings({ s }) {
  const ent = (features && features.enterprise) || {};
  const dir = s ? s.path.replace(/\/[^/]*$/, "") : "~/.config/vayu";
  const row = (key, label, help) => html`<${SetRow} label=${html`${label} ${ent[key] ? html`<span class="badge ok">On</span>` : html`<span class="badge ent">Enterprise</span>`}`} help=${help}>${ent[key] ? html`<span class="muted small">Managed by VayuMQ Enterprise</span>` : html`<a class="small" href=${ENT_URL} target="_blank" rel="noopener">In VayuMQ Enterprise</a>`}<//>`;
  return html`<${Panel} title="Who can use this console" flush>
    <${SetRow} label="Console login" help=${s && s.login_required ? "Required: everyone signs in before seeing anything." : "Off: anyone who can open this address on this machine can use the console."}>
      ${session.user ? html`<span>Signed in as <b>${session.user}</b></span>` : html`<span class=${`pill ${s && s.login_required ? "ok" : "idle"}`}><i></i>${s && s.login_required ? "Required" : "Off"}</span>`}<//>
    <${SetRow} label="Add a console user" help=${s && s.builtin ? "The built-in console uses the broker's own SASL users." : "Once a user exists, the console asks for a login. Settings changes need that login too."}>
      <${Snip} text=${s && s.builtin ? "vayu user add alice --data-dir ./data" : `vayu user add admin --data-dir ${dir}`} /><//>
    ${row("sso", "Single sign-on (OIDC)", "Sign in with Okta, Microsoft Entra ID, Google or Keycloak instead of console passwords.")}
    ${row("rbac", "Roles (RBAC)", "Give people viewer, operator or admin rights per cluster and topic.")}
    ${row("audit", "Audit log", "A searchable record of who changed what, on which cluster, and when.")}
  <//>`;
}

let session = {}, clusters = [], features = {};
fetch("/api/session").then((r) => r.json()).catch(() => ({})).then(async (s) => {
  session = s;
  if (s.login_required && !s.user) return render(html`<${Login} methods=${s.login_methods || []} />`, document.getElementById("app"));
  [clusters, features] = await Promise.all([
    api("/api/clusters").then((c) => c.clusters).catch(() => []),
    api("/api/features").catch(() => ({})),
  ]);
  // An old link to a cluster that is gone: fall back to the first one.
  if (CLUSTER && !clusters.some((c) => c.id === CLUSTER) && clusters.length) return location.replace(clusterHref(clusters[0].id));
  if (clusters.length) connectLive();
  render(html`<${App} />`, document.getElementById("app"));
});
