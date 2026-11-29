// Scene builders. Each returns {dur, overlap?, build(root, ctx) -> {update(t)}}; t is local seconds.
// Layout adapts to landscape (16:9), square and portrait (9:16) from ctx.
import { Clip, E, Logo, Term, clamp, el, fmt, inout, kf, lerp, prog, px, rise, rng, svgEl } from "./lib.js";

// ---- shared pieces ---------------------------------------------------------------------------
// Title block (kicker + line), top-left in landscape, top-centre otherwise.
function title(root, ctx, k, t, { y = null, size = 46, maxw = null } = {}) {
  const { u, land } = ctx;
  const box = el("div", { class: "abs", style: land
    ? { left: px(110 * u), top: px((y ?? 70) * u), maxWidth: px(maxw || 1100) }
    : { left: px(60 * u), right: px(60 * u), top: px((y ?? 80) * u), textAlign: "center" } });
  const kk = el("div", { class: "kicker", style: { fontSize: px(17 * u), marginBottom: px(12 * u) } }, k);
  const tt = el("div", { style: { font: `600 ${size * u}px/1.15 var(--sans)`, letterSpacing: "-0.015em" } }, t);
  box.append(kk, tt);
  root.append(box);
  return (lt, a = 0.15, out = null) => { rise(kk, lt, a, 0.7, 12, out); rise(tt, lt, a + 0.08, 0.8, 18, out); };
}
// Lower-third caption for the walkthrough.
function caption(root, ctx, c) {
  if (!c) return () => {};
  const { u, land } = ctx;
  const box = el("div", { class: "caption", style: land
    ? { left: px(110 * u), bottom: px(64 * u), maxWidth: "1100px" }
    : { left: px(60 * u), right: px(60 * u), bottom: px(70 * u), textAlign: "center", alignItems: "center" } });
  if (c.k) box.append(el("div", { class: "k" }, c.k));
  box.append(el("div", { class: "t" }, c.t));
  if (c.d) box.append(el("div", { class: "d" }, c.d));
  const bg = el("div", { class: "abs", style: { left: 0, right: 0, bottom: 0, height: px(260 * u),
    background: "linear-gradient(180deg, rgba(15,23,42,0), rgba(15,23,42,.92) 62%)" } });
  root.append(bg, box);
  return (lt, dur) => {
    const end = c.until ?? dur - 0.2;
    bg.style.opacity = inout(lt, c.at ?? 0.5, 0.6, end, 0.5);
    rise(box, lt, c.at ?? 0.5, 0.7, 14, [end - 0.5, 0.5]);
  };
}
function fadeScene(root, t, dur, a = 0.5, b = 0.5) { root.style.opacity = inout(t, 0, a, dur, b, E.io); }
const chip = (txt, mono = false) => el("div", { class: "chip" + (mono ? " mono" : ""), style: { whiteSpace: "nowrap" } }, el("span", { class: "dot" }), txt);

// Flowing breeze lines on a canvas: thin saffron sinusoids. phase() lets the hero loop seamlessly.
function breezeCanvas(root, ctx, { count = 7, seed = 3, alpha = 0.55, width = 1.6 } = {}) {
  const { W, H } = ctx;
  const c = el("canvas", { width: W, height: H, class: "abs", style: { left: 0, top: 0 } });
  root.append(c);
  const g = c.getContext("2d");
  const r = rng(seed);
  const lines = Array.from({ length: count }, (_, i) => ({
    y: H * (0.18 + 0.64 * (i + r() * 0.6) / count), a: 18 + r() * 40, f: 0.0016 + r() * 0.0018, ph: r() * 6.28,
    delay: r() * 0.5, len: 0.35 + r() * 0.35, w: width * (0.6 + r() * 0.8),
  }));
  const grad = g.createLinearGradient(0, 0, W, 0);
  grad.addColorStop(0, "#FFC46B"); grad.addColorStop(0.55, "#FF9933"); grad.addColorStop(1, "#E8590C");
  // head: 0..1 position of each line's head across the screen (can exceed 1)
  return (headOf, opacity = 1) => {
    g.clearRect(0, 0, W, H);
    g.strokeStyle = grad; g.lineCap = "round";
    lines.forEach((l, i) => {
      const head = headOf(l, i);
      const x1 = head * W * 1.3 - W * 0.15, x0 = x1 - l.len * W;
      if (x1 < -20 || x0 > W + 20) return;
      // fade the tail: draw in small segments with rising alpha
      const steps = 48;
      for (let s = 0; s < steps; s++) {
        const xa = lerp(x0, x1, s / steps), xb = lerp(x0, x1, (s + 1) / steps);
        g.globalAlpha = alpha * opacity * (s / steps) ** 1.6;
        g.lineWidth = l.w;
        g.beginPath();
        g.moveTo(xa, l.y + l.a * Math.sin(xa * l.f + l.ph));
        g.lineTo(xb, l.y + l.a * Math.sin(xb * l.f + l.ph));
        g.stroke();
      }
    });
    g.globalAlpha = 1;
  };
}

// Logo lockup: icon (Logo) + wordmark, the wordmark exactly as in assets/logo-dark.svg.
function lockup(root, ctx, { cx, cy, scale, stack = false }) {
  const iw = 128 * scale, ih = 104 * scale, gap = 18 * scale;
  const tw = 284 * scale; // wordmark width in logo units (146..430)
  let ix, iy, tx, ty;
  if (stack) { ix = cx - iw / 2; iy = cy - ih * 0.9; tx = cx - tw / 2; ty = cy + ih * 0.05; }
  else { const total = 430 * scale; ix = cx - total / 2; iy = cy - ih / 2; tx = ix + 146 * scale; ty = iy; }
  const logo = new Logo(root, { x: ix, y: iy, scale });
  const word = svgEl("svg", { viewBox: "146 -4 284 104", width: tw, height: ih, style: `position:absolute;left:${tx}px;top:${ty}px;overflow:visible` });
  word.innerHTML = `<defs><clipPath id="wclip${scale | 0}${stack ? "s" : ""}"><rect x="140" y="-10" width="0" height="130"/></clipPath></defs>
    <g clip-path="url(#wclip${scale | 0}${stack ? "s" : ""})"><text x="146" y="74" font-family="Inter, 'Segoe UI', Helvetica, Arial, sans-serif" font-size="66" letter-spacing="-1.5"><tspan font-weight="800" fill="#F8FAFC">vayu</tspan><tspan font-weight="500" fill="#FF9933">mq</tspan></text></g>`;
  root.append(word);
  const rect = word.querySelector("rect"), text = word.querySelector("text");
  return {
    logo, bottom: stack ? ty + ih : iy + ih,
    set(lines, cloud, w) {
      logo.set(lines, cloud);
      rect.setAttribute("width", 300 * w);
      text.setAttribute("transform", `translate(${(1 - w) * -14} 0)`);
    },
  };
}

// ---- 1. cold open ----------------------------------------------------------------------------
export const coldOpen = ({ dur = 7, overlap = 0.4 } = {}) => ({
  dur, overlap,
  async build(root, ctx) {
    const { W, H, u, land } = ctx;
    const draw = breezeCanvas(root, ctx, { count: 9, seed: 11, alpha: 0.8, width: 2.2 * ctx.u });
    const scale = land ? 2.7 * u : 1.9 * u;
    const L = lockup(root, ctx, { cx: W / 2, cy: H / 2 - (land ? 40 : 80) * u, scale, stack: !land });
    const sub = el("div", { class: "abs", style: { left: 0, right: 0, top: px(L.bottom + (land ? 64 : 70) * u), textAlign: "center",
      font: `500 ${(land ? 40 : 46) * u}px/1.3 var(--sans)`, color: "#CBD5E1", letterSpacing: "-0.01em", padding: `0 ${60 * u}px` } },
      "All your event data in one open binary.");
    root.append(sub);
    const all = [...root.children];
    return {
      update(t) {
        draw((l, i) => E.out(prog(t, 0.05 + l.delay + i * 0.05, 2.2 + l.delay + i * 0.05)), 1 - prog(t, 1.8, 2.6));
        const ks = [0, 1, 2].map((i) => E.expo(prog(t, 0.9 + i * 0.14, 2.5 + i * 0.14)));
        L.set(ks, E.io(prog(t, 2.0, 3.2)), E.out4(prog(t, 2.9, 3.9)));
        rise(sub, t, 3.8, 0.9, 16);
        const out = E.in(prog(t, dur - 0.9, dur));
        for (const e of all) if (e !== sub) e.style.opacity = 1 - out;
        if (t > dur - 0.9) sub.style.opacity = 1 - out;
        root.style.transform = `scale(${1 + 0.012 * prog(t, 3, dur)})`;
      },
    };
  },
});

// ---- 2. the problem: four systems, four connections -> one binary, one connection -------------
export const problem = ({ dur = 8.5, overlap = 0.3, cap = null } = {}) => ({
  dur, overlap,
  async build(root, ctx) {
    const { W, H, u, land } = ctx;
    const T = title(root, ctx, "Today", "Event data takes four systems.", { size: land ? 50 : 54 });
    const sys = [
      ["Streaming", "Apache Kafka", "docker run apache/kafka", ":9092"],
      ["Database changes", "Kafka Connect + Debezium", "docker run debezium/connect", ":8083"],
      ["Delayed jobs", "Redis or RabbitMQ", "docker run redis", ":6379"],
      ["A UI", "Kafka UI", "docker run kafbat/kafka-ui", ":8080"],
    ];
    const cw = land ? 384 * u : 470 * u, ch = land ? 236 * u : 236 * u, gap = 24 * u;
    const cy0 = land ? H * 0.44 : H * 0.42;
    const pos = sys.map((_, i) => land
      ? [W / 2 - (4 * cw + 3 * gap) / 2 + i * (cw + gap), cy0 - ch / 2]
      : [W / 2 - cw - gap / 2 + (i % 2) * (cw + gap), cy0 - ch - gap / 2 + Math.floor(i / 2) * (ch + gap)]);
    const cards = sys.map(([k, n, cmd, port], i) => {
      const c = el("div", { class: "card", style: { left: px(pos[i][0]), top: px(pos[i][1]), width: px(cw), height: px(ch), padding: px(28 * u) } },
        el("div", { style: { font: `600 ${14 * u}px var(--sans)`, letterSpacing: ".14em", textTransform: "uppercase", color: "#64748B" } }, k),
        el("div", { class: "mono", style: { position: "absolute", right: px(28 * u), top: px(26 * u), font: `500 ${15 * u}px var(--mono)`, color: "#64748B" } }, port),
        el("div", { style: { font: `600 ${28 * u}px/1.2 var(--sans)`, marginTop: px(12 * u), color: "#F1F5F9" } }, n),
        el("div", { class: "mono", style: { position: "absolute", left: px(28 * u), bottom: px(62 * u), font: `400 ${17 * u}px var(--mono)`, color: "#94A3B8" } }, "$ " + cmd),
        el("div", { style: { position: "absolute", left: px(28 * u), bottom: px(26 * u), font: `400 ${16 * u}px var(--sans)`, color: "#64748B" } }, "+ config, monitoring, upgrades"));
      return c;
    });
    // "your services" node below, wired to every system
    const appY = land ? H * 0.80 : H * 0.79;
    const app = el("div", { class: "chip", style: { position: "absolute", left: "50%", top: px(appY), transform: "translate(-50%, -50%)", fontSize: px(22 * u), padding: `${14 * u}px ${26 * u}px` } },
      el("span", { class: "dot", style: { background: "#94A3B8" } }), "your services");
    const svg = svgEl("svg", { width: W, height: H, style: "position:absolute;left:0;top:0;overflow:visible" });
    const wire = (x1, y1, x2, y2) => {
      const p = svgEl("path", { d: `M${x1} ${y1} C${x1} ${(y1 + y2) / 2} ${x2} ${(y1 + y2) / 2} ${x2} ${y2}`, fill: "none", stroke: "#334155", "stroke-width": 2 * u });
      const dot = svgEl("circle", { r: 4 * u, fill: "#94A3B8" });
      svg.append(p, dot);
      return { p, dot };
    };
    const wires = pos.map(([x, y]) => wire(x + cw / 2, y + ch, W / 2, appY - 26 * u));
    root.append(svg, ...cards);
    const vw = (land ? 560 : 640) * u, vh = 230 * u;
    const one = el("div", { class: "card", style: { left: px(W / 2 - vw / 2), top: px(cy0 - vh / 2), width: px(vw), height: px(vh),
      display: "flex", flexDirection: "column", alignItems: "center", justifyContent: "center", gap: px(16 * u) } },
      el("div", { class: "mono", style: { font: `600 ${84 * u}px var(--mono)`, color: "#F8FAFC", letterSpacing: "-0.02em" } }, "vayu"),
      el("div", { style: { font: `500 ${22 * u}px var(--sans)`, color: "#94A3B8" } }, "streaming · CDC · scheduled · console"));
    const line = el("div", { class: "abs", style: { left: "15%", right: "15%", bottom: 0, height: px(3 * u), background: "var(--breeze)", transformOrigin: "0 0" } });
    one.append(line);
    const oneWire = wire(W / 2, cy0 + vh / 2, W / 2, appY - 26 * u);
    oneWire.p.setAttribute("stroke", "#FF9933");
    const note = el("div", { class: "abs", style: { left: 0, right: 0, top: px(land ? H * 0.89 : H * 0.86), textAlign: "center", font: `500 ${26 * u}px var(--sans)`, color: "#CBD5E1" } },
      `One binary, ${ctx.N.binary.size_mb} MB. One port for every Kafka client. No JVM.`);
    root.append(one, app, note);
    const C = caption(root, ctx, cap);
    const fold = dur * 0.5;
    const lens = [];
    return {
      update(t) {
        if (!lens.length) for (const w of [...wires, oneWire]) lens.push(w.p.getTotalLength());
        fadeScene(root, t, dur, 0.3, 0.5);
        T(t, 0.1, [fold + 0.2, 0.5]);
        rise(app, t, 0.9, 0.7, 0);
        app.style.transform = "translate(-50%, -50%)";
        cards.forEach((c, i) => {
          const k = E.expo(prog(t, 0.5 + i * 0.13, 1.4 + i * 0.13));
          const f = E.io(prog(t, fold + i * 0.04, fold + 1.0 + i * 0.04));
          const dx = (W / 2 - (pos[i][0] + cw / 2)) * f, dy = (cy0 - (pos[i][1] + ch / 2)) * f;
          c.style.opacity = k * (1 - E.in(prog(t, fold + 0.5, fold + 1.1)));
          c.style.transform = `translate(${dx}px, ${dy + (1 - k) * 24}px) scale(${1 - 0.55 * f})`;
        });
        [...wires, oneWire].forEach((w, i) => {
          const L = lens[i];
          const isOne = w === oneWire;
          const draw = isOne ? E.io(prog(t, fold + 1.6, fold + 2.2)) : E.io(prog(t, 1.2 + i * 0.12, 2.0 + i * 0.12)) * (1 - E.io(prog(t, fold, fold + 0.6)));
          w.p.setAttribute("stroke-dasharray", `${L * draw} ${L}`);
          // a message travelling down each wire, looping every 1.6 s
          const k = ((t - (isOne ? fold + 2.2 : 2.0)) / 1.6 + i * 0.37) % 1;
          const pt = w.p.getPointAtLength(L * Math.max(0, k));
          w.dot.setAttribute("cx", pt.x); w.dot.setAttribute("cy", pt.y);
          w.dot.style.opacity = draw >= 0.999 && t > (isOne ? fold + 2.2 : 2.0) ? Math.sin(Math.PI * k) : 0;
          if (isOne) w.dot.setAttribute("fill", "#FFC46B");
        });
        const a = E.out4(prog(t, fold + 0.75, fold + 1.6));
        one.style.opacity = a;
        one.style.transform = `scale(${0.86 + 0.14 * a})`;
        line.style.transform = `scaleX(${E.io(prog(t, fold + 1.2, fold + 2.0))})`;
        rise(note, t, fold + 1.8, 0.8, 14);
        C(t, dur);
      },
    };
  },
});

// ---- 3. kinetic type: Kafka-compatible. Change one URL. --------------------------------------
export const kinetic = ({ dur = 4.6, overlap = 0.3 } = {}) => ({
  dur, overlap,
  async build(root, ctx) {
    const { u, land } = ctx;
    const big = land ? 104 : 92;
    const wrap = el("div", { class: "abs center", style: { inset: 0, gap: px(10 * u) } });
    const l1 = el("div", { style: { font: `700 ${big * u}px/1.12 var(--sans)`, letterSpacing: "-0.03em" } }, "Kafka-compatible.");
    const l2 = el("div", { style: { font: `700 ${big * u}px/1.12 var(--sans)`, letterSpacing: "-0.03em", color: "#94A3B8" } }, "Change one URL.");
    const cfg = el("div", { class: "mono", style: { marginTop: px(54 * u), font: `500 ${(land ? 34 : 30) * u}px var(--mono)`, color: "#94A3B8", position: "relative" } });
    const key = el("span", {}, "bootstrap.servers=");
    const old = el("span", { style: { position: "relative", color: "#64748B" } }, "kafka-1:9092");
    const strike = el("i", { style: { position: "absolute", left: 0, right: 0, top: "52%", height: px(2.5 * u), background: "#94A3B8", transformOrigin: "0 0" } });
    old.append(strike);
    const neu = el("span", { style: { color: "#FF9933", position: "absolute", left: 0, top: 0, whiteSpace: "nowrap" } }, "vayu:9092");
    const anchor = el("span", { style: { position: "relative", display: "inline-block" } }, old, neu);
    cfg.append(key, anchor);
    wrap.append(l1, l2, cfg);
    root.append(wrap);
    return {
      update(t) {
        fadeScene(root, t, dur, 0.2, 0.45);
        rise(l1, t, 0.05, 0.7, 26);
        rise(l2, t, 0.55, 0.7, 26);
        rise(cfg, t, 1.3, 0.7, 14);
        strike.style.transform = `scaleX(${E.io(prog(t, 2.0, 2.4))})`;
        const sw = E.io(prog(t, 2.6, 3.1));
        old.style.opacity = 1 - sw; old.style.transform = `translateY(${-sw * 26 * ctx.u}px)`;
        neu.style.opacity = sw; neu.style.transform = `translateY(${(1 - sw) * 26 * ctx.u}px)`;
      },
    };
  },
});

// ---- terminal recording ------------------------------------------------------------------------
// warp: [[localT, castT], ...] maps scene time to recording time (linear between keys) so long waits
// can be shortened; the bytes shown at any cast time are exactly what the program printed by then.
export const terminal = ({ cast, dur, warp, k, t: head, cap = null, cols, rows, font = 20, overlap = 0.4, bar = "terminal", chips = [] }) => ({
  dur, overlap,
  async build(root, ctx) {
    const { W, H, u, land } = ctx;
    const fs = land ? font * u : font * 0.72 * u;
    const cw = fs * 0.6, lh = fs * 1.12;
    const w = cols * cw + 60, h = rows * lh + 40 + 40;
    const T = k ? title(root, ctx, k, head, { size: land ? 40 : 44 }) : () => {};
    const x = (W - w) / 2, y = land ? (H - h) / 2 + (k ? 50 * u : 0) : (H - h) / 2 + 60 * u;
    const term = new Term(root, cast, { x, y, w, h, fontSize: fs, cols, rows, bar });
    await term.init();
    const C = caption(root, ctx, cap);
    const ch = chips.map((c) => { const e = chip(c.text, c.mono); e.style.position = "absolute"; e.style.fontSize = px(20 * u);
      Object.assign(e.style, land ? { left: px(c.x ?? x + 20), top: px(y + h + 26 * u) } : { left: "50%", top: px(y + h + 26 * u), transform: "translateX(-50%)" }); root.append(e); return [e, c]; });
    return {
      async update(t) {
        fadeScene(root, t, dur, 0.4, 0.4);
        T(t, 0.05);
        const k2 = E.expo(prog(t, 0, 1.0));
        term.box.style.transform = `translateY(${(1 - k2) * 30}px) scale(${0.985 + 0.015 * k2 + 0.01 * prog(t, 1, dur)})`;
        await term.at(kf(t, warp.map(([a, b]) => [a, b, E.lin])));
        C(t, dur);
        for (const [e, c] of ch) { e.style.opacity = inout(t, c.at, 0.5, dur - 0.3, 0.4); }
      },
    };
  },
});

// ---- console tour over real captures -------------------------------------------------------------
// segs: [{shot, from, len, cam: [[t,[cx,cy,z]],...], chips: [{text, at}]}]
export const consoleTour = ({ segs, k, t: head, cap = null, overlap = 0.4, tilt = true }) => ({
  dur: segs.reduce((a, s) => a + s.len, 0) - (segs.length - 1) * 0.45, overlap,
  async build(root, ctx) {
    const { W, H, u, land } = ctx;
    const T = k ? title(root, ctx, k, head, { size: land ? 40 : 44 }) : () => {};
    const top = k ? (land ? 190 : 250) * u : (land ? 70 : 120) * u;
    const bottomRoom = cap ? (land ? 225 : 330) * u : (land ? 70 : 140) * u;
    const w = land ? W - 220 * u : W - 80 * u, h = H - top - bottomRoom;
    const x = (W - w) / 2;
    let at = 0;
    const clips = segs.map((s) => {
      const c = new Clip(root, s.shot, { x, y: top, w, h, bar: s.bar ?? "localhost:9480" });
      const r = { s, c, start: at };
      at += s.len - 0.45;
      return r;
    });
    const chipEls = [];
    for (const r of clips) for (const c of r.s.chips || []) {
      const e = chip(c.text, c.mono);
      Object.assign(e.style, { position: "absolute", fontSize: px(22 * u), padding: `${12 * u}px ${20 * u}px` },
        land ? { right: px(x + 36 * u), top: px(top + h - 90 * u) } : { left: "50%", top: px(top + h - 90 * u), transform: "translateX(-50%)" });
      if (c.pos) Object.assign(e.style, c.pos);
      root.append(e);
      chipEls.push({ e, start: r.start + c.at, end: r.start + (c.until ?? r.s.len) });
    }
    const C = caption(root, ctx, cap);
    const dur = at + 0.45;
    return {
      async update(t) {
        fadeScene(root, t, dur, 0.4, 0.45);
        T(t, 0.05);
        for (const r of clips) {
          const lt = t - r.start;
          const on = lt > -0.01 && lt < r.s.len;
          r.c.box.style.display = on ? "block" : "none";
          if (!on) continue;
          const o = r === clips[0] ? 1 : E.io(prog(lt, 0, 0.45));
          r.c.box.style.opacity = o;
          if (r === clips[0] && tilt) {
            const k2 = E.out4(prog(t, 0, 1.4));
            r.c.box.style.transform = `perspective(2400px) translateY(${(1 - k2) * 60}px) rotateX(${(1 - k2) * 14}deg) scale(${0.94 + 0.06 * k2})`;
          }
          await r.c.show(r.s.from + lt * (r.s.speed || 1), kf(lt, r.s.cam));
        }
        for (const c of chipEls) {
          const o = inout(t, c.start, 0.5, c.end, 0.35);
          c.e.style.opacity = o;
          c.e.style.translate = `0 ${(1 - E.expo(prog(t, c.start, c.start + 0.6))) * 12}px`;
        }
        C(t, dur);
      },
    };
  },
});

// ---- split: terminal + console side by side (crash, CDC) -----------------------------------------
export const split = ({ cast, warp, cols, rows, font = 16, shot, from, cam, speed = 1, dur, k, t: head, cap = null, overlap = 0.4, chips = [] }) => ({
  dur, overlap,
  async build(root, ctx) {
    const { W, H, u, land } = ctx;
    const T = k ? title(root, ctx, k, head, { size: land ? 40 : 44 }) : () => {};
    const top = k ? (land ? 190 : 250) * u : (land ? 80 : 120) * u;
    const bottomRoom = cap ? (land ? 225 : 300) * u : 70 * u;
    let tb, cb;
    if (land) {
      const avail = H - top - bottomRoom;
      tb = { x: 110 * u, y: top, w: 960 * u, h: avail };
      cb = { x: tb.x + tb.w + 30 * u, y: top, w: W - 220 * u - tb.w - 30 * u, h: avail };
    } else {
      const avail = H - top - bottomRoom - 24 * u;
      const k = ctx.square ? 0.6 : 0.5;
      tb = { x: 40 * u, y: top, w: W - 80 * u, h: avail * k };
      cb = { x: 40 * u, y: top + avail * k + 24 * u, w: W - 80 * u, h: avail * (1 - k) };
    }
    // a square frame shows a shorter terminal: the last 18 rows, as an 18-row window would
    const shownRows = ctx.square ? 18 : rows;
    // sized for the longest line actually printed (~90 columns), not the 110-column pty width
    const fs = Math.min(font * u, (tb.w - 60) / 92 / 0.6, (tb.h - 80) / shownRows / 1.12);
    const term = new Term(root, cast, { ...tb, fontSize: fs, cols, rows: shownRows });
    await term.init();
    const clip = new Clip(root, shot, { ...cb, bar: "localhost:9480" });
    const C = caption(root, ctx, cap);
    const ch = chips.map((c) => { const e = chip(c.text, c.mono); Object.assign(e.style, { position: "absolute", fontSize: px(22 * u), padding: `${12 * u}px ${20 * u}px`,
      left: px(cb.x + 24 * u), top: px(cb.y + cb.h - 76 * u) }); root.append(e); return [e, c]; });
    return {
      async update(t) {
        fadeScene(root, t, dur, 0.4, 0.45);
        T(t, 0.05);
        rise(term.box, t, 0.0, 0.9, 30);
        rise(clip.box, t, 0.15, 0.9, 30);
        const ct = kf(t, warp.map(([a, b]) => [a, b, E.lin]));
        await term.at(ct);
        // the console runs on the same clock as the terminal: same moment, two views
        await clip.show(from + ct * speed, kf(t, cam));
        for (const [e, c] of ch) e.style.opacity = inout(t, c.at, 0.5, c.until ?? dur - 0.3, 0.4);
        C(t, dur);
      },
    };
  },
});

// ---- counters: the verified crash result --------------------------------------------------------
export const counters = ({ dur = 5, overlap = 0.4, cap = null } = {}) => ({
  dur, overlap,
  async build(root, ctx) {
    const { W, H, u, land } = ctx;
    const c = ctx.N.crash_on_screen;
    const items = [["acked", c.acked, "#F8FAFC"], ["found", c.found, "#F8FAFC"], ["lost", c.lost, "#FF9933"], ["duplicated", c.duplicated, "#FF9933"]];
    const wrap = el("div", { class: "abs", style: { inset: 0, display: "flex", flexDirection: "column", alignItems: "center", justifyContent: "center", gap: px(46 * u) } });
    const kick = el("div", { class: "kicker", style: { fontSize: px(18 * u) } }, "After kill -9, read every record back");
    const row = el("div", { style: { display: "grid", gridTemplateColumns: land ? "repeat(4, auto)" : "repeat(2, auto)", gap: `${50 * u}px ${80 * u}px`, alignItems: "end" } });
    const nums = items.map(([label, n, color]) => {
      const v = el("div", { class: "tnum", style: { font: `600 ${(land ? 108 : 100) * u}px/1 var(--sans)`, letterSpacing: "-0.03em", color } }, "0");
      const l = el("div", { style: { font: `500 ${22 * u}px var(--sans)`, color: "#94A3B8", marginTop: px(14 * u), letterSpacing: ".04em" } }, label);
      const b = el("div", { style: { textAlign: "center" } }, v, l);
      row.append(b);
      return { v, b, n };
    });
    const foot = el("div", { class: "mono", style: { font: `400 ${20 * u}px var(--mono)`, color: "#64748B", textAlign: "center", padding: `0 ${40 * u}px` } },
      "acks=all · idempotent producer · checked by tests/crash.py verify");
    wrap.append(kick, row, foot);
    root.append(wrap);
    const C = caption(root, ctx, cap);
    return {
      update(t) {
        fadeScene(root, t, dur, 0.4, 0.5);
        rise(kick, t, 0.1, 0.7, 12);
        nums.forEach(({ v, b, n }, i) => {
          rise(b, t, 0.25 + i * 0.12, 0.8, 20);
          const k = E.out4(prog(t, 0.4 + i * 0.12, 2.0 + i * 0.12));
          v.textContent = fmt(n * k);
        });
        rise(foot, t, 1.9, 0.8, 10);
        C(t, dur);
      },
    };
  },
});

// ---- architecture flythrough over docs/diagrams/01-system-overview-dark.png ----------------------
export const arch = ({ dur = 7, overlap = 0.4, cap = null, k = "Architecture", t: head = "One process, five layers, fsync before ack." } = {}) => ({
  dur, overlap,
  async build(root, ctx) {
    const { W, H, u, land } = ctx;
    const T = title(root, ctx, k, head, { size: land ? 40 : 44 });
    const top = (land ? 190 : 260) * u, bottomRoom = cap ? (land ? 225 : 300) * u : 60 * u;
    const box = el("div", { class: "win", style: { left: px(land ? 110 * u : 40 * u), top: px(top), width: px(land ? W - 220 * u : W - 80 * u), height: px(H - top - bottomRoom), background: "#0B1222" } });
    const img = el("img", { src: "/repo/docs/diagrams/01-system-overview-dark.png", style: { position: "absolute", left: 0, top: 0, transformOrigin: "0 0" } });
    await img.decode();
    const IW = img.naturalWidth, IH = img.naturalHeight; // 2400 x 1848
    const svg = svgEl("svg", { viewBox: `0 0 ${IW} ${IH}`, width: IW, height: IH, style: "position:absolute;left:0;top:0;transform-origin:0 0;overflow:visible" });
    // saffron pulses over the four arrows between the columns (arrow centres measured on the PNG)
    const arrows = [[462, 523], [918, 980], [1437, 1497], [1945, 2008]].map(([a, b]) => {
      const p = svgEl("line", { x1: a, y1: 760, x2: b, y2: 760, stroke: "#FF9933", "stroke-width": 7, "stroke-linecap": "round" });
      const d = svgEl("circle", { r: 9, cy: 760, fill: "#FFC46B" });
      svg.append(p, d);
      return { p, d, a, b };
    });
    box.append(img, svg);
    root.append(box);
    const bw = parseFloat(box.style.width), bh = parseFloat(box.style.height);
    const fit = Math.min(bw / IW, bh / IH);
    // camera path: [cx, cy, scale relative to fit]
    const cam = land
      ? [[0, [IW / 2, IH / 2, 1]], [1.0, [IW / 2, IH / 2, 1]], [2.2, [700, 760, 2.0]], [4.2, [1800, 760, 2.0]], [dur - 0.6, [IW / 2, IH / 2, 1]]]
      : [[0, [IW / 2, IH / 2, 1]], [1.0, [IW / 2, IH / 2, 1]], [2.0, [500, 760, 2.4]], [4.4, [1900, 760, 2.4]], [dur - 0.6, [IW / 2, IH / 2, 1]]];
    const C = caption(root, ctx, cap);
    return {
      update(t) {
        fadeScene(root, t, dur, 0.4, 0.45);
        T(t, 0.05);
        rise(box, t, 0, 0.9, 30);
        const [cx, cy, z] = kf(t, cam);
        const s = fit * z;
        const tr = `translate(${bw / 2 - cx * s}px, ${bh / 2 - cy * s}px) scale(${s})`;
        img.style.transform = tr; svg.style.transform = tr;
        arrows.forEach((a, i) => {
          const ph = ((t * 0.9 + i * 0.22) % 1);
          a.d.setAttribute("cx", lerp(a.a, a.b, E.io(ph)));
          a.d.style.opacity = Math.sin(Math.PI * ph);
          a.p.style.opacity = 0.35 + 0.35 * Math.sin(Math.PI * ph);
        });
        C(t, dur);
      },
    };
  },
});

// ---- proof wall -----------------------------------------------------------------------------------
export const proofWall = ({ dur = 7, overlap = 0.4, cap = null } = {}) => ({
  dur, overlap,
  async build(root, ctx) {
    const { W, H, u, land, N } = ctx;
    const T = title(root, ctx, "Proven", "Every claim is a test you can rerun.", { size: land ? 44 : 46 });
    const cards = N.proof_wall;
    const cols = land ? 3 : 2, rowsN = Math.ceil(cards.length / cols);
    const top = (land ? 220 : 280) * u, bottom = cap ? (land ? 160 : 300) * u : 80 * u;
    const gap = 24 * u;
    const gw = land ? W - 220 * u : W - 80 * u;
    const cw = (gw - (cols - 1) * gap) / cols;
    const ch = Math.min((H - top - bottom - (rowsN - 1) * gap) / rowsN, (land ? 290 : 330) * u);
    const top2 = top + Math.max(0, (H - top - bottom - rowsN * ch - (rowsN - 1) * gap) / 2) * 0.6;
    const els = cards.map((c, i) => {
      const x = (W - gw) / 2 + (i % cols) * (cw + gap), y = top2 + Math.floor(i / cols) * (ch + gap);
      const big = Math.min(land ? 72 : 64, ch / u * 0.34);
      const e = el("div", { class: "card", style: { left: px(x), top: px(y), width: px(cw), height: px(ch), padding: px(30 * u), display: "flex", flexDirection: "column", justifyContent: "space-between" } },
        el("div", {},
          el("div", { class: "tnum", style: { font: `600 ${big * u}px/1 var(--sans)`, letterSpacing: "-0.03em", color: "#F8FAFC" } }, c.value),
          el("div", { style: { font: `500 ${(land ? 23 : 22) * u}px/1.3 var(--sans)`, color: "#E2E8F0", marginTop: px(14 * u) } }, c.label)),
        el("div", { class: "mono", style: { font: `400 ${(land ? 16 : 15) * u}px var(--mono)`, color: "#64748B" } }, el("span", { style: { color: "#FF9933" } }, "$ "), c.cmd));
      const bar = el("div", { class: "abs", style: { left: px(30 * u), top: 0, width: px(44 * u), height: px(3 * u), background: "var(--breeze)" } });
      e.append(bar);
      root.append(e);
      return e;
    });
    const C = caption(root, ctx, cap);
    return {
      update(t) {
        fadeScene(root, t, dur, 0.4, 0.5);
        T(t, 0.05);
        els.forEach((e, i) => rise(e, t, 0.35 + i * 0.1, 0.9, 26));
        C(t, dur);
      },
    };
  },
});

// ---- end card -------------------------------------------------------------------------------------
export const endCard = ({ dur = 6, overlap = 0 } = {}) => ({
  dur, overlap,
  async build(root, ctx) {
    const { W, H, u, land } = ctx;
    const scale = land ? 1.9 * u : ctx.square ? 1.25 * u : 1.6 * u;
    const L = lockup(root, ctx, { cx: W / 2, cy: (land ? 330 : ctx.square ? 250 : 520) * u, scale, stack: !land });
    const y0 = L.bottom + 60 * u;
    const tag = el("div", { class: "abs", style: { left: 0, right: 0, top: px(y0), textAlign: "center", font: `600 ${(land ? 60 : 64) * u}px/1.1 var(--sans)`, letterSpacing: "-0.025em" } });
    const words = ["Simple.", "Fast.", "Proven."].map((w, i) => el("span", { style: { display: "inline-block", margin: `0 ${12 * u}px`, color: i === 2 ? "#FF9933" : "#F8FAFC" } }, w));
    if (ctx.portrait) words.forEach((w) => { w.style.display = "block"; w.style.margin = `${6 * u}px 0`; });
    tag.append(...words);
    const tagH = ctx.portrait ? 240 * u : 80 * u;
    const inst = el("div", { class: "abs mono", style: { left: "50%", top: px(y0 + tagH + 70 * u), transform: "translateX(-50%)", whiteSpace: "nowrap",
      font: `500 ${(land ? 30 : 26) * u}px var(--mono)`, color: "#E2E8F0", padding: `${18 * u}px ${30 * u}px`, borderRadius: px(12 * u), background: "#0B1222", boxShadow: "0 0 0 1px rgba(148,163,184,.2)" } },
      el("span", { style: { color: "#FF9933" } }, "$ "), "curl -fsSL https://<install-url> | sh");
    const gh = el("div", { class: "abs", style: { left: 0, right: 0, top: px(y0 + tagH + 190 * u), textAlign: "center", font: `500 ${26 * u}px var(--sans)`, color: "#CBD5E1" } }, "github.com/vayumq/vayumq");
    const foot = el("div", { class: "abs", style: { left: 0, right: 0, bottom: px(60 * u), textAlign: "center", font: `400 ${21 * u}px var(--sans)`, color: "#64748B", letterSpacing: ".02em" } },
      "AGPL-3.0  ·  Made in India ", el("span", { style: { fontFamily: "'Noto Color Emoji'" } }, "🇮🇳"));
    root.append(tag, inst, gh, foot);
    return {
      update(t) {
        root.style.opacity = E.io(prog(t, 0, 0.5));
        const ks = [0, 1, 2].map((i) => E.expo(prog(t, 0.1 + i * 0.1, 1.4 + i * 0.1)));
        L.set(ks, E.io(prog(t, 0.6, 1.5)), E.out4(prog(t, 1.0, 1.8)));
        words.forEach((w, i) => rise(w, t, 1.5 + i * 0.22, 0.7, 18));
        rise(inst, t, 2.4, 0.8, 0);
        inst.style.transform = `translateX(-50%) translateY(${(1 - E.expo(prog(t, 2.4, 3.2))) * 14}px)`;
        rise(gh, t, 2.7, 0.8, 10);
        rise(foot, t, 3.0, 0.8, 8);
      },
    };
  },
});

// ---- hero loop (README): lockup left, a periodic data-flow sketch right --------------------------
// Everything moves on a period that divides dur, so frame dur == frame 0 and the loop is seamless.
export const hero = ({ dur = 8 } = {}) => ({
  dur,
  async build(root, ctx) {
    const { W, H } = ctx;
    const k = W / 1200; // designed at 1200 x 480
    const draw = breezeCanvas(root, ctx, { count: 6, seed: 5, alpha: 0.3, width: 1.3 * k });
    const s = 0.95 * k;
    const lx = 64 * k;
    const L = lockup(root, ctx, { cx: lx + 215 * s, cy: 196 * k, scale: s });
    L.set([1, 1, 1], 1, 1);
    const sub = el("div", { class: "abs", style: { left: px(lx), top: px(270 * k), font: `500 ${23 * k}px/1.35 var(--sans)`, color: "#CBD5E1" } },
      "All your event data in one open binary.");
    const sub2 = el("div", { class: "abs mono", style: { left: px(lx), top: px(310 * k), font: `400 ${15 * k}px var(--mono)`, color: "#64748B" } },
      "Kafka-compatible · CDC · scheduled · console");
    root.append(sub, sub2);
    const cv = el("canvas", { width: W, height: H, class: "abs", style: { left: 0, top: 0 } });
    root.append(cv);
    const g = cv.getContext("2d");
    const nh = 46 * k;
    const box = (x, y, w, label, sub, edge) => {
      g.fillStyle = "#111B30"; g.strokeStyle = edge; g.lineWidth = 1.2 * k;
      g.beginPath(); g.roundRect(x, y - nh / 2, w, nh, 7 * k); g.fill(); g.stroke();
      g.fillStyle = "#E2E8F0"; g.font = `600 ${14 * k}px "Plex Sans"`; g.fillText(label, x + 11 * k, y - 3 * k);
      g.fillStyle = "#64748B"; g.font = `400 ${11.5 * k}px "Plex Mono"`; g.fillText(sub, x + 11 * k, y + 13 * k);
    };
    const P = { x: 590 * k, y: 240 * k, w: 104 * k };
    const V = { x: 760 * k, y: 240 * k, r: 30 * k };
    const ys = [150, 240, 330].map((y) => y * k);
    const T = ys.map((y, i) => ({ x: 860 * k, y, w: 112 * k, n: ["orders", "payments", "clickstream"][i] }));
    const G = ys.map((y, i) => ({ x: 1012 * k, y, w: 128 * k, n: ["order-fulfilment", "payment-ledger", "analytics"][i] }));
    const icon = new Image(); icon.src = "/repo/assets/logo-icon.svg"; await icon.decode();
    const bez = (a, b, t) => { const e = E.io(t); return { x: lerp(a.x, b.x, t), y: lerp(a.y, b.y, e) }; };
    const lanes = [[{ x: P.x + P.w, y: P.y }, { x: V.x - V.r, y: V.y }, "#FF9933", 0]];
    T.forEach((tp, i) => lanes.push([{ x: V.x + V.r, y: V.y }, { x: tp.x, y: tp.y }, "#FF9933", 0.25 + i * 0.1]));
    T.forEach((tp, i) => lanes.push([{ x: tp.x + tp.w, y: tp.y }, { x: G[i].x, y: G[i].y }, "#60A5FA", 0.55 + i * 0.1]));
    return {
      update(t) {
        const ph = t / dur;
        draw((l, i) => ((ph + i / 6 + l.delay) % 1) * 1.6 - 0.15, 1); // head and tail both off screen at the wrap
        g.clearRect(0, 0, W, H);
        for (const [a, b, col, off] of lanes) {
          g.strokeStyle = col; g.globalAlpha = 0.22; g.lineWidth = 1.6 * k;
          g.beginPath(); for (let j = 0; j <= 24; j++) { const p = bez(a, b, j / 24); j ? g.lineTo(p.x, p.y) : g.moveTo(p.x, p.y); } g.stroke();
          g.fillStyle = col;
          for (let j = 0; j < 3; j++) {
            const q = (ph * 4 + j / 3 + off) % 1; // 4 laps per loop
            const p = bez(a, b, q);
            g.globalAlpha = Math.sin(Math.PI * q) * 0.95; g.beginPath(); g.arc(p.x, p.y, 2.6 * k, 0, 7); g.fill();
          }
          g.globalAlpha = 1;
        }
        box(P.x, P.y, P.w, "Producers", "acks=all", "rgba(255,153,51,.45)");
        g.fillStyle = "#0B1222"; g.strokeStyle = "rgba(255,153,51,.6)"; g.lineWidth = 1.4 * k;
        g.beginPath(); g.arc(V.x, V.y, V.r, 0, 7); g.fill(); g.stroke();
        g.drawImage(icon, V.x - 21 * k, V.y - 17 * k, 42 * k, 34 * k);
        g.fillStyle = "#94A3B8"; g.font = `500 ${11.5 * k}px "Plex Mono"`; g.textAlign = "center";
        g.fillText("vayu", V.x, V.y + V.r + 17 * k); g.textAlign = "left";
        T.forEach((tp) => box(tp.x, tp.y, tp.w, tp.n, "topic", "rgba(148,163,184,.25)"));
        G.forEach((gr) => box(gr.x, gr.y, gr.w, gr.n, "consumer group", "rgba(96,165,250,.3)"));
      },
    };
  },
});
