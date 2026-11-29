// Stage: builds one cut (trailer, demo, hero) at the requested size and exposes window.__seek(t)
// for render.mjs. Scenes overlap by their own fades; every active scene is updated each frame.
import { CUTS } from "./cuts.js";

const q = new URLSearchParams(location.search);
const W = +q.get("w") || 1920, H = +q.get("h") || 1080;
const stage = document.getElementById("stage");
Object.assign(stage.style, { width: W + "px", height: H + "px" });

const N = await (await fetch("/numbers.json")).json();
await document.fonts.load('600 40px "Plex Sans"');
await document.fonts.load('400 20px "Plex Mono"');
await document.fonts.load('500 20px "Plex Mono"');
await document.fonts.load('800 60px "Inter"').catch(() => {});

const ctx = { W, H, N, portrait: H > W * 1.2, square: Math.abs(H - W) < 10, u: Math.min(W, H) / 1080, cut: q.get("cut") || "trailer" };
ctx.land = !ctx.portrait && !ctx.square;
const list = CUTS[ctx.cut](ctx);
let at = 0;
const scenes = [];
for (const s of list) {
  const root = document.createElement("div");
  root.className = "scene";
  stage.append(root);
  const start = s.at ?? at;
  const inst = await s.build(root, ctx);
  scenes.push({ start, end: start + s.dur, root, inst, s });
  at = start + s.dur - (s.overlap || 0);
}
const duration = Math.max(...scenes.map((s) => s.end));

window.__duration = duration;
window.__scenes = scenes.map((s) => [s.s.name || "", +s.start.toFixed(2), +s.end.toFixed(2)]);
window.__seek = async (t) => {
  for (const sc of scenes) {
    const on = t >= sc.start && t < sc.end;
    sc.root.style.display = on ? "block" : "none";
    if (on) await sc.inst.update(t - sc.start, sc.end - sc.start);
  }
  // let the compositor commit this state before the screenshot is taken
  await new Promise((r) => requestAnimationFrame(() => requestAnimationFrame(r)));
};
window.__ready = true;
