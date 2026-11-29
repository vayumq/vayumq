// The three cuts. Times inside captures (from, cam) are seconds into each capture; cam points are
// [x, y, zoom] in console pixels (1920x1080), zoom 1 = the whole page.
import { arch, coldOpen, consoleTour, counters, endCard, hero, kinetic, problem, proofWall, split, terminal } from "./scenes.js";

// Terminal + console side by side, on one clock: k6b-crash runs ~0.6 s ahead of the terminal
// recording ("Reconnecting" ~1 s after the kill at 10.5 s, live again once recovery finished).
// warp maps scene time -> recording time; keys skip the waits, the bytes shown are what was printed.
const CRASH = (land) => ({ cast: "crash", cols: 110, rows: 26, shot: "k6b-crash", from: 0.6,
  cam: land ? [[0, [770, 540, 1]], [30, [800, 520, 1.1]]] : [[0, [760, 330, 1.7]], [30, [780, 340, 1.8]]] });
const CRASH_T = { dur: 10.5, warp: [[0, 3.6], [1.4, 6.6], [2.2, 8.9], [3.1, 10.6], [4.3, 13.9], [5.1, 16.6], [5.4, 19.5], [6.4, 22.6], [7.4, 26.0], [8.0, 29.8], [8.2, 38.5], [10.5, 39.2]] };
const CRASH_D = { dur: 30, warp: [[0, 0], [13, 13.9], [15.5, 16.6], [16.5, 19.5], [19.5, 22.7], [23, 27.8], [25, 30.6], [25.6, 38.5], [30, 39.2]] };
// CDC: k7-cdc runs ~0.3 s ahead of the terminal (the INSERT row shows up as psql prints INSERT 0 1).
const CDC = (land) => ({ cast: "cdc", cols: 110, rows: 26, shot: "k7-cdc", from: 0.3,
  cam: land ? [[0, [1000, 380, 1.15]], [12, [1000, 400, 1.3]]] : [[0, [900, 380, 2.1]], [12, [920, 390, 2.2]]] });
const CDC_T = { dur: 9, warp: [[0, 2.6], [1.4, 6.3], [2.2, 9.4], [3.6, 14.2], [5.0, 18.3], [6.0, 22.5], [7.0, 24.6], [7.4, 29.3], [7.6, 31.9], [9, 32]] };
const CDC_D = { dur: 24, warp: [[0, 0], [22, 30.0], [22.5, 31.9], [24, 32]] };

const fmt = (n) => n.toLocaleString("en-US");
const crashChips = (N, a) => [
  { text: "kill -9: the broker is gone mid-write", at: a[0], until: a[1] },
  { text: "restarted: segments recovered from disk", at: a[2], until: a[3] },
  { text: `${fmt(N.crash_on_screen.acked)} acked · ${fmt(N.crash_on_screen.found)} found · ${N.crash_on_screen.lost} lost`, at: a[4] },
];
const cdcChips = (N, a) => [
  { text: "INSERT and UPDATE in psql arrive as events", at: a[0], until: a[1] },
  { text: `${fmt(N.cdc.events)} events checked · ${N.cdc.missed} missed · ${N.cdc.duplicated} duplicated`, at: a[2] },
];
const M = (n) => `${(n / 1e6).toFixed(1)}M`;

// shared camera moves over the real console
const tourSegs = (N, land, long = false) => [
  { shot: "k1-overview", from: 6, len: long ? 9 : 6.2,
    cam: [[0, [960, 540, 1]], [1.4, [960, 540, 1]], [long ? 8 : 6.2, land ? [1080, 440, 1.5] : [1000, 440, 2.6], (k) => 1 - (1 - k) ** 3]],
    chips: [{ text: `${M(N.load.records)} records written · Indian e-commerce load`, at: 1.6 }] },
  { shot: "k1-overview", from: 14, len: long ? 6 : 4.4,
    cam: [[0, land ? [700, 692, 1.7] : [380, 692, 3.0]], [long ? 6 : 4.4, land ? [1250, 692, 1.7] : [1500, 692, 3.0]]],
    chips: [{ text: "fsync before every ack", at: 1.0 }] },
  ...(long ? [{ shot: "k2-topics", from: 12, len: 6, cam: [[0, [1080, 800, 1.25]], [6, [1080, 880, 1.45]]],
    chips: [{ text: "clickstream: 12 partitions, a group reading each one", at: 0.8 }] }] : []),
  ...(long ? [{ shot: "k3-messages", from: 10, len: 6,
    cam: [[0, [1250, 560, 1.45]], [6, [1300, 520, 1.8]]],
    chips: [{ text: "live tail of payments: card numbers already masked", at: 0.8 }] }] : []),
  { shot: "k3b-detail", from: 7.2, len: long ? 6 : 4.6,
    cam: [[0, land ? [1450, 520, 1.5] : [1500, 520, 2.6]], [long ? 6 : 4.6, land ? [1520, 520, 1.85] : [1530, 530, 3.0]]],
    chips: [{ text: "UPI IDs and card numbers masked on the server", at: 0.8 }] },
  { shot: "k4-groups", from: 13, len: long ? 6 : 4.4,
    cam: [[0, land ? [1000, 330, 1.35] : [700, 300, 2.4]], [long ? 6 : 4.4, land ? [1000, 400, 1.6] : [1100, 380, 2.4]]],
    chips: [{ text: "fraud-scoring is falling behind, and the console says so", at: 0.8 }] },
  ...(long ? [{ shot: "k5-schedule", from: 3, len: 6, cam: [[0, [1080, 400, 1.2]], [6, [1080, 440, 1.4]]],
    chips: [{ text: "failed payments retried in 30 s, 60 s, 120 s via vayu.schedule", at: 0.8 }] }] : []),
];

const kafkaSegs = (land, len) => [
  { shot: "k8-kafka", from: 8, len, cam: [[0, [960, 540, 1]], [1.0, [960, 540, 1]], [len, land ? [1100, 340, 1.4] : [1350, 260, 2.6]]],
    chips: [{ text: "the same console, pointed at Apache Kafka 4.3.1", at: 1.2 }] },
];

export const CUTS = {
  trailer(ctx) {
    const { N, land } = ctx;
    return [
      coldOpen({ dur: 7 }),
      problem({ dur: 8.4 }),
      kinetic({ dur: 4.6 }),
      terminal({ cast: "start", dur: 6.2, cols: 132, rows: 32, font: 16, k: "Install", t: "One command. The breeze is the banner.",
        warp: [[0, 0.2], [0.5, 0.5], [3.4, 3.4], [6.2, 4.0]] }),
      consoleTour({ k: "Real load", t: "Millions of orders, payments and clicks.", segs: tourSegs(N, land) }),
      split({ ...CRASH(land), ...CRASH_T, chips: crashChips(N, [3.2, 5.2, 5.5, 7.8, 8.3]),
        k: "Proof", t: "kill -9 in the middle of writing." }),
      counters({ dur: 4.8 }),
      split({ ...CDC(land), ...CDC_T, chips: cdcChips(N, [3.6, 7.2, 7.6]),
        k: "Built-in CDC", t: "Postgres rows become events. No Connect cluster." }),
      consoleTour({ k: "Works with what you have", t: "A modern console for your existing Kafka too.", segs: kafkaSegs(land, 5.8) }),
      arch({ dur: 6.4 }),
      proofWall({ dur: 6.6 }),
      endCard({ dur: 6 }),
    ];
  },

  demo(ctx) {
    const { N, land } = ctx;
    return [
      coldOpen({ dur: 7 }),
      problem({ dur: 10, cap: { k: "The problem", t: "Streams, CDC, delayed jobs and a UI usually mean four systems to run.", until: 5.6 } }),
      kinetic({ dur: 5 }),
      terminal({ cast: "start", dur: 9, cols: 132, rows: 32, font: 16,
        warp: [[0, 0.2], [0.6, 0.6], [3.4, 3.4], [9, 4.0]],
        cap: { k: "1 · Start", t: "vayu start --console", d: "One process: Kafka API on one port, the web console on another. Data is fsynced before every ack." } }),
      consoleTour({ segs: tourSegs(N, land, true),
        cap: { k: "2 · Real load", t: `${M(N.load.records)} records from an Indian e-commerce workload`,
          d: "Orders, UPI and card payments, clickstream, compacted customer profiles, scheduled payment retries, five consumer groups." } }),
      split({ ...CRASH(land), ...CRASH_D, chips: crashChips(N, [10.6, 15, 16.8, 22, 25.8]),
        cap: { k: "3 · Crash", t: "kill -9 while an acks=all producer is writing", d: "Restart, then read every record back and compare with every ack." } }),
      counters({ dur: 6, cap: null }),
      split({ ...CDC(land), ...CDC_D, chips: cdcChips(N, [10.3, 16.5, 22.8]),
        cap: { k: "4 · Built-in CDC", t: "vayu cdc add: Postgres changes as Debezium-style events", d: "Snapshot, then every committed insert, update and delete, exactly once." } }),
      consoleTour({ segs: kafkaSegs(land, 9),
        cap: { k: "5 · Any Kafka", t: "vayu console -b apache-kafka=localhost:9493", d: "The same console as a standalone app for Apache Kafka clusters." } }),
      arch({ dur: 9, cap: { k: "6 · Inside", t: "Kafka wire protocol in, durable segments on disk", d: "Listeners, a pipelined handler, storage, groups, scheduler and compaction in one Rust process." } }),
      proofWall({ dur: 9, cap: null }),
      endCard({ dur: 7 }),
    ];
  },

  hero() {
    return [hero({ dur: 8 })];
  },
};
