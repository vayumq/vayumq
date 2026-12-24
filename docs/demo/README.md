# Launch video, walkthrough and README hero

The `.mp4` videos are not kept in git (they would bloat every clone); they are attached to the
[GitHub releases](https://github.com/vayumq/vayumq/releases) and can be rebuilt with `src/` below.

| File | What | Size, length |
|---|---|---|
| `trailer.mp4` | launch trailer, 1920x1080, 60 fps, H.264, silent | 13.9 MB, 1:29 |
| `trailer-square.mp4` | the same cut laid out for 1080x1080, 60 fps | 7.8 MB, 1:29 |
| `trailer-vertical.mp4` | the same cut laid out for 1080x1920, 60 fps | 9.5 MB, 1:29 |
| `demo.mp4` | product walkthrough with captions, 1920x1080, 30 fps, silent | 17.0 MB, 2:43 |
| `hero.webp`, `hero.gif` | 8 s seamless loop at the top of the README (1200x480 25 fps / 900x360 15 fps) | 1.2 MB / 0.4 MB |
| `numbers.json` | every number shown on screen, with the file and command it came from | |
| `captures/*.cast` | the terminal sessions, recorded byte for byte (asciicast v2) | |
| `src/` | everything needed to shoot and render again | |

Nothing in the videos is mocked. The console footage is the real `vayu` web console recorded while
the broker carried an Indian e-commerce workload; the terminal footage is the real output of the
commands shown, replayed in xterm.js; every number on a title card is read from `numbers.json`,
which `src/collect_numbers.py` builds from the run's own output files.

The videos show the web console and Postgres CDC that were built into the broker until 0.5.
`shoot.sh` uses `vayu start --console` and `vayu cdc`, so it needs a 0.5 or older `vayu`.

## What was run (`src/shoot/shoot.sh`)

1. **Banner:** `vayu start --console 127.0.0.1:9480` on an empty data dir, recorded in a 132x32
   pseudo-terminal (`src/record.py`).
2. **Load** (`src/workload.py`, confluent-kafka, acks=all): topics `orders`, `payments` (UPI, card,
   netbanking, COD), `clickstream` (12 partitions), `customer.profiles` (compacted),
   `payment.retries`; 4 % of payments fail and are retried through `vayu.schedule` 30, 60 or 120 s
   later. Five consumer groups; `fraud-scoring` is throttled so it falls behind. A 15 s flat-out
   backfill, then a steady ~30k records/s while the console is recorded.
3. **Console captures** (`src/capture.mjs`): headless Chrome, CDP `Page.startScreencast`,
   1920x1080 (overview at devicePixelRatio 1 for smooth motion, tables at 2). Server-side masking
   rules (`src/shoot/console.toml`) hide `vpa`, `card` and `phone`.
4. **Crash:** `tests/crash.py` produces numbered records with an idempotent acks=all producer and
   logs every ack; the broker is `kill -9`ed on screen, restarted, and the topic is read back.
5. **CDC:** Postgres 17 (`wal_level=logical`), `vayu cdc add store ...`, inserts/updates in psql,
   then 100 transactions of inserts, 5,000 updates and 1,000 deletes; `cdc_verify.py` counts the
   events per operation and checks the `vayu-cdc-pos` header for duplicates.
6. **Proof reruns:** `vayu bench` (1 KiB, acks=all), `compat/run.sh` against the demo broker,
   `tests/crash.sh` with 5 kills (prebuilt binary instead of `cargo build`),
   `cargo test --release --test fuzz`.
7. **Apache Kafka®:** `apache/kafka:4.3.1` with a smaller load, and
   `vayu console -b apache-kafka=localhost:9493` recorded the same way.

The Debezium figures (19/19 Postgres, 21/21 MySQL) come from the repository's own proof run
(`docs/proof/raw/debezium.txt`, 2026-11-28); they were not rerun for the video (it needs a MySQL
image that is not on the build machine). `numbers.json` marks this with `"rerun_for_video": false`.

## Re-render

Needs Docker, Node 24, Google Chrome and Python 3 (Linux; tested on Chrome 158).

```sh
cd docs/demo/src
npm ci                                         # puppeteer-core, xterm.js, IBM Plex Mono
VAYU=../../../target/release/vayu shoot/shoot.sh   # ~15 min; console frames go to /var/tmp/vayu-video/caps
python3 collect_numbers.py                             # -> ../numbers.json
node render.mjs trailer 1920 1080 60 ../trailer.mp4 --crf 22
node render.mjs trailer 1080 1080 60 ../trailer-square.mp4 --crf 23
node render.mjs trailer 1080 1920 60 ../trailer-vertical.mp4 --crf 23
node render.mjs demo 1920 1080 30 ../demo.mp4 --crf 24
node render.mjs hero 1200 480 25 ../hero.webp --q 90   # lower quality shows a seam at the loop point
node render.mjs hero 900 360 15 ../hero.gif
node render.mjs trailer 1920 1080 --stills /tmp/stills 3 20 45   # check single frames
```

Ports used by the shoot: broker 9492, console 9480, Apache Kafka 9493, Postgres 55462, crash test
9494. The console frames are not kept in the repository (about 1 GB); `shoot.sh` recreates them.
Without a new shoot, only the text and motion can be changed; the camera moves over captures are
in `src/stage/cuts.js` (`cam: [[t, [x, y, zoom]], ...]` in console pixels).

### How the renderer works

`src/stage/` is a plain HTML page: every element's position, opacity and drawing is a pure
function of time `t`. `render.mjs` serves it, sets `t` for each frame (`window.__seek`), takes a PNG
over CDP and pipes the frames into ffmpeg. Scenes (`scenes.js`) lay themselves out for 16:9, square
and 9:16 from the frame size; the cuts (`cuts.js`) list the scenes and their timing. Terminal
recordings are fed to xterm.js (WebGL renderer, so the block-character banner is drawn exactly);
the `warp` keys shorten waits but never change what was printed.

Chrome runs with software compositing (`--disable-gpu-compositing`): with SwiftShader GPU
compositing, sequential seeks left stale layers in some frames.

## Design

Ink `#0F172A` background, slate type, saffron `#FFC46B → #FF9933 → #E8590C` only for the breeze
and brand accents. IBM Plex Sans (the console's own font) and IBM Plex Mono; the logo wordmark keeps
Inter as in `assets/logo.svg`. One easing family (power curves, no overshoot), one entrance (rise +
fade), a fixed type scale (kicker 17, title 40–50, display 104, captions 30/21 at 1080p). Depth comes
from layered windows and shadows, a faint dot grid and a vignette, not glow. No music: the videos
are silent.

## Tools and licenses

| Tool | Version | License | Use |
|---|---|---|---|
| puppeteer-core | 25.19.0 | Apache-2.0 | drives Chrome for captures and rendering |
| @xterm/xterm, @xterm/addon-webgl | 6.0.0, 0.19.0 | MIT | replays terminal recordings |
| IBM Plex Sans (`ui/plex-sans.woff2`), @fontsource/ibm-plex-mono | 5.3.0 | OFL-1.1 | type |
| Inter (system font) | | OFL-1.1 | logo wordmark only |
| ffmpeg, Docker image `jrottenberg/ffmpeg:7.1-ubuntu` (`sha256:292a972c…`) | 7.1 | LGPL/GPL (libx264 GPL) | encoding only; not shipped |
| Google Chrome | 158 | proprietary, free to use | headless browser |
| confluent-kafka (Python) | 2.16.2 | Apache-2.0 | workload, crash test (same pin as `compat/`) |

Motion Canvas and Revideo (both MIT) were considered. Both render through their own editor/Vite
pipeline and bundle their own ffmpeg; driving the console captures and xterm.js frame-exactly was
simpler with one deterministic page and CDP, so neither is used. Remotion is not used.

## Found while making this

Compressed batches (lz4, gzip, snappy, zstd) to `vayu.schedule` were refused as corrupt, so the
producer retried until it timed out; plain topics were not affected. **Fixed:** scheduled-topic
validation and its ACL check now decode every codec (test `compressed_batches_are_scheduled`, plus
10,000 records over all codecs from confluent-kafka acked and delivered). `workload.py` still uses an
uncompressed producer for scheduled records, which is fine either way.
