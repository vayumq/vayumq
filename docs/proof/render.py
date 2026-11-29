#!/usr/bin/env python3
"""Renders the captured test output in docs/proof/raw/ as terminal-style PNGs (headless Chrome).
The text is the captured output, unedited; lines are only selected (e.g. compiler noise dropped).
    python3 docs/proof/render.py [card ...]"""
import html
import os
import re
import subprocess
import sys
import tempfile

HERE = os.path.dirname(os.path.abspath(__file__))
RAW = os.path.join(HERE, "raw")
MACHINE = "Laptop: ASUS Vivobook X1504ZA · Intel Core i3-1215U (6 cores / 8 threads) · 15 GiB RAM · NVMe SSD · Linux 7.0 · shared machine, other jobs running"

FG = {30: "#4b5563", 31: "#f87171", 32: "#4ade80", 33: "#facc15", 34: "#60a5fa", 35: "#c084fc", 36: "#22d3ee", 37: "#e5e7eb",
      90: "#6b7280", 91: "#fca5a5", 92: "#86efac", 93: "#fde68a", 94: "#93c5fd", 95: "#d8b4fe", 96: "#67e8f9", 97: "#f9fafb"}


def xterm256(n):
    if n < 16:
        return FG.get(30 + n if n < 8 else 82 + n, "#e5e7eb")
    if n < 232:
        n -= 16
        v = [0, 95, 135, 175, 215, 255]
        return "#%02x%02x%02x" % (v[n // 36], v[n // 6 % 6], v[n % 6])
    g = 8 + (n - 232) * 10
    return "#%02x%02x%02x" % (g, g, g)


def ansi_to_html(text):
    text = re.sub(r"\x1b\]8;;.*?\x1b\\", "", text)  # OSC 8 hyperlinks
    text = text.replace("\x1b(B", "")
    out, color, bold, dim = [], None, False, False
    for part in re.split(r"(\x1b\[[0-9;]*m)", text):
        m = re.fullmatch(r"\x1b\[([0-9;]*)m", part)
        if m:
            codes = [int(c) for c in m.group(1).split(";") if c] or [0]
            i = 0
            while i < len(codes):
                c = codes[i]
                if c == 0:
                    color, bold, dim = None, False, False
                elif c == 1:
                    bold = True
                elif c == 2:
                    dim = True
                elif c in (22,):
                    bold = dim = False
                elif c == 39:
                    color = None
                elif c in FG:
                    color = FG[c]
                elif c == 38 and i + 2 < len(codes) and codes[i + 1] == 5:
                    color = xterm256(codes[i + 2])
                    i += 2
                i += 1
            continue
        if not part:
            continue
        style = []
        if color:
            style.append(f"color:{color}")
        if bold:
            style.append("font-weight:700")
        if dim:
            style.append("opacity:.6")
        e = html.escape(part)
        out.append(f'<span style="{";".join(style)}">{e}</span>' if style else e)
    return "".join(out)


def highlight(text, rules):
    """Colour plain-text output: rules are (regex, ansi colour code)."""
    for rx, code in rules:
        text = re.sub(rx, lambda m: f"\x1b[{code}m{m.group(0)}\x1b[0m", text, flags=re.M)
    return text


def read(name):
    with open(os.path.join(RAW, name), encoding="utf-8", errors="replace") as f:
        return f.read()


def when(name):
    return read(name).splitlines()[0].strip().replace("T", " ")[:19] + " IST"


def card(title, command, body, note, date):
    return f"""<!doctype html><html><head><meta charset="utf-8"><style>
@font-face {{ font-family: JB; src: local('JetBrains Mono'), local('DejaVu Sans Mono'); }}
body {{ margin:0; background:#eef1f5; padding:36px; font-family: Inter, 'Segoe UI', sans-serif; width: 1128px; }}
.win {{ background:#0d1117; border-radius:14px; box-shadow: 0 24px 60px rgba(15,23,42,.28), 0 0 0 1px rgba(15,23,42,.6); overflow:hidden; }}
.bar {{ display:flex; align-items:center; gap:8px; padding:13px 16px; background:#161b22; border-bottom:1px solid #21262d; }}
.dot {{ width:12px; height:12px; border-radius:50%; }}
.t {{ color:#c9d1d9; font-size:13px; font-weight:600; margin-left:10px; }}
.t span {{ color:#8b949e; font-weight:400; }}
pre {{ margin:0; padding:18px 22px 20px; color:#d1d5db; font: 13px/1.55 'JetBrains Mono','DejaVu Sans Mono',monospace; white-space:pre-wrap; overflow-wrap:anywhere; }}
.cmd {{ color:#ff9933; }} .cmd b {{ color:#8b949e; font-weight:400; }}
.foot {{ display:flex; justify-content:space-between; gap:16px; padding:11px 18px; border-top:1px solid #21262d; background:#0f141a; color:#8b949e; font-size:11.5px; }}
.foot b {{ color:#c9d1d9; font-weight:600; }}
.brand {{ color:#ff9933; font-weight:700; white-space:nowrap; }}
</style></head><body><div class="win">
<div class="bar"><div class="dot" style="background:#ff5f57"></div><div class="dot" style="background:#febc2e"></div><div class="dot" style="background:#28c840"></div>
<div class="t">{html.escape(title)} <span>— {html.escape(note)}</span></div></div>
<pre><span class="cmd"><b>$</b> {html.escape(command)}</span>
{body}</pre>
<div class="foot"><div><b>Ran {html.escape(date)}</b> · {html.escape(MACHINE)}</div><div class="brand">vayumq proof</div></div>
</div></body></html>"""


def lines_between(text, start_rx, drop_rx=None):
    out, on = [], False
    for ln in text.splitlines():
        if not on and re.search(start_rx, re.sub(r"\x1b\[[0-9;]*m|\x1b\(B", "", ln)):
            on = True
        if on and not (drop_rx and re.search(drop_rx, re.sub(r"\x1b\[[0-9;]*m|\x1b\(B", "", ln))):
            out.append(ln)
    return "\n".join(out).strip("\n")


def main():
    cards = {}
    t = read("cargo-test.ansi")
    cards["cargo-test"] = card("cargo test --release", "CARGO_INCREMENTAL=0 cargo test --release",
                               ansi_to_html(lines_between(t, r"Running unittests", r"^exit=|^\s*$")), "unit + fuzz tests", when("cargo-test.date"))
    f = read("fuzz.ansi")
    cards["fuzz"] = card("protocol fuzzing", "cargo test --release --test fuzz -- --nocapture",
                         ansi_to_html(highlight(lines_between(f, r"Running tests/fuzz", r"^exit=|^\s*$"), [(r"PASS", "1;32")])),
                         "random, truncated, oversized and mutated Kafka frames", when("fuzz.date"))
    c = read("compat.txt")
    c = "\n".join(l for l in c.splitlines() if not l.startswith(("exit=", "user\t", "sys\t")))
    cards["compat"] = card("client compatibility matrix", "BOOTSTRAP=localhost:9592 compat/run.sh",
                           ansi_to_html(highlight(c, [(r"\bPASS\b", "1;32"), (r"\bFAIL(ED)?\b", "1;31"), (r"^OK\b", "1;32")])),
                           "5 real Kafka clients in Docker vs a running VayuMQ", when("compat.date"))
    k = read("crash.txt")
    k = "\n".join(l for l in k.splitlines() if not l.startswith(("exit=", "user\t", "sys\t", "%")))
    cards["crash"] = card("crash test", "KILLS=5 tests/crash.sh",
                          ansi_to_html(highlight(k, [(r"^PASS:", "1;32"), (r"lost=0|duplicated=0", "32"), (r"kill +\d+/\d+", "33")])),
                          "kill -9 the broker under an idempotent acks=all producer", when("crash.date"))
    b = read("bench.txt") + "\n$ vayu bench -b localhost:9592 --topic vayu-bench-e2e --throughput 50000 --consumers 2 --duration 30 --warmup 5\n" + read("bench-e2e.txt")
    b = "\n".join(l for l in b.splitlines() if not l.startswith("exit="))
    b = highlight(b, [(r"^\$ .*", "38;5;208"), (r"[\d.]+ records/sec \([\d.]+ MB/sec\)", "1;36"), (r"p99 [\d.]+", "1;33")])
    load = read("bench.date").splitlines()[1].split("load average:")[-1].strip()
    cards["bench"] = card("vayu bench", "vayu bench -b localhost:9592 --num-records 1000000 --record-size 1024 --producers 1 --acks all",
                          ansi_to_html(b), f"PRELIMINARY · load average {load} at start", when("bench.date"))
    n = read("connect.txt")
    n = "\n".join(l for l in n.splitlines() if not l.startswith(("exit=", "user\t", "sys\t")))
    cards["connect"] = card("Kafka Connect end to end", "BOOTSTRAP=localhost:9592 docs/proof/connect.sh",
                            ansi_to_html(highlight(n, [(r"^PASS:", "1;32"), (r"cleanup.policy=compact", "36"), (r"^\d\.", "33")])),
                            "apache/kafka:4.3.1 Connect worker, distributed mode", when("connect.date"))
    d = read("debezium.txt")
    d = "\n".join(l for l in d.splitlines() if not l.startswith(("exit=", "user\t", "sys\t")))
    cards["debezium"] = card("Debezium CDC end to end", "docs/proof/debezium.sh",
                             ansi_to_html(highlight(d, [(r"^PASS:", "1;32"), (r"^\s+ok\b", "32"), (r"FAIL", "1;31"), (r"^\d\.", "33")])),
                             "Debezium 3.7.1 PostgreSQL + MySQL connectors on Kafka Connect", when("debezium.date"))
    only = sys.argv[1:]  # e.g. `render.py debezium` renders just that card
    cards = {k: v for k, v in cards.items() if not only or k in only}
    exe = "google-chrome"
    with tempfile.TemporaryDirectory() as tmp:
        for name, page in cards.items():
            src = os.path.join(tmp, name + ".html")
            with open(src, "w") as fh:
                fh.write(page)
            png = os.path.join(HERE, name + ".png")
            # tall window, then trim the empty background at the bottom
            subprocess.run([exe, "--headless=new", "--disable-gpu", "--hide-scrollbars", f"--user-data-dir={tmp}/u", "--force-device-scale-factor=2",
                            "--window-size=1200,3000", f"--screenshot={png}", "file://" + src], check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            trim(png)
            print("wrote", png)


def trim(png):
    """Crop the uniform page background below the card (needs Pillow, else keep as is)."""
    try:
        from PIL import Image
    except ImportError:
        return
    im = Image.open(png).convert("RGB")
    w, h = im.size
    bg = im.getpixel((w // 2, h - 1))
    y = h - 1
    while y > 0 and all(sum(abs(a - b) for a, b in zip(im.getpixel((x, y)), bg)) < 24 for x in range(0, w, 7)):
        y -= 1
    im.crop((0, 0, w, min(h, y + 56))).save(png, optimize=True)


if __name__ == "__main__":
    main()
