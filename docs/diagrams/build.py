#!/usr/bin/env python3
"""VayuMQ architecture diagrams: writes docs/diagrams/<name>.svg (light) and <name>-dark.svg,
then PNGs (2x) with headless Chrome.   python3 docs/diagrams/build.py [--no-png]

Every box names the code it describes; keep them in sync with src/ when the code changes."""
import html
import os
import subprocess
import sys
import tempfile

OUT = os.path.dirname(os.path.abspath(__file__))
W = 1200
FONT = "Inter, 'Segoe UI', Helvetica, Arial, sans-serif"
MONO = "'JetBrains Mono', 'DejaVu Sans Mono', Menlo, monospace"

# fill, stroke, text, per colour; light then dark
COLORS = {
    "blue": (("#EFF6FF", "#93C5FD", "#1D4ED8"), ("#0F1D33", "#2F5DA8", "#93C5FD")),
    "green": (("#ECFDF5", "#86EFAC", "#15803D"), ("#0B2419", "#22804B", "#86EFAC")),
    "amber": (("#FFFBEB", "#FCD34D", "#B45309"), ("#2A2008", "#9A6B0E", "#FCD34D")),
    "purple": (("#F5F3FF", "#C4B5FD", "#6D28D9"), ("#1C1530", "#6448B5", "#C4B5FD")),
    "pink": (("#FDF2F8", "#F9A8D4", "#BE185D"), ("#2B1020", "#A53A73", "#F9A8D4")),
    "teal": (("#F0FDFA", "#5EEAD4", "#0F766E"), ("#082624", "#1C8C80", "#5EEAD4")),
    "slate": (("#F8FAFC", "#CBD5E1", "#334155"), ("#141B28", "#3A475C", "#CBD5E1")),
    "saffron": (("#FFF7ED", "#FDBA74", "#C2410C"), ("#2B1A0B", "#B4561A", "#FDBA74")),
    "red": (("#FEF2F2", "#FCA5A5", "#B91C1C"), ("#2B1111", "#A33A3A", "#FCA5A5")),
}
THEME = {
    False: dict(bg="#FFFFFF", ink="#0F172A", muted="#64748B", card="#FFFFFF", line="#475569", hair="#E2E8F0", code="#F1F5F9"),
    True: dict(bg="#0B1020", ink="#F1F5F9", muted="#94A3B8", card="#111827", line="#94A3B8", hair="#1F2937", code="#1A2233"),
}

ICONS = {  # 24x24 line icons, drawn with the current stroke
    "server": '<rect x="3" y="4" width="18" height="7" rx="2"/><rect x="3" y="13" width="18" height="7" rx="2"/><path d="M7 7.5h.01M7 16.5h.01"/>',
    "disk": '<ellipse cx="12" cy="5.5" rx="8" ry="3"/><path d="M4 5.5v13c0 1.7 3.6 3 8 3s8-1.3 8-3v-13"/><path d="M4 12c0 1.7 3.6 3 8 3s8-1.3 8-3"/>',
    "lock": '<rect x="4" y="10.5" width="16" height="10.5" rx="2.5"/><path d="M8 10.5V7a4 4 0 0 1 8 0v3.5"/><path d="M12 14.5v3"/>',
    "user": '<circle cx="12" cy="8" r="4"/><path d="M4 21c1.2-4 4.3-6 8-6s6.8 2 8 6"/>',
    "users": '<circle cx="9" cy="8" r="3.5"/><path d="M2.5 20c.9-3.4 3.4-5.2 6.5-5.2s5.6 1.8 6.5 5.2"/><path d="M15.5 4.8a3.5 3.5 0 0 1 0 6.4M17.5 14.9c2 .6 3.4 2.3 4 5.1"/>',
    "clock": '<circle cx="12" cy="12" r="9"/><path d="M12 7v5l3.5 2"/>',
    "gear": '<circle cx="12" cy="12" r="3.2"/><path d="M12 2.5v3M12 18.5v3M2.5 12h3M18.5 12h3M5.3 5.3l2.1 2.1M16.6 16.6l2.1 2.1M5.3 18.7l2.1-2.1M16.6 7.4l2.1-2.1"/>',
    "file": '<path d="M14 3H7a2 2 0 0 0-2 2v14a2 2 0 0 0 2 2h10a2 2 0 0 0 2-2V8z"/><path d="M14 3v5h5M9 13h6M9 17h6"/>',
    "chart": '<path d="M4 20V10M10 20V4M16 20v-7M22 20H2"/>',
    "bolt": '<path d="M13 2 4 14h7l-1 8 9-12h-7z"/>',
    "shield": '<path d="M12 3 4 6v6c0 4.5 3.4 8.3 8 9 4.6-.7 8-4.5 8-9V6z"/><path d="m8.5 12 2.5 2.5 4.5-5"/>',
    "terminal": '<rect x="2.5" y="4" width="19" height="16" rx="2.5"/><path d="m6.5 9 3 3-3 3M12 15h5"/>',
    "bot": '<rect x="4" y="7" width="16" height="12" rx="3"/><path d="M12 3v4M9 12h.01M15 12h.01M9 15.5h6"/>',
    "globe": '<circle cx="12" cy="12" r="9"/><path d="M3 12h18M12 3c2.5 2.6 3.8 5.6 3.8 9s-1.3 6.4-3.8 9c-2.5-2.6-3.8-5.6-3.8-9S9.5 5.6 12 3z"/>',
    "layers": '<path d="m12 3 9 5-9 5-9-5z"/><path d="m3 13 9 5 9-5"/>',
    "check": '<circle cx="12" cy="12" r="9"/><path d="m8 12.5 2.8 2.8L16.5 9.5"/>',
    "key": '<circle cx="7.5" cy="14.5" r="4.5"/><path d="m11 11 9-9M17 5l2.5 2.5M14.5 7.5 17 10"/>',
    "list": '<path d="M9 6h12M9 12h12M9 18h12M4 6h.01M4 12h.01M4 18h.01"/>',
    "filter": '<path d="M3 4h18l-7 8.5V19l-4 2v-8.5z"/>',
    "swap": '<path d="M4 8h14l-3.5-3.5M20 16H6l3.5 3.5"/>',
    "pulse": '<path d="M2 12h4l2.5-6 4.5 12 2.5-6H22"/>',
    "send": '<path d="M21 3 10 14M21 3l-7 18-4-7-7-4z"/>',
    "inbox": '<path d="M3 13h5l1.5 3h5l1.5-3h5"/><path d="M5.5 5h13L21 13v6a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2v-6z"/>',
    "cpu": '<rect x="5" y="5" width="14" height="14" rx="2"/><rect x="9" y="9" width="6" height="6"/><path d="M9 2v3M15 2v3M9 19v3M15 19v3M2 9h3M2 15h3M19 9h3M19 15h3"/>',
    "search": '<circle cx="11" cy="11" r="7"/><path d="m20 20-4-4"/>',
    "bug": '<rect x="7" y="7" width="10" height="13" rx="5"/><path d="M12 11v9M7 12H3M21 12h-4M7 17H4M20 17h-3M9 7.5 7.5 4M15 7.5 16.5 4"/>',
    "plug": '<path d="M9 2v5M15 2v5M6 7h12v4a6 6 0 0 1-12 0zM12 17v5"/>',
    "skull": '<path d="M12 3a8 8 0 0 0-5 14.2V20h10v-2.8A8 8 0 0 0 12 3z"/><circle cx="9" cy="11.5" r="1.6"/><circle cx="15" cy="11.5" r="1.6"/><path d="M10.5 20v-2M13.5 20v-2"/>',
}


def esc(s):
    return html.escape(str(s), quote=True)


class D:
    def __init__(self, name, title, subtitle, h, source):
        self.name, self.title, self.subtitle, self.h, self.source = name, title, subtitle, h + 24, source  # +24: footer line
        self.ops = []  # callables(dark) -> svg

    def add(self, f):
        self.ops.append(f)

    # -- primitives ---------------------------------------------------------------------------
    def panel(self, x, y, w, h, color, label=None, icon=None, rx=18):
        def f(dark):
            fill, stroke, text = COLORS[color][dark]
            s = f'<rect x="{x}" y="{y}" width="{w}" height="{h}" rx="{rx}" fill="{fill}" stroke="{stroke}" stroke-width="1.5"/>'
            if label:
                tx = x + 18
                if icon:
                    s += icon_svg(icon, x + 16, y + 13, 18, text)
                    tx = x + 42
                s += f'<text x="{tx}" y="{y + 28}" font-size="13" font-weight="700" letter-spacing="0.6" fill="{text}">{esc(label.upper())}</text>'
            return s
        self.add(f)

    def box(self, x, y, w, h, color, title, lines=(), icon=None, badge=None, mono_title=False, title_size=15, dashed=False):
        def f(dark):
            t = THEME[dark]
            fill, stroke, text = COLORS[color][dark]
            dash = ' stroke-dasharray="6 5"' if dashed else ""
            s = f'<rect x="{x}" y="{y}" width="{w}" height="{h}" rx="12" fill="{t["card"]}" stroke="{stroke}" stroke-width="1.5"{dash}/>'
            tx = x + 14
            if icon:
                s += f'<rect x="{x + 12}" y="{y + 12}" width="32" height="32" rx="8" fill="{fill}" stroke="{stroke}" stroke-width="1"/>'
                s += icon_svg(icon, x + 18, y + 18, 20, text)
                tx = x + 54
            ty = y + 33 if icon else y + 26
            fam = f' font-family="{MONO}"' if mono_title else ""
            s += f'<text x="{tx}" y="{ty}" font-size="{title_size}" font-weight="650" fill="{t["ink"]}"{fam}>{rich(title, t, text)}</text>'
            ly = (y + 62) if icon else (y + 48)
            for ln in lines:
                s += f'<text x="{x + 14}" y="{ly}" font-size="12.5" fill="{t["muted"]}">{rich(ln, t, text)}</text>'
                ly += 18
            if badge is not None:
                s += badge_svg(x - 2, y - 2, badge)
            return s
        self.add(f)

    def chip(self, x, y, w, label, color, mono=False, h=30, size=12.5, center=False):
        def f(dark):
            t = THEME[dark]
            fill, stroke, text = COLORS[color][dark]
            fam = f' font-family="{MONO}"' if mono else ""
            anchor, tx = ("middle", x + w / 2) if center else ("start", x + 12)
            return (f'<rect x="{x}" y="{y}" width="{w}" height="{h}" rx="{h / 2 if h <= 32 else 10}" fill="{fill}" stroke="{stroke}" stroke-width="1.2"/>'
                    f'<text x="{tx}" y="{y + h / 2 + 4.5}" font-size="{size}" font-weight="600" fill="{text}" text-anchor="{anchor}"{fam}>{esc(label)}</text>')
        self.add(f)

    def text(self, x, y, s, size=13, weight=400, color="muted", anchor="start", mono=False, italic=False):
        def f(dark):
            t = THEME[dark]
            c = t[color] if color in t else COLORS[color][dark][2]
            fam = f' font-family="{MONO}"' if mono else ""
            it = ' font-style="italic"' if italic else ""
            return f'<text x="{x}" y="{y}" font-size="{size}" font-weight="{weight}" fill="{c}" text-anchor="{anchor}"{fam}{it}>{rich(s, t, c)}</text>'
        self.add(f)

    def arrow(self, pts, label=None, lx=None, ly=None, color=None, dashed=False, both=False, width=2):
        def f(dark):
            t = THEME[dark]
            c = COLORS[color][dark][2] if color else t["line"]
            d = "M" + " L".join(f"{px} {py}" for px, py in pts)
            dash = ' stroke-dasharray="7 6"' if dashed else ""
            mid = "url(#ah-%s)" % (color or "line")
            start = f' marker-start="{mid.replace("ah-", "at-")}"' if both else ""
            s = f'<path d="{d}" fill="none" stroke="{c}" stroke-width="{width}" stroke-linejoin="round" stroke-linecap="round"{dash} marker-end="{mid}"{start}/>'
            if label:
                x = lx if lx is not None else (pts[0][0] + pts[-1][0]) / 2
                y = ly if ly is not None else (pts[0][1] + pts[-1][1]) / 2
                s += pill(x, y, label, t)
            return s
        self.add(f)

    def badge(self, x, y, n):
        self.add(lambda dark: badge_svg(x, y, n))

    def raw(self, f):
        self.add(f)

    # -- output -------------------------------------------------------------------------------
    def render(self, dark):
        t = THEME[dark]
        markers = ""
        for key in ["line"] + list(COLORS):
            c = t["line"] if key == "line" else COLORS[key][dark][2]
            markers += (f'<marker id="ah-{key}" viewBox="0 0 10 10" refX="8.5" refY="5" markerWidth="7" markerHeight="7" orient="auto-start-reverse">'
                        f'<path d="M1 1.2 9 5 1 8.8z" fill="{c}"/></marker>'
                        f'<marker id="at-{key}" viewBox="0 0 10 10" refX="8.5" refY="5" markerWidth="7" markerHeight="7" orient="auto-start-reverse">'
                        f'<path d="M1 1.2 9 5 1 8.8z" fill="{c}"/></marker>')
        body = "".join(op(dark) for op in self.ops)
        cloud = t["ink"] if not dark else "#94A3B8"
        brand = (f'<g transform="translate({W - 178} 38) scale(0.36)">'
                 f'<path mask="url(#gap)" fill="none" stroke="{cloud}" stroke-width="6" stroke-linejoin="round" d="M24 62 H90 A13 13 0 0 0 89 36 A22 22 0 0 0 47 28 A15 15 0 0 0 23 39 A11.5 11.5 0 0 0 24 62 Z"/>'
                 '<g fill="none" stroke="url(#breeze)" stroke-width="7" stroke-linecap="round" stroke-linejoin="round">'
                 '<path d="M56 56 H98 a8.5 8.5 0 1 0 -8.5 -8.5"/><path d="M6 70 H112 a10.5 10.5 0 1 0 -10.5 -10.5"/><path d="M30 83 H84 a6.5 6.5 0 1 1 -6.5 6.5"/></g></g>'
                 f'<text x="{W - 128}" y="65" font-size="24" letter-spacing="-0.5"><tspan font-weight="800" fill="{t["ink"]}">vayu</tspan><tspan font-weight="500" fill="#FF9933">mq</tspan></text>')
        return f'''<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {W} {self.h}" width="{W}" height="{self.h}" font-family="{FONT}">
<title>{esc(self.title)}</title>
<defs>
<linearGradient id="breeze" x1="0" y1="0" x2="1" y2="0"><stop offset="0" stop-color="#FFC46B"/><stop offset=".55" stop-color="#FF9933"/><stop offset="1" stop-color="#E8590C"/></linearGradient>
<linearGradient id="bar" x1="0" y1="0" x2="0" y2="1"><stop offset="0" stop-color="#FFC46B"/><stop offset=".55" stop-color="#FF9933"/><stop offset="1" stop-color="#E8590C"/></linearGradient>
<mask id="gap" maskUnits="userSpaceOnUse" x="0" y="0" width="128" height="96"><rect width="128" height="96" fill="#fff"/><path d="M56 56 H98" stroke="#000" stroke-width="15" stroke-linecap="round"/></mask>
{markers}
</defs>
<rect width="{W}" height="{self.h}" fill="{t["bg"]}"/>
<rect x="40" y="36" width="7" height="58" rx="3.5" fill="url(#bar)"/>
<text x="62" y="68" font-size="31" font-weight="800" letter-spacing="-0.8" fill="{t["ink"]}">{esc(self.title)}</text>
<text x="63" y="92" font-size="15" fill="{t["muted"]}">{esc(self.subtitle)}</text>
{brand}
{body}
<text x="{W - 40}" y="{self.h - 22}" font-size="11.5" fill="{t["muted"]}" text-anchor="end" font-family="{MONO}">{esc(self.source)}</text>
</svg>
'''


def icon_svg(name, x, y, size, color):
    k = size / 24
    return (f'<g transform="translate({x} {y}) scale({k})" fill="none" stroke="{color}" stroke-width="{1.9 / max(k, 0.75):.2f}" '
            f'stroke-linecap="round" stroke-linejoin="round">{ICONS[name]}</g>')


def badge_svg(x, y, n):
    return (f'<circle cx="{x}" cy="{y}" r="15" fill="url(#breeze)"/><circle cx="{x}" cy="{y}" r="15" fill="none" stroke="#FFFFFF" stroke-opacity=".35" stroke-width="2"/>'
            f'<text x="{x}" y="{y + 5.5}" font-size="15" font-weight="800" fill="#FFFFFF" text-anchor="middle">{n}</text>')


def pill(x, y, label, t):
    w = 7.0 * len(label) + 18
    return (f'<rect x="{x - w / 2}" y="{y - 12}" width="{w}" height="24" rx="12" fill="{t["card"]}" stroke="{t["hair"]}" stroke-width="1.2"/>'
            f'<text x="{x}" y="{y + 4.5}" font-size="12" font-weight="600" fill="{t["muted"]}" text-anchor="middle">{esc(label)}</text>')


def rich(s, t, accent):
    """`code` spans in monospace, **bold** in ink."""
    out, parts = "", str(s).split("`")
    for i, p in enumerate(parts):
        if i % 2:
            out += f'<tspan font-family="{MONO}" font-size="0.93em" fill="{accent}">{esc(p)}</tspan>'
        else:
            bold = p.split("**")
            for j, b in enumerate(bold):
                out += f'<tspan font-weight="700" fill="{t["ink"]}">{esc(b)}</tspan>' if j % 2 else esc(b)
    return out


# =================================================================================================
def overview():
    d = D("01-system-overview", "VayuMQ at a glance", "One process: Kafka wire protocol in, durable segments on disk. Side services share the same engines.", 960,
          "src/main.rs · server.rs · data.rs · group.rs · share.rs · txn.rs · admin.rs · schedule.rs · cluster.rs · auth/ · console.rs · mcp.rs")
    top, hh = 130, 620
    # clients
    d.panel(40, top, 190, hh, "slate", "Clients", "users")
    for i, (n, c) in enumerate([("Java / Kafka CLI", "blue"), ("Python", "green"), ("Go (franz-go)", "teal"), ("Node.js (kafkajs)", "amber"),
                                ("Kafka Connect", "purple"), ("vayu CLI", "saffron"), ("any Kafka client", "slate")]):
        d.chip(58, top + 52 + i * 46, 154, n, c)
    d.text(135, top + 400, "unchanged clients:", 12, 400, "muted", "middle")
    d.text(135, top + 418, "only the bootstrap", 12, 400, "muted", "middle")
    d.text(135, top + 436, "address changes", 12, 400, "muted", "middle")
    # listeners
    d.panel(262, top, 196, hh, "blue", "Listeners", "globe")
    for i, (n, s) in enumerate([("PLAINTEXT", ":9092 default"), ("SSL", "rustls · mTLS"), ("SASL_PLAINTEXT", "PLAIN · SCRAM"), ("SASL_SSL", "TLS + SCRAM")]):
        d.box(278, top + 50 + i * 82, 164, 68, "blue", n, [s], title_size=13.5, mono_title=True)
    d.text(360, top + 395, "`--listen` takes several,", 12, 400, "muted", "middle")
    d.text(360, top + 413, "like Kafka `listeners`", 12, 400, "muted", "middle")
    # connection
    d.panel(490, top, 228, hh, "purple", "Per connection", "cpu")
    d.box(506, top + 50, 196, 150, "purple", "Pipelined handler", ["reader decodes frames in", "order, does appends at once;", "writer sends replies in order", "≤ 64 requests in flight"], icon="swap")
    d.box(506, top + 216, 196, 128, "purple", "Auth gate", ["SASL listeners: only", "ApiVersions + SASL until", "login (30 s, 512 KiB cap)"], icon="lock")
    d.box(506, top + 360, 196, 140, "purple", "Dispatch + ACLs", ["55 Kafka APIs, versions in", "the `SUPPORTED` tables;", "denied parts answered with", "*_AUTHORIZATION_FAILED"], icon="shield")
    # engines
    d.panel(750, top, 222, hh, "green", "Engines", "gear")
    eng = [("Storage engine", "produce · fetch · offsets", "bolt"), ("Consumer groups", "classic + KIP-848 · commits", "users"),
           ("Share groups", "queues · per-record acks", "inbox"), ("Transactions", "exactly-once · LSO", "check"),
           ("Admin", "configs · topics · partitions", "list"), ("Scheduler", "vayu.schedule → topics", "clock"), ("Compaction", "cleaner keeps latest per key", "filter")]
    for i, (n, s, ic) in enumerate(eng):
        d.box(766, top + 46 + i * 80, 190, 74, "green", n, [s], icon=ic, title_size=14)
    # disk
    d.panel(1004, top, 156, hh, "amber", "Disk", "disk")
    for i, (n, s) in enumerate([("<topic>-<p>/", "segments"), (".log", "batches as sent"), (".index", "sparse offsets"), (".timeindex", "time lookups"),
                                ("checkpoint", "recovery point"), ("consumer_", "offsets.log"), ("transaction_", "state.log")]):
        d.box(1016, top + 48 + i * 72, 132, 60, "amber", n, [s], mono_title=True, title_size=12.5)
    # flow arrows
    mid = top + 250
    d.arrow([(230, mid), (262, mid)])
    d.arrow([(458, mid), (490, mid)])
    d.arrow([(718, mid), (750, mid)])
    d.arrow([(972, mid), (1004, mid)])
    d.raw(lambda dark: pill(246, top + hh + 26, "Kafka wire protocol", THEME[dark]))
    d.raw(lambda dark: pill(604, top + hh + 26, "requests, in order", THEME[dark]))
    d.raw(lambda dark: pill(1082, top + hh + 26, "fdatasync before ack", THEME[dark]))
    # side services
    y2 = top + hh + 58
    d.panel(40, y2, 1120, 120, "saffron", "Built in, same binary", "layers")
    side = [("Web console", "`--console` · live traffic over SSE, login", "chart"), ("MCP server", "`--mcp` HTTP or `vayu mcp` stdio", "bot"),
            ("/metrics", "Prometheus text, lock-free counters", "pulse"), ("vayu bench", "load-test any Kafka broker", "terminal")]
    for i, (n, s, ic) in enumerate(side):
        d.box(60 + i * 275, y2 + 40, 260, 66, "saffron", n, [s], icon=ic, title_size=14)
    return d


def write_path():
    d = D("02-write-path", "Write path: from send() to ack", "A produce is acknowledged only after its bytes are fsynced, whatever acks says.", 720,
          "src/server.rs handle() · src/data.rs produce(), Partition::append, make_durable · src/data/validate.rs")
    y1, y2, bw, bh = 150, 400, 236, 150
    xs = [70, 350, 630, 910]
    d.box(xs[0], y1, bw, bh, "slate", "Producer", ["any Kafka client, acks=all", "idempotent by default in", "Java / franz-go"], icon="send")
    steps1 = [("Read frame", ["pipelined reader: length +", "header, ≤ 64 in flight per", "connection, order kept"], "inbox", "purple"),
              ("Decode + authorize", ["kafka-protocol decode;", "ACL: WRITE on the topic,", "denied parts answered 29"], "shield", "blue"),
              ("Validate", ["Kafka 4.x LogValidator rules:", "CRC, magic v2, one batch,", "timestamps, max.message.bytes"], "check", "teal")]
    for i, (t, ls, ic, c) in enumerate(steps1):
        d.box(xs[i + 1], y1, bw, bh, c, t, ls, icon=ic, badge=i + 1)
    for i in range(3):
        d.arrow([(xs[i] + bw, y1 + 75), (xs[i + 1], y1 + 75)])
    steps2 = [("Idempotence", ["producer id + epoch + seq;", "last 5 batches remembered;", "retry → original offset"], "key", "pink"),
              ("Append", ["assign offsets, write batch", "as received to the active", "segment; index every 4 KiB"], "file", "amber"),
              ("Group commit", ["one fdatasync covers every", "append queued behind it,", "then high watermark moves"], "disk", "green"),
              ("Ack", ["reply goes out in request", "order; waiting fetches are", "woken up"], "bolt", "saffron")]
    for i, (t, ls, ic, c) in enumerate(steps2):
        x = xs[3 - i]
        d.box(x, y2, bw, bh, c, t, ls, icon=ic, badge=i + 4)
    d.arrow([(xs[3] + bw / 2, y1 + bh), (xs[3] + bw / 2, y2)], "next")
    for i in range(3):
        d.arrow([(xs[3 - i], y2 + 75), (xs[2 - i] + bw, y2 + 75)])
    d.text(xs[2] + bw / 2, y2 + bh + 28, "batches are stored byte for byte as the client sent them", 12.5, 400, "muted", "middle")
    # note
    d.panel(70, 610, 1076, 74, "saffron", None)
    d.text(96, 642, "**Durability rule.** Every produce fsyncs the partitions it touched before answering (acks=0 just skips the reply).", 14, 400, "ink")
    d.text(96, 664, "Consumers only see offsets below the high watermark = the last fsync, so nothing a client saw can disappear after a crash.", 13, 400, "muted")
    return d


def read_path():
    d = D("03-read-path", "Read path: fetch", "Consumers read whole batches, exactly as stored, up to the last fsynced offset.", 690,
          "src/data.rs fetch(), fetch_once(), Partition::read, Segment::find · src/auth/apis.rs fetch()")
    y1, y2, bw, bh = 150, 390, 236, 150
    xs = [70, 350, 630, 910]
    d.box(xs[0], y1, bw, bh, "slate", "Consumer", ["Fetch: offset per partition,", "max_wait_ms, min_bytes,", "max_bytes"], icon="users")
    s1 = [("Authorize", ["ACL: READ on the topic;", "denied partitions answered", "TOPIC_AUTHORIZATION_FAILED"], "shield", "blue"),
          ("Find the segment", ["binary search on segment", "base offsets; out of range", "→ OFFSET_OUT_OF_RANGE"], "search", "purple"),
          ("Sparse index lookup", ["`.index` floor entry gives a", "file position; scan a few KiB", "to the batch with the offset"], "list", "teal")]
    for i, (t, ls, ic, c) in enumerate(s1):
        d.box(xs[i + 1], y1, bw, bh, c, t, ls, icon=ic, badge=i + 1)
    for i in range(3):
        d.arrow([(xs[i] + bw, y1 + 75), (xs[i + 1], y1 + 75)])
    s2 = [("Read whole batches", ["one pread of up to the byte", "limit (at least one batch);", "stop at the high watermark"], "file", "amber"),
          ("Enough bytes?", ["fewer than min_bytes: park", "on the append signal until", "data arrives or max_wait"], "clock", "pink"),
          ("Response", ["records + high watermark +", "log start offset; client", "decodes batches itself"], "inbox", "green")]
    for i, (t, ls, ic, c) in enumerate(s2):
        d.box(xs[3 - i], y2, bw, bh, c, t, ls, icon=ic, badge=i + 4)
    d.arrow([(xs[3] + bw / 2, y1 + bh), (xs[3] + bw / 2, y2)])
    d.arrow([(xs[3], y2 + 75), (xs[2] + bw, y2 + 75)])
    d.arrow([(xs[2], y2 + 75), (xs[1] + bw, y2 + 75)])
    d.arrow([(xs[1], y2 + 75), (xs[0] + bw, y2 + 75)])
    d.box(xs[0], y2, bw, bh, "slate", "Back to the consumer", ["next fetch starts at the", "last offset + 1"], icon="send")
    d.arrow([(xs[2] + bw - 50, y2), (xs[2] + bw - 50, y2 - 45), (xs[3] + 50, y2 - 45), (xs[3] + 50, y2)], "append or timeout: read again", lx=(xs[2] + xs[3] + bw) / 2, ly=y2 - 45, color="pink", dashed=True)
    d.panel(70, 580, 1076, 70, "teal", None)
    d.text(96, 610, "**ListOffsets** by time uses `.timeindex` (max timestamp → offset) the same way; earliest/latest come straight from memory.", 13.5, 400, "ink")
    d.text(96, 632, "No re-encoding on the way out, no fetch sessions yet (clients send full fetches); reads copy through user space, sendfile later.", 13, 400, "muted")
    return d


def storage():
    d = D("04-storage-layout", "Storage layout on disk", "Kafka-style segment files per partition, plus small files for groups, users and ACLs.", 820,
          "src/data.rs (module docs, Segment, encode_checkpoint) · src/group/offsets.rs · src/auth/mod.rs · src/schedule.rs")
    # tree
    d.panel(40, 130, 470, 640, "slate", "--data-dir (default ./data)", "disk")
    rows = [
        (0, "orders.topic", "uuid, partitions, config overrides", "slate"),
        (0, "orders-0/", "one directory per partition", "amber"),
        (1, "00000000000000000000.log", "sealed segment", "amber"),
        (1, "00000000000000000000.index", "", "amber"),
        (1, "00000000000000000000.timeindex", "", "amber"),
        (1, "00000000000000052817.log", "active segment (appends)", "saffron"),
        (1, "00000000000000052817.index", "", "saffron"),
        (1, "00000000000000052817.timeindex", "", "saffron"),
        (1, "checkpoint", "recovery point + producer state", "green"),
        (1, "cleaner-checkpoint", "compacted topics: first dirty offset", "teal"),
        (0, "orders-1/  orders-2/ …", "", "amber"),
        (0, "consumer_offsets.log", "committed offsets, fsynced log", "blue"),
        (0, "producer_id", "next producer id", "pink"),
        (0, "users.json  acls.json", "SCRAM credentials (no passwords), ACLs", "purple"),
        (0, "vayu.schedule-0/", "scheduled records (a normal topic)", "amber"),
        (0, "__vayu_schedule_state-0/", "scheduler state + delivery intent", "amber"),
    ]
    y = 180
    for depth, name, note, c in rows:
        x = 64 + depth * 26
        if depth:
            d.raw(lambda dark, x=x, y=y: f'<path d="M{x - 14} {y - 22} V{y - 1} H{x - 4}" fill="none" stroke="{THEME[dark]["hair"] if not dark else "#334155"}" stroke-width="1.5"/>')
        d.raw(lambda dark, x=x, y=y, c=c: f'<rect x="{x}" y="{y - 9}" width="9" height="9" rx="2.5" fill="{COLORS[c][dark][1]}"/>')
        d.text(x + 16, y, name, 12.5, 600, "ink", mono=True)
        if note:
            d.text(486, y, note, 11.5, 400, "muted", "end")
        y += 35
    # anatomy
    d.panel(540, 130, 620, 400, "amber", "Inside one segment", "file")
    d.text(564, 190, "`<base>.log` — record batches, stored as the client sent them (base offset rewritten)", 12.5, 400, "muted")
    d.text(564, 212, "each: 61-byte v2 header (offset, length, CRC32C, timestamps, producer id/epoch/seq, count) + records", 11.5, 400, "muted")
    bx, by = 564, 226
    widths = [150, 110, 190, 136]
    labels = ["batch @ 52817", "@ 52830", "batch @ 52842", "@ 52871"]
    x = bx
    starts = []
    for wdt, lb in zip(widths, labels):
        starts.append(x)
        d.raw(lambda dark, x=x, wdt=wdt: f'<rect x="{x}" y="{by}" width="{wdt - 4}" height="44" rx="6" fill="{COLORS["amber"][dark][0]}" stroke="{COLORS["amber"][dark][1]}" stroke-width="1.4"/>'
              f'<rect x="{x}" y="{by}" width="30" height="44" rx="6" fill="{COLORS["amber"][dark][1]}" opacity=".55"/>')
        d.text(x + 38, by + 27, lb, 12, 600, "amber", mono=True)
        x += wdt
    pick = [0, 2, 3]  # batches the sparse index points at (offset - base 0, 25, 54)
    for (a_, b_), i in zip([("0", "0"), ("25", "4180"), ("54", "8342")], pick):
        d.chip(starts[i], 302, 124, f"{a_} → {b_}", "teal", mono=True)
        d.arrow([(starts[i] + 30, 302), (starts[i] + 30, by + 46)], color="teal")
    d.text(564, 356, "`.index` — one entry per ~4 KiB of log: (offset − base: u32, file position: u32)", 12.5, 400, "muted")
    for (a_, b_), i in zip([("…5121", "0"), ("…7804", "25"), ("…9930", "54")], pick):
        d.chip(starts[i], 374, 124, f"{a_} → {b_}", "purple", mono=True)
    d.text(564, 428, "`.timeindex` — (max timestamp so far: i64, offset − base: u32)", 12.5, 400, "muted")
    d.text(564, 466, "Lookups binary-search these small files (big-endian, like Kafka's),", 12.5, 400, "muted")
    d.text(564, 486, "then scan a few KiB of log. A segment rolls at segment.bytes / segment.ms.", 12.5, 400, "muted")
    # recovery
    d.panel(540, 556, 620, 214, "green", "Crash recovery", "check")
    d.text(564, 612, "`checkpoint` is written on every segment roll and every 10 s:", 13, 400, "ink")
    for i, ln in enumerate(["• segments before it are trusted with their index files", "• only bytes after it are CRC-checked and re-indexed (torn tail cut off)",
                            "• producer state (for idempotence) restarts from the same file", "• so after a kill -9 at most the active segment is scanned"]):
        d.text(574, 640 + i * 24, ln, 12.5, 400, "muted")
    d.text(564, 750, "Retention deletes whole sealed segments (retention.ms / retention.bytes).", 12.5, 600, "green")
    return d


def groups():
    d = D("05-consumer-groups", "Consumer group protocol (classic)", "How two consumers share a topic, and how their progress survives restarts.", 880,
          "src/group.rs (Coordinator, State) · src/group/offsets.rs · Kafka's GroupMetadataManager classic protocol")
    cols = [("Consumer A", 170, "blue", "user"), ("Consumer B", 430, "teal", "user"), ("Group coordinator", 760, "green", "users"), ("consumer_offsets.log", 1060, "amber", "disk")]
    for n, x, c, ic in cols:
        d.box(x - 110, 125, 220, 52, c, n, icon=ic, title_size=14 if len(n) < 18 else 12.5)
        d.raw(lambda dark, x=x: f'<path d="M{x} 177 V760" stroke="{THEME[dark]["hair"] if not dark else "#334155"}" stroke-width="2" stroke-dasharray="4 6"/>')
    A, B, G, L = 170, 430, 760, 1060
    msgs = [
        (1, A, G, 220, "FindCoordinator(group)", "→ this broker (single node coordinates every group)"),
        (2, A, G, 280, "JoinGroup(protocols)", None),
        (2, B, G, 312, "JoinGroup", "state: PreparingRebalance — waits for members"),
        (3, G, A, 372, "leader! here are all members", None),
        (3, G, B, 404, "you are a follower, generation N", None),
        (4, A, G, 464, "SyncGroup(assignment for everyone)", "leader runs the assignor client-side"),
        (4, B, G, 496, "SyncGroup(empty)", "state: CompletingRebalance"),
        (5, G, A, 556, "partitions 0, 1", None),
        (5, G, B, 588, "partition 2", "state: Stable"),
        (6, B, G, 648, "Heartbeat", "REBALANCE_IN_PROGRESS → rejoin; missed → member removed"),
        (7, A, G, 708, "OffsetCommit(p0 = 1000)", None),
    ]
    for n, a, b, y, label, note in msgs:
        color = "green" if a == G else ("blue" if a == A else "teal")
        d.arrow([(a + (8 if b > a else -8), y), (b - (8 if b > a else -8), y)], color=color)
        d.text((a + b) / 2, y - 8, label, 12.5, 600, "ink", "middle")
    seen = set()
    for n, a, b, y, *_ in msgs:
        if n not in seen:
            d.badge(48, y - 4, n)
            seen.add(n)
    for n, a, b, y, label, note in msgs:
        if note:
            d.raw(lambda dark, y=y, note=note: f'<rect x="{G + 8}" y="{y + 6}" width="{6.3 * len(note) + 14}" height="20" rx="6" fill="{THEME[dark]["bg"]}"/>')
            d.text(G + 14, y + 20, note, 11.5, 400, "muted")
    d.arrow([(G + 8, 708), (L - 8, 708)], color="amber")
    d.text((G + L) / 2 + 40, 700, "append + fsync", 12, 600, "amber", "middle")
    d.arrow([(L - 8, 740), (A + 8, 740)], color="amber", dashed=True)
    d.text((A + L) / 2, 732, "ack only after the commit is durable · replayed into memory on restart", 12, 600, "amber", "middle")
    # state strip
    y = 790
    states = [("Empty", "slate"), ("PreparingRebalance", "pink"), ("CompletingRebalance", "purple"), ("Stable", "green")]
    x = 150
    for i, (s, c) in enumerate(states):
        w = 9 * len(s) + 40
        d.chip(x, y, w, s, c, center=True, h=34, size=13)
        if i < 3:
            d.arrow([(x + w + 6, y + 17), (x + w + 44, y + 17)])
        x += w + 50
    d.text(600, y + 60, "group state lives in memory (members rejoin after a restart); committed offsets live on disk", 12, 400, "muted", "middle")
    return d


def schedule():
    d = D("06-scheduled-topics", "Scheduled topics: deliver later, exactly once", "Any Kafka client can schedule a record. No new SDK, no extra service.", 860,
          "src/schedule.rs (module docs, Sched::plan / deliver / recover) · src/data.rs Log::check_seq")
    d.box(60, 140, 300, 150, "slate", "Producer (any client)", ["topic `vayu.schedule`", "header `vayu-target: payments`", "header `vayu-deliver-at` (ISO / ms)", "or `vayu-deliver-after: 5000`"], icon="send", badge=1)
    d.box(450, 140, 300, 150, "blue", "Validate + store", ["target must exist, not internal;", "bad headers → INVALID_RECORD", "stored + fsynced like any record", "(retention off on this topic)"], icon="shield", badge=2)
    d.box(840, 140, 300, 150, "purple", "Index per partition", ["min-heap of (due ms, offset):", "16 B per pending record;", "payload stays in the log", "cap 1 M, overflow re-read later"], icon="clock", badge=3)
    d.arrow([(360, 215), (450, 215)], "produce")
    d.arrow([(750, 215), (840, 215)], "scan")
    # due -> state -> deliver
    d.box(840, 380, 300, 160, "green", "Write intent first", ["`__vayu_schedule_state`: new", "cursor + intent (target", "partition, first sequence,", "offsets), fsynced before", "anything is delivered"], icon="file", badge=4)
    d.box(450, 380, 300, 160, "amber", "Deliver", ["append to the target with", "the scheduler's producer id", "+ sequences; key → murmur2", "partition; vayu-* headers", "stripped, timestamp = now"], icon="bolt", badge=5)
    d.box(60, 380, 300, 160, "saffron", "Target topic", ["`payments` sees a normal", "record at its due time,", "keyed records next to the", "key's other records"], icon="inbox")
    d.arrow([(990, 290), (990, 380)], "due", lx=1028, ly=335)
    d.arrow([(840, 460), (750, 460)])
    d.arrow([(450, 460), (360, 460)])
    # crash
    d.panel(60, 590, 1080, 220, "red", "Crash in the middle? No loss, no duplicate", "skull")
    d.box(84, 640, 330, 140, "red", "Restart", ["load the last state record;", "its intent lists what may", "or may not have landed"], icon="pulse", badge=6)
    d.box(436, 640, 330, 140, "red", "Re-send the intent", ["same producer id, same", "sequence numbers as before", "the crash"], icon="swap")
    d.box(788, 640, 330, 140, "green", "Idempotence check", ["already appended → answered", "as duplicate; the rest is", "appended once. Exactly once."], icon="check")
    d.arrow([(414, 710), (436, 710)])
    d.arrow([(766, 710), (788, 710)])
    d.text(600, 838, "Cleanup: whole segments of vayu.schedule below the lowest undelivered offset are deleted by the scheduler.", 12.5, 400, "muted", "middle")
    return d


def compaction():
    d = D("07-compaction-swap", "Compaction: crash-safe segment swap", "Keep the latest record per key; replace segments so a crash at any instant leaves a valid log.", 860,
          "src/data/compact.rs clean(), clean_into(), swap(), recover() · Kafka LocalLog.replaceSegments / LogLoader")
    steps = [
        ("Pick", ["dirty ratio ≥ min.cleanable", ".dirty.ratio; closed segments", "only; honours compaction lags"], "filter", "slate"),
        ("Map keys", ["key hash → latest offset", "(128 MiB fixed-memory map)"], "key", "purple"),
        ("Write .cleaned", ["retained batches go to", "`<base>.log.cleaned` + its", "indexes; sealed, fsynced"], "file", "blue"),
        ("Rename → .swap", ["indexes first, `.log` last,", "then fsync the directory", "= COMMIT POINT"], "swap", "saffron"),
        ("Delete + rename", ["delete replaced segments;", "`.swap` → final names;", "fsync the directory"], "check", "green"),
    ]
    x0, bw, gap = 50, 206, 18
    for i, (t, ls, ic, c) in enumerate(steps):
        x = x0 + i * (bw + gap)
        d.box(x, 140, bw, 150, c, t, ls, icon=ic, badge=i + 1, title_size=14)
        if i < 4:
            d.arrow([(x + bw, 215), (x + bw + gap, 215)])
    # file strip states
    d.panel(50, 320, 1100, 270, "slate", "What is on disk after each step", "disk")
    old = ["00..00.log", "00..40.log", "00..80.log"]
    act = "00..95.log  (active)"
    files = [old + [act], old + [act], old + ["00..00.log.cleaned", act], old + ["00..00.log.swap", act], ["00..00.log  (compacted)", act]]
    for i, col in enumerate(files):
        x = x0 + i * (bw + gap)
        for j, f in enumerate(col):
            c = "blue" if f.endswith("cleaned") else "saffron" if f.endswith("swap") else "slate" if "active" in f else ("green" if i == 4 else "amber")
            d.chip(x + 8, 364 + j * 34, bw - 16, f, c, mono=True, size=11, h=28)
    d.text(600, 572, "three sealed segments become one; the active segment is never cleaned; .index/.timeindex follow the same renames", 12, 400, "muted", "middle")
    # recovery table
    d.panel(50, 616, 1100, 200, "green", "On startup, before a partition loads (recover)", "check")
    rec = [("`*.cleaned` found", "cleaning never committed → delete it, keep the old segments", "blue"),
           ("`<base>.log.swap` found", "commit point passed → delete the segments it covers, rename it in, rebuild its indexes", "saffron"),
           ("stray `*.swap` index", "swap never committed → delete", "slate")]
    for i, (a, b, c) in enumerate(rec):
        y = 668 + i * 46
        d.chip(76, y - 4, 250, a.replace("`", ""), c, mono=True, h=32)
        d.text(344, y + 17, b, 13.5, 400, "ink")
    d.text(600, 842, "Offsets never change: cleaned batches keep their base and last offset, so consumers just see gaps.", 12.5, 400, "muted", "middle")
    return d


def security():
    d = D("08-security-handshake", "Security: TLS → SASL/SCRAM → ACLs", "A SASL_SSL connection from first byte to an authorized produce.", 900,
          "src/server.rs run(), serve(), sasl() · src/auth/tls.rs · src/auth/scram.rs · src/auth/acl.rs · src/auth/apis.rs")
    C, S = 210, 880
    d.box(C - 120, 125, 240, 52, "slate", "Kafka client", icon="user", title_size=14)
    d.box(S - 140, 125, 280, 52, "blue", "VayuMQ SASL_SSL listener", icon="server", title_size=14)
    for x in (C, S):
        d.raw(lambda dark, x=x: f'<path d="M{x} 177 V835" stroke="{"#334155" if dark else "#E2E8F0"}" stroke-width="2" stroke-dasharray="4 6"/>')
    def msg(y, right, label, color):
        a, b = (C + 8, S - 8) if right else (S - 8, C + 8)
        d.arrow([(a, y), (b, y)], color=color)
        d.text((C + S) / 2, y - 8, label, 12.5, 600, "ink", "middle")
    # TLS band
    d.raw(lambda dark: f'<rect x="60" y="196" width="1080" height="118" rx="14" fill="{COLORS["teal"][dark][0]}" opacity=".7"/>')
    d.badge(48, 214, 1)
    d.text(80, 220, "TLS (rustls)", 13, 700, "teal")
    msg(240, True, "ClientHello", "teal")
    msg(272, False, "server certificate (+ CertificateRequest if --ssl-client-auth)", "teal")
    msg(300, True, "Finished — 10 s handshake timeout", "teal")
    # SASL band
    d.raw(lambda dark: f'<rect x="60" y="330" width="1080" height="290" rx="14" fill="{COLORS["purple"][dark][0]}" opacity=".7"/>')
    d.badge(48, 348, 2)
    d.text(80, 354, "SASL before anything else", 13, 700, "purple")
    msg(380, True, "ApiVersions (allowed before login)", "purple")
    msg(420, True, "SaslHandshake v1: SCRAM-SHA-512", "purple")
    msg(452, False, "mechanism enabled", "purple")
    d.badge(48, 480, 3)
    msg(492, True, "client-first: user=alice, client nonce", "purple")
    msg(526, False, "server-first: salt, iterations (4096), nonce", "purple")
    msg(560, True, "client-final: proof", "purple")
    msg(594, False, "server-final: signature (mutual auth)", "purple")
    d.text(S + 20, 498, "stores only salt +", 12, 400, "muted")
    d.text(S + 20, 516, "StoredKey + ServerKey,", 12, 400, "muted")
    d.text(S + 20, 534, "never the password", 12, 400, "muted")
    d.text(S + 20, 570, "wrong password: 1 s delay;", 12, 400, "muted")
    d.text(S + 20, 588, "10 failures/min per IP: brake", 12, 400, "muted")
    d.text(C - 140, 410, "until login:", 12, 400, "muted")
    d.text(C - 140, 428, "30 s deadline,", 12, 400, "muted")
    d.text(C - 140, 446, "512 KiB frames,", 12, 400, "muted")
    d.text(C - 140, 464, "other APIs close", 12, 400, "muted")
    # ACL band
    d.raw(lambda dark: f'<rect x="60" y="636" width="1080" height="190" rx="14" fill="{COLORS["green"][dark][0]}" opacity=".7"/>')
    d.badge(48, 654, 4)
    d.text(80, 660, "Every request: authorize principal User:alice", 13, 700, "green")
    msg(690, True, "Produce(orders, payments)", "green")
    # decision chips
    dec = [("super user?", "allow", "slate"), ("DENY ACL matches?", "deny", "red"), ("ALLOW ACL matches?", "allow", "green"), ("no ACLs on resource", "allow.everyone.if.no.acl.found", "amber")]
    x = 90
    for t, r, c in dec:
        w = 245
        d.box(x, 716, w, 62, c, t, [f"→ {r}"], title_size=13)
        x += w + 15
    d.text(600, 806, "orders → appended · payments → TOPIC_AUTHORIZATION_FAILED (29) for that partition only", 13, 600, "ink", "middle")
    d.text(600, 860, "Literal, prefixed and * patterns; implied operations as in Kafka (e.g. WRITE implies DESCRIBE). SSL listeners with client certs use the cert's DN as principal.", 12, 400, "muted", "middle")
    return d


def testing():
    d = D("09-how-we-prove-it", "How we prove it", "Every claim maps to a test anyone can rerun. Numbers from runs on a laptop, 2026-11-28 to 2026-12-04.", 820,
          "cargo test · tests/fuzz.rs · compat/run.sh · tests/crash.sh · tests/failover.sh · vayu bench")
    layers = [  # top to bottom
        ("Benchmarks", "vayu bench · bench/scoreboard.sh", "preliminary: shared laptop, rerun before quoting", "slate", "chart"),
        ("Cluster failover", "tests/failover.sh · cluster-ops.sh", "10 × kill -9 of leaders: 699,796 acked, 0 lost or duplicated", "purple", "server"),
        ("Crash test", "KILLS=5 tests/crash.sh", "kill -9 under load: 340,216 acked, 0 lost, 0 duplicated", "red", "skull"),
        ("Client compatibility", "compat/run.sh", "Java · Kafka CLI · librdkafka · franz-go · kafkajs: 26/26 PASS", "blue", "users"),
        ("Protocol fuzzing", "cargo test --release --test fuzz", "20,000 TCP + 5,000 SASL cases, broker never died", "amber", "bug"),
        ("Unit + integration tests", "cargo test --release", "232 passed: storage, replication, groups, transactions, queues", "green", "check"),
    ]
    cx, top, lh, gap = 350, 140, 92, 12
    n = len(layers)
    for i, (t, cmd, res, c, ic) in enumerate(layers):
        y = top + i * (lh + gap)
        half_top = 40 + i * 46
        half_bot = 40 + (i + 1) * 46 - 6
        pts = f"{cx - half_top},{y} {cx + half_top},{y} {cx + half_bot},{y + lh} {cx - half_bot},{y + lh}"
        d.raw(lambda dark, pts=pts, c=c: f'<polygon points="{pts}" fill="{COLORS[c][dark][0]}" stroke="{COLORS[c][dark][1]}" stroke-width="1.6" stroke-linejoin="round"/>')
        d.raw(lambda dark, y=y, c=c, ic=ic: icon_svg(ic, cx - 12, y + 16, 24, COLORS[c][dark][2]))
        d.text(cx, y + 62, t, 14 if i else 13, 700, c, "middle")
        # right side detail
        d.box(700, y + 6, 460, lh - 12, c, cmd, [res], mono_title=True, title_size=13)
    d.text(cx, top + n * (lh + gap) + 14, "more tests at the bottom, fewer and slower ones at the top", 12.5, 400, "muted", "middle")
    return d


def cluster():
    d = D("10-cluster", "A 3-node cluster", "Every partition has a leader and followers; Raft keeps one view of topics, leaders and ISRs.", 690,
          "src/cluster.rs · cluster/meta.rs · cluster/raft.rs · cluster/apis.rs · data/replica.rs")
    top, ph, pw = 130, 330, 280
    xs = [260, 560, 860]
    roles = [("controller", "Raft leader · places partitions"), ("voter", "follows the Raft log"), ("voter", "follows the Raft log")]
    for i, x in enumerate(xs):
        d.panel(x, top, pw, ph, "slate", f"Node {i + 1}", "server")
        d.box(x + 16, top + 46, pw - 32, 62, "purple", f"Raft · {roles[i][0]}", [roles[i][1]], title_size=13.5)
        if i == 0:
            d.box(x + 16, top + 206, pw - 32, 104, "green", "orders-0 · **leader**", ["appends, fsyncs, tracks followers", "high watermark = what the", "whole ISR has"], icon="bolt", title_size=14)
        else:
            d.box(x + 16, top + 206, pw - 32, 104, "teal", "orders-0 · follower", ["fetches from the leader,", "same bytes, same offsets;", "in the ISR while caught up"], icon="layers", title_size=14)
        others = [("orders-1 · leader", "green"), ("orders-2 · follower", "teal")] if i == 1 else \
                 [("orders-1 · follower", "teal"), ("orders-2 · leader", "green")] if i == 2 else \
                 [("orders-1 · follower", "teal"), ("orders-2 · follower", "teal")]
        for j, (n, c) in enumerate(others):
            d.chip(x + 16, top + 124 + j * 38, pw - 32, n, c, mono=True)
    # producer and consumers
    d.chip(40, top + 232, 180, "producer · acks=all", "blue")
    d.chip(40, top + 278, 180, "consumers", "blue")
    d.arrow([(220, top + 247), (276, top + 247)], color="blue")
    d.arrow([(276, top + 293), (220, top + 293)], color="blue")
    # replication: followers fetch from the leader
    d.arrow([(576, top + 258), (524, top + 258)], color="teal", dashed=True)
    d.arrow([(1000, top + 310), (1000, top + 352), (400, top + 352), (400, top + 314)], color="teal", dashed=True)
    d.raw(lambda dark: pill(700, top + 352, "followers fetch from the leader (Kafka's replica fetcher)", THEME[dark]))
    # Raft log between nodes
    d.arrow([(524, top + 77), (576, top + 77)], color="purple", both=True)
    d.arrow([(824, top + 77), (876, top + 77)], color="purple", both=True)
    d.text(700, top - 10, "Raft log: topics, leaders, ISRs, users, ACLs, node membership", 12.5, 600, "purple", "middle")
    d.text(130, top + 180, "ack only when every", 12, 400, "muted", "middle")
    d.text(130, top + 198, "ISR member has it", 12, 400, "muted", "middle")
    # operations
    y2 = top + 386
    ops = [("A node dies", "pulse", "red", ["no heartbeat for 5 s: fenced", "a new leader comes from the ISR", "clients get NOT_LEADER and retry", "`tests/failover.sh`: 0 acked lost"]),
           ("Grow and shrink", "server", "saffron", ["`vayu cluster add-node`: learner,", "then voter once caught up", "`remove-node` moves replicas off", "first; never breaks the quorum"]),
           ("Move and balance", "swap", "blue", ["`kafka-reassign-partitions.sh`", "throttle slows only replicas", "outside the ISR, never acks=all", "preferred leaders rebalanced"])]
    for i, (t, ic, c, lines) in enumerate(ops):
        d.box(40 + i * 380, y2, 360, 134, c, t, lines, icon=ic, title_size=15)
    return d


ALL = [overview, write_path, read_path, storage, groups, schedule, compaction, security, testing, cluster]


def chrome():
    for c in ("google-chrome", "chromium", "chromium-browser"):
        for p in os.environ.get("PATH", "").split(":"):
            if os.path.exists(os.path.join(p, c)):
                return os.path.join(p, c)
    return None


def main():
    built = []
    for fn in ALL:
        d = fn()
        for dark in (False, True):
            path = os.path.join(OUT, d.name + ("-dark" if dark else "") + ".svg")
            with open(path, "w") as f:
                f.write(d.render(dark))
            built.append((path, d.h))
    print(f"wrote {len(built)} SVGs to {OUT}")
    if "--no-png" in sys.argv:
        return
    exe = chrome()
    if not exe:
        print("no Chrome found: skipped PNGs")
        return
    with tempfile.TemporaryDirectory() as tmp:
        for path, h in built:
            png = path[:-4] + ".png"
            subprocess.run([exe, "--headless=new", "--disable-gpu", "--hide-scrollbars", f"--user-data-dir={tmp}",
                            "--force-device-scale-factor=2", f"--window-size={W},{h}", f"--screenshot={png}", "file://" + path],
                           check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    print(f"wrote {len(built)} PNGs (2x)")


if __name__ == "__main__":
    main()
