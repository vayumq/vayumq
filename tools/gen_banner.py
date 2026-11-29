#!/usr/bin/env python3
"""Generate the animated startup banner (src/banner_art.rs).

VayuMQ's own design: a cloud with three breeze streams curling out of it, plus
the lowercase "vayumq" wordmark. Rendered with Unicode quadrant blocks (2x2
pixels per cell), which terminals draw natively, so strokes stay solid and crisp
in any monospace font. The streams blow in left to right, then the wordmark appears.

Dev-only tool: needs Pillow and the Inter font. Run from the repo root:
    python3 tools/gen_banner.py
"""
import math
import re
from PIL import Image, ImageDraw, ImageFont, ImageFilter

S = 8                         # supersampling for smooth curves
ART_W, ROWS = 46, 13          # art width in cells, banner height in cells
GW, GH = ART_W * 2, ROWS * 4  # geometry in square units (a cell is ~2 wide x 4 tall)
FRAMES = 14
FONT = "/usr/share/fonts/opentype/inter/Inter-ExtraBold.otf"
FONT_MQ = "/usr/share/fonts/opentype/inter/Inter-SemiBold.otf"

GREY, WHITE, MQ = 252, 255, 208
SAFFRON = [223, 222, 221, 215, 214, 214, 208, 208, 202]  # light -> deep, left -> right
QUAD = " ▘▝▀▖▌▞▛▗▚▐▜▄▙▟█"  # index = TL 1 | TR 2 | BL 4 | BR 8


def blank():
    return Image.new("L", (GW * S, GH * S), 0)


def cloud():
    m = blank()
    d = ImageDraw.Draw(m)

    def circle(cx, cy, r):
        d.ellipse([(cx - r) * S, (cy - r) * S, (cx + r) * S, (cy + r) * S], fill=255)

    circle(17, 21, 9)
    circle(31, 15, 12.5)
    circle(44, 21, 8)
    d.rounded_rectangle([8 * S, 19 * S, 52 * S, 33 * S], radius=6 * S, fill=255)
    inner = m.filter(ImageFilter.MinFilter(int(3.0 * S) // 2 * 2 + 1))
    return Image.composite(blank(), m, inner)  # outline only


def spiral(cx, cy, r, start, sweep, shrink=0.5, steps=90):
    pts = []
    for i in range(steps + 1):
        t = i / steps
        a = start + sweep * t
        rr = r * (1 - (1 - shrink) * t)
        pts.append((cx + rr * math.cos(a), cy + rr * math.sin(a)))
    return pts


def stream(x0, x1, y, r, up):
    line = [(x0 + (x1 - x0) * i / 60, y) for i in range(61)]
    curl = (spiral(x1, y - r, r, math.pi / 2, -1.5 * math.pi) if up
            else spiral(x1, y + r, r, -math.pi / 2, 1.5 * math.pi))
    return line + curl[1:]


STROKE = 2.2  # horizontal strokes centred on odd y fill exactly one pixel row
STREAMS = [  # (path, start delay as a fraction of the animation)
    (stream(34, 66, 29, 6.0, True), 0.00),
    (stream(3, 80, 37, 7.5, True), 0.12),
    (stream(18, 62, 43, 4.0, False), 0.24),
]


def streams(frac):
    m = blank()
    d = ImageDraw.Draw(m)
    for path, delay in STREAMS:
        f = min(1.0, max(0.0, (frac - delay) / (1 - delay)))
        if f <= 0:
            continue
        segs = list(zip(path, path[1:]))
        left = sum(math.dist(a, b) for a, b in segs) * f
        pts = [path[0]]
        for a, b in segs:
            seg = math.dist(a, b)
            if left >= seg:
                pts.append(b)
                left -= seg
            else:
                t = left / seg
                pts.append((a[0] + (b[0] - a[0]) * t, a[1] + (b[1] - a[1]) * t))
                break
        d.line([(x * S, y * S) for x, y in pts], fill=255, width=int(STROKE * S), joint="curve")
    return m


def to_grid(img, w_cells):
    """Square-unit image -> quadrant pixel grid (2 px across and 2 down per cell)."""
    return img.resize((w_cells * 2, ROWS * 2), Image.BOX)


def wordmark():
    """'vayu' + 'mq' masks at quadrant-pixel resolution (pixels are ~2x taller than wide)."""
    h = ROWS * 2
    f1, f2 = ImageFont.truetype(FONT, 34), ImageFont.truetype(FONT_MQ, 34)
    vw = f1.getlength("vayu")
    w = int(vw + f2.getlength("mq")) + 4
    word = Image.new("L", (w, h * 2), 0)
    mq = Image.new("L", (w, h * 2), 0)
    y = h - 30
    ImageDraw.Draw(word).text((0, y), "vayu", font=f1, fill=255)
    ImageDraw.Draw(word).text((vw, y), "mq", font=f2, fill=255)
    ImageDraw.Draw(mq).text((vw, y), "mq", font=f2, fill=255)
    return word.resize((w, h), Image.BOX), mq.resize((w, h), Image.BOX)


def cells(layers, w_cells, threshold=100):
    """layers: [(pixel grid, colour fn(cell_x))], first wins ties -> rows of (char, colour)."""
    px = [(img.load(), col) for img, col in layers]
    rows = []
    for cy in range(ROWS):
        row = []
        for cx in range(w_cells):
            code, colour, best = 0, None, 0
            for p, col in px:
                n = 0
                for dx, dy, bit in ((0, 0, 1), (1, 0, 2), (0, 1, 4), (1, 1, 8)):
                    if p[cx * 2 + dx, cy * 2 + dy] >= threshold:
                        code |= bit
                        n += 1
                if n > best:
                    best, colour = n, col(cx)
            row.append((QUAD[code], colour))
        rows.append(row)
    return rows


def render(rows):
    lines = []
    for row in rows:
        out, cur = "", None
        for ch, col in row:
            if ch != " " and col != cur:
                out += f"\\x1b[38;5;{col}m"
                cur = col
            out += ch
        lines.append(out.rstrip() + "\\x1b[0m")
    return lines


def main():
    gap_mask = streams(1.0).filter(ImageFilter.MaxFilter(int(5 * S) // 2 * 2 + 1))
    cl = Image.composite(blank(), cloud(), gap_mask)  # streams pass in front of the cloud
    word, mq = wordmark()
    gap = 3
    w_cells = ART_W + gap + (word.width + 1) // 2
    sat = lambda cx: SAFFRON[min(len(SAFFRON) - 1, cx * len(SAFFRON) // ART_W)]

    def canvas(img=None, x_cells=0):
        c = Image.new("L", (w_cells * 2, ROWS * 2), 0)
        if img is not None:
            c.paste(img, (x_cells * 2, 0))
        return c

    cl_g = canvas(to_grid(cl, ART_W))
    frames = []
    for k in range(FRAMES):
        frac = 1 - (1 - (k + 1) / FRAMES) ** 2  # ease-out
        st_g = canvas(to_grid(streams(frac), ART_W))
        reveal = max(0.0, min(1.0, (k + 1 - FRAMES * 0.5) / (FRAMES * 0.5)))
        cut = int(word.width * reveal)
        w_g = canvas(word.crop((0, 0, cut, word.height)), ART_W + gap) if cut else canvas()
        m_g = canvas(mq.crop((0, 0, cut, mq.height)), ART_W + gap) if cut else canvas()
        vayu = Image.composite(canvas(), w_g, m_g)
        rows = cells([(st_g, sat), (cl_g, lambda cx: GREY), (vayu, lambda cx: WHITE), (m_g, lambda cx: MQ)], w_cells)
        frames.append(render(rows))

    with open("src/banner_art.rs", "w") as f:
        f.write("// SPDX-License-Identifier: AGPL-3.0-only\n// Copyright (c) 2026 VayuMQ authors\n\n")
        f.write("//! Startup banner frames (ASCII art for `vayu start`), generated by tools/gen_banner.py.\n\n")
        f.write("// Generated by tools/gen_banner.py; do not edit by hand.\n")
        f.write("// Cloud + breeze art and wordmark in quadrant blocks, one entry per animation frame.\n\n")
        f.write(f"pub const FRAMES: [[&str; {ROWS}]; {FRAMES}] = [\n")
        for fr in frames:
            f.write("    [\n")
            for line in fr:
                f.write(f'        "{line}",\n')
            f.write("    ],\n")
        f.write("];\n")
    for line in frames[-1]:
        print(re.sub(r"\\x1b\[[0-9;]*m", "", line))


if __name__ == "__main__":
    main()
