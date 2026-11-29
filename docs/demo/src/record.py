"""Record a real terminal session (asciicast v2) by running a command in a pseudo-terminal.

  python3 record.py OUT.cast COLS ROWS [--max SECONDS] -- CMD...

Every byte the program writes is stored with its time, so the video replays the real output
(src/player.js feeds it to xterm.js). No editing: what you see is what the command printed.
"""
import json, os, pty, select, signal, struct, sys, time, fcntl, termios

def main():
    out, cols, rows = sys.argv[1], int(sys.argv[2]), int(sys.argv[3])
    rest = sys.argv[4:]
    limit = None
    if rest[0] == "--max":
        limit, rest = float(rest[1]), rest[2:]
    cmd = rest[1:] if rest[0] == "--" else rest
    pid, fd = pty.fork()
    if pid == 0:
        os.environ.update(TERM="xterm-256color", COLUMNS=str(cols), LINES=str(rows))
        os.execvp(cmd[0], cmd)
    fcntl.ioctl(fd, termios.TIOCSWINSZ, struct.pack("HHHH", rows, cols, 0, 0))
    os.kill(pid, signal.SIGWINCH)
    t0, events = time.time(), []
    while True:
        if limit and time.time() - t0 > limit:
            os.killpg(pid, signal.SIGINT)  # the whole session, not just its shell
            limit = None
        r, _, _ = select.select([fd], [], [], 0.05)
        if r:
            try:
                data = os.read(fd, 65536)
            except OSError:
                break
            if not data:
                break
            events.append([round(time.time() - t0, 4), "o", data.decode("utf-8", "replace")])
    os.waitpid(pid, 0)
    with open(out, "w") as f:
        f.write(json.dumps({"version": 2, "width": cols, "height": rows, "timestamp": int(t0)}) + "\n")
        for e in events:
            f.write(json.dumps(e) + "\n")

main()
