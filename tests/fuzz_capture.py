"""Record real Kafka client requests as fuzz seeds (stdlib only; run on the host).

    VAYUMQ_LISTEN=127.0.0.1:49111 VAYUMQ_ADVERTISED_HOST=127.0.0.2 target/release/vayu start &
    python3 tests/fuzz_capture.py 127.0.0.2:49111 127.0.0.1:49111 tests/fuzz-corpus &
    BOOTSTRAP=127.0.0.2:49111 compat/run.sh

The broker advertises 127.0.0.2, so every client connection (not just bootstrap) goes through
this proxy. Each client->broker frame (length prefix included) is saved once per distinct
content, at most PER_KEY per (api key, version), as <key>-v<version>-<sha8>.bin.
"""
import hashlib
import os
import socket
import sys
import threading

PER_KEY, MAX_SIZE = 6, 256 << 10
lock, counts = threading.Lock(), {}


def save(frame, out):
    key, ver = int.from_bytes(frame[4:6], "big", signed=True), int.from_bytes(frame[6:8], "big", signed=True)
    name = f"{out}/{key:02d}-v{ver}-{hashlib.sha256(frame).hexdigest()[:8]}.bin"
    with lock:
        if len(frame) > MAX_SIZE or counts.get((key, ver), 0) >= PER_KEY or os.path.exists(name):
            return
        counts[(key, ver)] = counts.get((key, ver), 0) + 1
    with open(name, "wb") as f:
        f.write(frame)


def pipe(src, dst, out):
    buf = b""
    try:
        while data := src.recv(65536):
            dst.sendall(data)
            if out:
                buf += data
                while len(buf) >= 4 and len(buf) >= 4 + int.from_bytes(buf[:4], "big"):
                    n = 4 + int.from_bytes(buf[:4], "big")
                    save(buf[:n], out)
                    buf = buf[n:]
    except OSError:
        pass
    for s in (src, dst):
        try:
            s.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass


def main(listen, upstream, out):
    os.makedirs(out, exist_ok=True)
    for f in os.listdir(out):  # resume per-key counts from an existing corpus
        k, v = f.split("-")[:2]
        counts[(int(k), int(v[1:]))] = counts.get((int(k), int(v[1:])), 0) + 1
    srv = socket.create_server((listen.rsplit(":", 1)[0], int(listen.rsplit(":", 1)[1])))
    up = (upstream.rsplit(":", 1)[0], int(upstream.rsplit(":", 1)[1]))
    while True:
        c, _ = srv.accept()
        u = socket.create_connection(up)
        threading.Thread(target=pipe, args=(c, u, out), daemon=True).start()
        threading.Thread(target=pipe, args=(u, c, None), daemon=True).start()


if __name__ == "__main__":
    main(*sys.argv[1:4])
