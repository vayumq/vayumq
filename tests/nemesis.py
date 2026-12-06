"""Network nemesis for tests/partition.sh: a TCP proxy in front of every node's cluster port.

  nemesis.py CONTROL_FILE ID:LISTEN_PORT:TARGET_PORT ...

Every node advertises its proxy port in --peers and binds TARGET_PORT (--cluster-listen), so all
node-to-node traffic passes through here. The node that opened a connection is found from the
owner of its source socket (/proc/net/tcp + /proc/PID/fd); node PIDs come from the control file.

CONTROL_FILE is re-read every 50 ms (write it whole, then rename):
  pid NODE PID           which process is node NODE
  cut A B                bytes from node A to node B stall (TCP keeps them; nothing is lost or
                         reordered, as with packets dropped by a firewall and retransmitted later)
  delay MS               every forwarded chunk waits MS milliseconds
Stalled connections resume when the cut is removed, like a healed network.
"""
import asyncio
import os
import sys

state = {"pids": {}, "cuts": set(), "delay": 0.0}


def read_control(path):
    pids, cuts, delay = {}, set(), 0.0
    try:
        with open(path) as f:
            for line in f:
                w = line.split()
                if w[:1] == ["pid"]:
                    pids[int(w[1])] = int(w[2])
                elif w[:1] == ["cut"]:
                    cuts.add((int(w[1]), int(w[2])))
                elif w[:1] == ["delay"]:
                    delay = int(w[1]) / 1000
    except FileNotFoundError:
        pass
    state.update(pids=pids, cuts=cuts, delay=delay)


async def watch(path):
    while True:
        read_control(path)
        await asyncio.sleep(0.05)


def owner(port, proxy_port):
    """The node whose process owns the TCP socket from local port `port` to `proxy_port`, or None."""
    inode = None
    for table in ("/proc/net/tcp", "/proc/net/tcp6"):
        try:
            with open(table) as f:
                rows = [line.split() for line in f.readlines()[1:]]
        except FileNotFoundError:
            continue
        for cols in rows:
            if cols[1].endswith(f":{port:04X}") and cols[2].endswith(f":{proxy_port:04X}"):
                inode = cols[9]
    if not inode:
        return None
    link = f"socket:[{inode}]"
    for node, pid in state["pids"].items():
        try:
            for fd in os.listdir(f"/proc/{pid}/fd"):
                if os.readlink(f"/proc/{pid}/fd/{fd}") == link:
                    return node
        except OSError:
            continue
    return None


async def pump(reader, writer, src, dst):
    try:
        while True:
            data = await reader.read(65536)
            if not data:
                break
            while (src, dst) in state["cuts"]:
                await asyncio.sleep(0.02)
            if state["delay"]:
                await asyncio.sleep(state["delay"])
            writer.write(data)
            await writer.drain()
    except (ConnectionError, OSError):
        pass
    finally:
        writer.close()


def serve(dst, target):
    async def handle(creader, cwriter):
        port = cwriter.get_extra_info("peername")[1]
        proxy_port = cwriter.get_extra_info("sockname")[1]
        src = None
        for _ in range(20):  # the dialer's fd shows up in /proc right away, but be patient
            src = owner(port, proxy_port)
            if src is not None:
                break
            await asyncio.sleep(0.01)
        try:
            sreader, swriter = await asyncio.open_connection("127.0.0.1", target)
        except OSError:
            cwriter.close()
            return
        if src is None:
            print(f"nemesis: unknown source for connection to node {dst} (port {port})", flush=True)
            src = -1
        await asyncio.gather(pump(creader, swriter, src, dst), pump(sreader, cwriter, dst, src))

    return handle


async def main():
    control = sys.argv[1]
    asyncio.create_task(watch(control))
    for spec in sys.argv[2:]:
        node, listen, target = (int(x) for x in spec.split(":"))
        await asyncio.start_server(serve(node, target), "127.0.0.1", listen)
    print("nemesis: ready", flush=True)
    await asyncio.Event().wait()


asyncio.run(main())
