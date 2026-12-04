"""Minimal MCP stdio client for tests/mcp.sh: starts `vayu mcp ARGS...`, initializes, then reads
one JSON request per line from stdin ({"tool": name, "args": {...}}) and prints one line per
result: {"ok": bool, "result": <tool JSON or error text>}.

  echo '{"tool": "list_topics", "args": {}}' | python3 mcp_stdio.py /path/to/vayu mcp -b host:port
"""
import json
import subprocess
import sys

proc = subprocess.Popen(sys.argv[1:], stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
next_id = 0


def rpc(method, params=None, notify=False):
    global next_id
    msg = {"jsonrpc": "2.0", "method": method}
    if params is not None:
        msg["params"] = params
    if not notify:
        next_id += 1
        msg["id"] = next_id
    proc.stdin.write(json.dumps(msg) + "\n")
    proc.stdin.flush()
    if notify:
        return None
    while True:
        line = proc.stdout.readline()
        if not line:
            sys.exit("vayu mcp exited")
        r = json.loads(line)
        if r.get("id") == next_id:
            if "error" in r:
                sys.exit(f"{method}: {r['error']}")
            return r["result"]


init = rpc("initialize", {"protocolVersion": "2025-11-25", "capabilities": {},
                          "clientInfo": {"name": "vayu-test", "version": "0"}})
assert init["serverInfo"]["name"] == "vayu", init
rpc("notifications/initialized", notify=True)
for line in sys.stdin:
    if not line.strip():
        continue
    req = json.loads(line)
    r = rpc("tools/call", {"name": req["tool"], "arguments": req.get("args", {})})
    text = r["content"][0]["text"]
    try:
        body = json.loads(text)
    except ValueError:
        body = text
    print(json.dumps({"ok": not r.get("isError", False), "result": body}), flush=True)
proc.stdin.close()
proc.wait(timeout=10)
