"""Collect every number the video shows into docs/demo/numbers.json, straight from the run's outputs.

  python3 docs/demo/src/collect_numbers.py

Each entry keeps the value, the file it was read from and the command that produced it. The stage
(src/stage) reads only this file, so a number on screen can't drift from the run.
"""
import json, os, re, datetime

REPO = os.path.abspath(os.path.join(os.path.dirname(__file__), "../../.."))
D, V = "/var/tmp/vayu-demo", "/var/tmp/vayu-video"
out, src = {}, {}


def read(p):
    with open(p) as f:
        return f.read()


def note(key, value, source, command):
    src[key] = {"value": value, "source": source, "command": command}
    return value


# load: every acked record of the workload producers (backfill + live), from workload.py's counts.log
counts = read(f"{D}/work/counts.log")
acked = sum(int(m) for m in re.findall(r"^produce \w+ sent=\d+ acked=(\d+)", counts, re.M))
by_stream = {}
for s, a in re.findall(r"^produce (\w+) sent=\d+ acked=(\d+)", counts, re.M):
    by_stream[s] = by_stream.get(s, 0) + int(a)
out["load"] = {"records": note("load.records", acked, "/var/tmp/vayu-demo/work/counts.log",
                                "docs/demo/src/shoot/shoot.sh (workload.py produce, acks=all)"), "by_stream": by_stream}
du = int(open(f"{V}/datadir.txt").read().split()[0]) if os.path.exists(f"{V}/datadir.txt") else None
out["load"]["data_dir_bytes"] = note("load.data_dir_bytes", du, "/var/tmp/vayu-video/datadir.txt", "du -sb /var/tmp/vayu-demo/data")

size = os.path.getsize(f"{D}/bin/vayu")
out["binary"] = {"size_mb": note("binary.size_mb", round(size / 1e6, 1), f"{D}/bin/vayu", "stat -c %s vayu (release build)")}

# crash: tests/crash.py verify after a kill -9 shown on screen
v = read(f"{D}/acked/verify.txt")
m = re.search(r"(PASS|FAIL): acked=(\d+) found=(\d+) lost=(\d+) duplicated=(\d+)", v)
out["crash_on_screen"] = {"result": m[1], "acked": int(m[2]), "found": int(m[3]), "lost": int(m[4]), "duplicated": int(m[5])}
note("crash_on_screen", out["crash_on_screen"], "/var/tmp/vayu-demo/acked/verify.txt", "docs/demo/src/shoot/session-crash.sh (tests/crash.py produce + verify)")

# 5-kill crash test: tests/crash.sh, run for this video
c5 = read(f"{V}/proof-crash.txt")
m = re.search(r"(PASS|FAIL): acked=(\d+) found=(\d+) lost=(\d+) duplicated=(\d+)", c5)
out["crash5"] = {"result": m[1], "acked": int(m[2]), "lost": int(m[4]), "duplicated": int(m[5]), "kills": len(re.findall(r"^kill +\d+/", c5, re.M))}
note("crash5", out["crash5"], "/var/tmp/vayu-video/proof-crash.txt", "KILLS=5 PORT=9494 tests/crash.sh (with the prebuilt binary)")

# CDC
cv = read(f"{D}/cdc-verify.txt")
m = re.search(r"events (\d+), missed (\d+), duplicated (\d+)\s+(PASS|FAIL)", cv)
ops = {k: int(n) for k, n in re.findall(r"^\s+(\w+)\s+committed\s+\d+\s+events\s+(\d+)", cv, re.M)}
out["cdc"] = {"events": int(m[1]), "missed": int(m[2]), "duplicated": int(m[3]), "result": m[4], "ops": ops}
note("cdc", out["cdc"], "/var/tmp/vayu-demo/cdc-verify.txt", "docs/demo/src/shoot/session-cdc.sh (cdc-verify)")

# compat suite, run against the demo broker
comp = read(f"{V}/compat.txt")
rows = re.findall(r"^(java-cli|java|python|go|node)\s+(.*)$", comp, re.M)
cells = [c for _, r in rows for c in r.split()[:5]]  # scenarios a..e; f-perf is kafka-producer-perf-test
perf = [r.split()[5] for _, r in rows if len(r.split()) > 5 and r.split()[5] != "-"]
out["compat"] = {"pass": cells.count("PASS"), "total": len(cells), "clients": len(rows), "perf_test": perf}
note("compat", out["compat"], "/var/tmp/vayu-video/compat.txt", "BOOTSTRAP=localhost:9492 compat/run.sh")

# fuzz
fz = read(f"{V}/fuzz-run.txt")
ok = re.search(r"test result: ok\. (\d+) passed; (\d+) failed", fz)
fuzz_rs = read(f"{REPO}/tests/fuzz.rs")
cases = int(re.search(r'FUZZ_CASES"\).*?unwrap_or\(([\d_]+)\)', fuzz_rs)[1].replace("_", ""))
out["fuzz"] = {"passed": int(ok[1]), "failed": int(ok[2]), "tcp_cases": cases}
note("fuzz", out["fuzz"], "/var/tmp/vayu-video/fuzz-run.txt + tests/fuzz.rs default FUZZ_CASES",
     "CARGO_TARGET_DIR=/var/tmp/vayu-video/target cargo test --release --test fuzz")

# Debezium + Connect
dz = read(f"{V}/debezium.txt") if os.path.exists(f"{V}/debezium.txt") else read(f"{REPO}/docs/proof/raw/debezium.txt")
dz_src = "/var/tmp/vayu-video/debezium.txt" if os.path.exists(f"{V}/debezium.txt") else "docs/proof/raw/debezium.txt"
m = re.search(r"PASS: postgres (\d+)/(\d+) and mysql (\d+)/(\d+) records exactly once", dz)
out["debezium"] = {"pg": f"{m[1]}/{m[2]}", "mysql": f"{m[3]}/{m[4]}", "rerun_for_video": dz_src.startswith("/var")}
note("debezium", out["debezium"], dz_src, "docs/proof/debezium.sh")

bench = read(f"{V}/bench.txt") if os.path.exists(f"{V}/bench.txt") else ""
m = re.search(r"^\d+ records sent, ([\d.]+) records/sec \([\d.]+ MB/sec\), \d+ errors", bench, re.M)
if m:
    out["bench"] = {"records_per_s": int(float(m[1].replace(",", "")))}
    note("bench", out["bench"], "/var/tmp/vayu-video/bench.txt", "vayu bench -b localhost:9492 --num-records 1000000 --record-size 1024 --acks all")

f = lambda n: f"{n:,}"
wall = [
    {"value": f"{out['compat']['pass']}/{out['compat']['total']}", "label": "Kafka client scenarios pass: Java, Kafka CLI, Python, Go, Node", "cmd": "compat/run.sh"},
    {"value": f"{out['crash5']['lost']} lost", "label": f"{f(out['crash5']['acked'])} acked records, {out['crash5']['kills']} × kill -9, {out['crash5']['duplicated']} duplicated", "cmd": "tests/crash.sh"},
    {"value": f"{out['cdc']['missed']} missed", "label": f"{f(out['cdc']['events'])} CDC events checked, {out['cdc']['duplicated']} duplicated", "cmd": "docs/demo/src/shoot/cdc_verify.py"},
    {"value": f"{out['debezium']['pg']} · {out['debezium']['mysql']}", "label": "Debezium Postgres and MySQL records, exactly once", "cmd": "docs/proof/debezium.sh"},
    {"value": f(out["fuzz"]["tcp_cases"]), "label": "malformed and mutated frames: no crash, no hang", "cmd": "cargo test --release --test fuzz"},
]
if "bench" in out:
    wall.append({"value": f"{out['bench']['records_per_s'] / 1000:.0f}k/s", "label": "1 KiB records, acks=all, fsync before ack, one producer", "cmd": "vayu bench --acks all"})
out["proof_wall"] = wall

out["sources"] = src
out["generated"] = datetime.datetime.now().astimezone().isoformat(timespec="seconds")
json.dump(out, open(f"{REPO}/docs/demo/numbers.json", "w"), indent=1)
print(json.dumps({k: v for k, v in out.items() if k != "sources"}, indent=1)[:3000])
