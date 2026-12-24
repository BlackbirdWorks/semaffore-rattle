#!/usr/bin/env python3
"""Case A: file source, 100 flag sets x 20 boolean flags, no stores.

  harness.py gen RUN
  harness.py run RUN LABEL go|sr BINARY [capped]
RUN is a scratch directory; LOADGEN names the load generator.
"""
import json, os, random, socket, subprocess, sys, time, urllib.error, urllib.request, uuid

SETS, FLAGS, POOL, CONC, WARM, SECS = 100, 20, 2000, 32, 5, 20
RELAY_CPUS, GEN_CPUS = "0,2,4,6", "8-23"
LOADGEN = os.environ.get("LOADGEN", "")
LOAD_MAX, WAIT_MAX = 8.0, 60


def gen(run):
    for d in ("control/flagsets", "control/flags"):
        os.makedirs(f"{run}/{d}", exist_ok=True)
    keys = []
    for i in range(SETS):
        n = f"{i:03d}"
        key = str(uuid.uuid4())
        keys.append(key)
        with open(f"{run}/control/flagsets/s{n}.yaml", "w") as f:
            f.write(f"apiKeys: [{key}]\nflags:\n  - key: flags/f{n}.yaml\n")
        out = []
        for j in range(FLAGS):
            fk, var = f"flag-{j:02d}", "variations: {enabled: true, disabled: false}"
            if j in (16, 17):
                out.append(f"{fk}:\n  {var}\n  targeting:\n    - {{name: vip, query: 'tier eq \"vip\"', variation: enabled}}\n"
                           f"  defaultRule: {{name: default, variation: disabled}}\n")
            elif j == 18:
                out.append(f"{fk}:\n  {var}\n  defaultRule:\n    name: default\n    percentage: {{enabled: 50, disabled: 50}}\n")
            else:  # flag-19 was a Valkey segment rule in the S3 run; static here
                out.append(f"{fk}:\n  {var}\n  defaultRule: {{name: default, variation: {'enabled' if j % 2 == 0 else 'disabled'}}}\n")
        with open(f"{run}/control/flags/f{n}.yaml", "w") as f:
            f.write("".join(out))
    open(f"{run}/keys.txt", "w").write("\n".join(keys) + "\n")
    rng = random.Random(1)
    with open(f"{run}/body-plain.jsonl", "w") as f:
        for u in range(POOL):
            f.write(json.dumps({"context": {"targetingKey": f"u-{u}", "tier": rng.choice(["vip", "basic"])}}) + "\n")
    with open(f"{run}/body-segment.jsonl", "w") as f:
        for _ in range(POOL):
            f.write(json.dumps({"context": {"targetingKey": f"m-{rng.randrange(POOL):04d}"}}) + "\n")


def free_port():
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    p = s.getsockname()[1]
    s.close()
    return p


def load1():
    return float(open("/proc/loadavg").read().split()[0])


def http(base, path, key, body, headers=None):
    req = urllib.request.Request(base + path, method="POST", data=json.dumps(body).encode())
    req.add_header("X-API-Key", key)
    req.add_header("Content-Type", "application/json")
    for k, v in (headers or {}).items():
        req.add_header(k, v)
    try:
        r = urllib.request.urlopen(req, timeout=10)  # loopback only
        return r.status, {k.lower(): v for k, v in r.headers.items()}, r.read().decode()
    except urllib.error.HTTPError as e:
        return e.code, {k.lower(): v for k, v in e.headers.items()}, e.read().decode()


def equality(base, keys):
    rng, out = random.Random(7), []

    def rec(req, c, h, b):
        out.append({"req": req, "status": c, "body": b, "ctype": h.get("content-type"), "etag": h.get("etag"),
                    "cache": h.get("cache-control"), "vary": h.get("vary")})

    for _ in range(200):
        i = rng.randrange(SETS)
        kind = rng.choice(["plain", "vip", "pct", "bulk", "bulk", "unknown"])
        ctx = {"context": {"targetingKey": rng.choice(["u-1", "u-2", "u-77", "m-0001", "m-1999"]), "tier": rng.choice(["vip", "basic"])}}
        path = "/ofrep/v1/evaluate/flags" + {"plain": f"/flag-{rng.randrange(16):02d}", "vip": f"/flag-{rng.choice([16, 17])}",
                                             "pct": "/flag-18", "bulk": "", "unknown": "/nope"}[kind]
        rec([path, i, ctx], *http(base, path, keys[i], ctx))
    path = "/ofrep/v1/evaluate/flags"
    for who in ("m-0001", "m-1500"):
        ctx = {"context": {"targetingKey": who, "tier": "vip"}}
        c, h, b = http(base, path, keys[3], ctx)
        rec([path, 3, ctx], c, h, b)
        for held in (h.get("etag", ""), "*", "W/" + h.get("etag", "")):
            rec([path, 3, ctx, "inm"], *http(base, path, keys[3], ctx, {"If-None-Match": held}))
    return out


def proc_stat(pid):
    f = open(f"/proc/{pid}/stat").read().rsplit(")", 1)[1].split()
    return (int(f[11]) + int(f[12])) / os.sysconf("SC_CLK_TCK")


def status(pid):
    d = dict(l.split(":", 1) for l in open(f"/proc/{pid}/status").read().splitlines() if ":" in l)
    return {k: d[k].strip() for k in ("VmRSS", "VmHWM", "Threads", "Cpus_allowed_list")}


def loadgen(url, plan, secs):
    r = subprocess.run(["taskset", "-c", GEN_CPUS, LOADGEN, url, plan, str(CONC), "0", str(secs)], capture_output=True, text=True)
    return json.loads(r.stdout), r.stdout


def run_relay(run, label, kind, binary, capped):
    keys = open(f"{run}/keys.txt").read().split()
    api, ops = free_port(), free_port()
    boot = f"{run}/boot-{label}.yaml"
    with open(boot, "w") as f:
        f.write(f"version: 2\nconnections:\n  control: {{type: file, path: {run}/control}}\nflagSets:\n  jitter: 0\n  sources:\n"
                f"    - {{connection: control, prefix: flagsets/}}\nserver:\n  listeners:\n"
                f"    - {{name: api, address: \"127.0.0.1:{api}\"}}\n    - {{name: ops, role: ops, address: \"127.0.0.1:{ops}\"}}\n")
        if kind == "go":
            f.write("  inProcessEvaluation: false\n  streams: {sse: false, websocket: false}\nobservability:\n  metrics: {enabled: false}\n")
    cmd = ["taskset", "-c", RELAY_CPUS, binary] + (["--config", boot] if kind == "go" else [])
    if capped:
        cmd = ["systemd-run", "--user", "--scope", "-q", "-p", "CPUQuota=50%", "-p", "MemoryMax=250M"] + cmd
    env = dict(os.environ) if kind == "go" else dict(os.environ, SEMAPHORE_CONFIG=boot)
    out = {"label": label, "binary": binary, "capped": capped, "cmd": cmd, "cases": {}, "load_start": os.getloadavg()}
    log = open(f"{run}/{label}.log", "w")
    t0 = time.monotonic()
    pr = subprocess.Popen(cmd, env=env, stdout=log, stderr=log)
    try:
        while True:
            try:
                if urllib.request.urlopen(f"http://127.0.0.1:{ops}/readyz", timeout=1).status == 200:
                    break
            except Exception:
                pass
            if pr.poll() is not None or time.monotonic() - t0 > 60:
                raise RuntimeError("not ready, see " + log.name)
            time.sleep(0.002)
        out["ready_s"] = time.monotonic() - t0
        time.sleep(3)
        out["idle"] = status(pr.pid)
        base = f"http://127.0.0.1:{api}"
        if not capped:
            json.dump(equality(base, keys), open(f"{run}/{label}.equality.json", "w"))
        plain = [json.loads(l) for l in open(f"{run}/body-plain.jsonl")]
        seg = [json.loads(l) for l in open(f"{run}/body-segment.jsonl")]
        ev = "/ofrep/v1/evaluate/flags"
        for name, path, rows, etag, count in (("single", ev + "/flag-00", plain, False, len(plain)),
                                              ("bulk", ev, seg, False, len(seg)),
                                              ("bulk304", ev, seg, True, 200)):
            plan = f"{run}/plan-{label}-{name}.jsonl"
            with open(plan, "w") as f:
                for i in range(count):
                    key, body = keys[i % SETS], rows[i % len(rows)]
                    item = {"key": key, "body": json.dumps(body)}
                    if etag:
                        item["etag"] = http(base, ev, key, body)[1].get("etag", "")
                    f.write(json.dumps(item) + "\n")
            waited = 0
            while load1() > LOAD_MAX and waited < WAIT_MAX:
                time.sleep(5)
                waited += 5
            before_up = os.getloadavg()
            loadgen(base + path, plan, WARM)
            c0, w0 = proc_stat(pr.pid), time.monotonic()
            res, raw = loadgen(base + path, plan, SECS)
            c1, w1 = proc_stat(pr.pid), time.monotonic()
            res.update(cpu_s=c1 - c0, wall_s=w1 - w0, cpu_us_per_req=(c1 - c0) * 1e6 / max(res["requests"], 1),
                       status=status(pr.pid), load_before=before_up, load_after=os.getloadavg(), noisy=before_up[0] > LOAD_MAX, raw=raw)
            want = "304" if etag else "200"
            if set(res["codes"]) != {want}:
                c, _, b = http(base, path, keys[0], rows[0])
                res["first_probe"] = [c, b[:500]]
            out["cases"][name] = res
            print(label, name, round(res["rps"]), res["p50_ms"], res["p99_ms"], round(res["cpu_us_per_req"], 2),
                  res["status"]["VmHWM"], res["codes"], "load", before_up[0], res["load_after"][0], flush=True)
        out["end"] = status(pr.pid)
    finally:
        pr.terminate()
        try:
            pr.wait(timeout=20)
        except subprocess.TimeoutExpired:
            pr.kill()
        out["exit"] = pr.returncode
        json.dump(out, open(f"{run}/{label}.json", "w"), indent=1)
    print(label, "ready_s", round(out["ready_s"], 4), "idle", out["idle"], "exit", out["exit"], flush=True)


if __name__ == "__main__":
    a = sys.argv
    if a[1] == "gen":
        gen(a[2])
    else:
        run_relay(os.path.abspath(a[2]), a[3], a[4], os.path.abspath(a[5]), len(a) > 6 and a[6] == "capped")
