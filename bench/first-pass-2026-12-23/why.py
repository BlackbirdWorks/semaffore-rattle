# per-thread user/sys ticks and context switches during 10 s of single-flag load
import glob, json, os, subprocess, sys, time
import harness as h
run = os.path.abspath("run")
h.LOADGEN = os.path.abspath("bin/loadgen")

def snap(pid):
    out = {}
    for d in glob.glob(f"/proc/{pid}/task/*"):
        f = open(d + "/stat").read()
        name = f[f.index("(") + 1:f.rindex(")")]
        r = f.rsplit(")", 1)[1].split()
        s = dict(l.split(":", 1) for l in open(d + "/status").read().splitlines() if ":" in l)
        out[d.split("/")[-1]] = (name, int(r[11]), int(r[12]), int(s["voluntary_ctxt_switches"]), int(s["nonvoluntary_ctxt_switches"]))
    return out

for label, binary in (("semaffore", "bin/semaffore"), ("rattle-lto", "bin/sr-lto")):
    api = h.free_port()
    boot = f"{run}/boot-why-{label}.yaml"
    open(boot, "w").write(f"version: 2\nconnections:\n  control: {{type: file, path: {run}/control}}\nflagSets:\n  jitter: 0\n  sources:\n    - {{connection: control, prefix: flagsets/}}\nserver:\n  listeners:\n    - {{name: api, address: \"127.0.0.1:{api}\"}}\n")
    pr = subprocess.Popen(["taskset", "-c", h.RELAY_CPUS, binary], env=dict(os.environ, SEMAPHORE_CONFIG=boot), stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    try:
        time.sleep(1.5)
        url = f"http://127.0.0.1:{api}/ofrep/v1/evaluate/flags/flag-00"
        plan = f"{run}/plan-semaffore-single.jsonl"
        a = snap(pr.pid)
        res, _ = h.loadgen(url, plan, 10)
        b = snap(pr.pid)
        n = res["requests"]
        rows = [(b[t][0], *[b[t][i] - a.get(t, (0, 0, 0, 0, 0))[i] for i in range(1, 5)]) for t in b]
        tot = [sum(r[i] for r in rows) for i in range(1, 5)]
        print(label, "req", n, "rps", res["rps"], "user_us/req", tot[0] * 1e4 / n, "sys_us/req", tot[1] * 1e4 / n,
              "vol_cs/req", tot[2] / n, "invol_cs/req", tot[3] / n, "load", os.getloadavg()[0])
        for r in sorted(rows, key=lambda r: -(r[1] + r[2]))[:8]:
            print("  thread", r)
    finally:
        pr.terminate()
        pr.wait(timeout=20)
