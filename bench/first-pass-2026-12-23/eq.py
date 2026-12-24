import json, glob
base = json.load(open("run/semaffore.equality.json"))
for f in sorted(glob.glob("run/*.equality.json")):
    d = json.load(open(f))
    body = sum(a["status"] == b["status"] and a["body"] == b["body"] for a, b in zip(base, d))
    hdr = sum(all(a[k] == b[k] for k in ("ctype", "etag", "cache", "vary")) for a, b in zip(base, d))
    diffs = [(a["req"], a["status"], b["status"], a["body"][:200], b["body"][:200], a["etag"], b["etag"]) for a, b in zip(base, d) if a != b]
    print(f, len(d), "status+body equal", body, "headers equal", hdr, diffs[:2])
