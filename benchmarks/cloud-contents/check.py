"""check.py ANSWERS.json ROOT COMMAND... : runs COMMAND once per question and compares paths.
COMMAND gets one JSON object as its last argument: {"query", "regex": bool, "path": folder to search in}.
It must print one JSON object: {"paths": [full paths of the files found], "complete": true|false}."""
import json, subprocess, sys, time
answers, root, command = json.load(open(sys.argv[1])), sys.argv[2].rstrip("/"), sys.argv[3:]
good = 0
for a in answers:
    ask = {"query": a["query"], "regex": bool(a.get("regex")), "path": root + ("/" + a["folder"] if a.get("folder") else "")}
    started = time.time(); note = ""
    try:
        r = subprocess.run(command + [json.dumps(ask, ensure_ascii=False)], capture_output=True, text=True, timeout=60)
        got = json.loads(r.stdout); want = sorted(root + "/" + p for p in a["paths"]); found = sorted(set(got["paths"]))
        ok = found == want and got["complete"] is True
        if not ok: note = " missing %s extra %s complete %s" % ([p for p in want if p not in found], [p for p in found if p not in want], got["complete"])
    except subprocess.TimeoutExpired: ok, note = False, " over 60 s"
    except Exception as e: ok, note = False, " bad answer: %s %s" % (type(e).__name__, r.stderr[-300:])
    good += ok; print("%-4s %-26s %5.1f s%s" % ("ok" if ok else "FAIL", a["id"], time.time() - started, note), flush=True)
print("%d of %d" % (good, len(answers))); sys.exit(good != len(answers))
