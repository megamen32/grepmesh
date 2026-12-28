"""check.py ANSWERS.json ROOT COMMAND... : runs COMMAND once per question and compares paths.
COMMAND gets one JSON object as its last argument: {"query", "regex": bool, "path": folder to search in}.
It must print one JSON object: {"paths": [full paths of the files found], "complete": true|false}."""
import json, subprocess, sys, time


def judge(question, root, reply):
    """What is wrong with this reply to the question; empty when nothing is."""
    want = {root + "/" + path for path in question["paths"]}
    found = set(reply["paths"])
    if found == want and reply["complete"] is True:
        return ""
    return "missing %s extra %s complete %s" % (sorted(want - found), sorted(found - want), reply["complete"])


def request(question, root):
    folder = root + "/" + question["folder"] if question.get("folder") else root
    return {"query": question["query"], "regex": bool(question.get("regex")), "path": folder}


def ask(command, body):
    r = subprocess.run(command + [json.dumps(body, ensure_ascii=False)], capture_output=True, text=True, timeout=60)
    try:
        return json.loads(r.stdout)
    except ValueError:
        raise ValueError("no JSON answer: " + r.stderr[-300:])


def main(answers_file, root, *command):
    questions, root, good = json.load(open(answers_file)), root.rstrip("/"), 0
    for q in questions:
        started = time.time()
        try:
            wrong = judge(q, root, ask(list(command), request(q, root)))
        except subprocess.TimeoutExpired:
            wrong = "over 60 s"
        except Exception as e:
            wrong = "%s: %s" % (type(e).__name__, e)
        good += not wrong
        print("%-4s %-26s %5.1f s %s" % ("FAIL" if wrong else "ok", q["id"], time.time() - started, wrong), flush=True)
    print("%d of %d" % (good, len(questions)))
    return good != len(questions)


if __name__ == "__main__":
    sys.exit(main(*sys.argv[1:]))
