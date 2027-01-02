#!/usr/bin/env python3
"""Measure Luna in four isolated setups on a GitHub-hosted runner."""

import argparse
from contextlib import ExitStack
from itertools import groupby
import json
import os
from pathlib import Path
import platform
import signal
from time import monotonic
from urllib.request import Request

from generate_corpus import decode_rows, generated_files
from luna_protocol import (CALL_LIMIT, MODEL, OUTPUT_TOKENS, QUERY_BYTES, REPEATS, RESULT_LIMIT,
                           TRIAL_SECONDS, TURN_LIMIT, decode_call, digest, final_text, grade,
                           hard_questions, reported_model, request, schedule, table, tools, usage)
from luna_tools import read_public, search_setup
from run_machine import HERE, HTTP, STATE_ERRORS, append, unit, write_json

REPLY_BYTES = 1 << 20


class TrialDeadline(Exception):
    pass


def expire(*_):
    raise TrialDeadline


def local_model(port, payload):
    req = Request(f"http://127.0.0.1:{port}/responses", json.dumps(payload).encode(),
                  {"Content-Type": "application/json"})
    with HTTP.open(req, timeout=TRIAL_SECONDS) as response:
        raw = response.read(REPLY_BYTES + 1)
    if len(raw) > REPLY_BYTES:
        raise ValueError("model reply too large")
    return json.loads(raw)


def invoke(arm, call, documents, search):
    name, args = decode_call(arm, call)
    event = {"name": name, "status": "invalid_call"}
    image = None
    if not args:
        result = {"error": "invalid_call"}
    elif name == "read_fixture":
        result, image = read_public(arm, args["path"], documents)
        event.update(status="path_not_found" if "error" in result else "ok",
                     path=result.get("path"))
    else:
        event["query_sha256"] = digest(args["query"])
        event["option"] = args.get("mode", args.get("where"))
        try:
            result = search(args)
        except (RuntimeError, *STATE_ERRORS):
            result = {"error": "native_tool_failure"}
        event.update(status="native_tool_failure" if "error" in result else
                     "partial" if result["source_failed"] else "ok")
        event.update({k: result[k] for k in ("hits", "source_states", "incomplete") if k in result})
    output = json.dumps(result, separators=(",", ":"))
    if image is not None:
        output = [{"type": "input_text", "text": output},
                  {"type": "input_image", "image_url": image, "detail": "low"}]
    return output, event


def decision(reply, remaining):
    """Classify a completed provider turn before executing any functions."""
    if not reported_model(reply):
        return "unexpected_model", []
    if reply.get("status") != "completed":
        if (reply.get("status") == "incomplete"
                and (reply.get("incomplete_details") or {}).get("reason") == "max_output_tokens"):
            return "output_limit", []
        return "provider_failure", []
    items = reply.get("output")
    if not isinstance(items, list) or not items or any(
            x["type"] not in {"message", "reasoning", "function_call"} for x in items):
        return "protocol_failure", []
    calls = [x for x in items if x["type"] == "function_call"]
    if len(calls) > remaining:
        return "call_limit", calls
    if len(calls) > 1:
        return "protocol_failure", []
    return ("call" if calls else "answer"), calls


def trial(arm, question, documents, model, search, clock=monotonic):
    started = clock()
    history = [{"role": "user", "content": question["question"]}]
    turns, events = [], []
    searched, read = set(), set()
    scoring = None
    attempted = 0
    status = "turn_limit"
    try:
        for i in range(TURN_LIMIT):
            begin = clock()
            reply = model(request(arm, history))
            turns.append({"n": i + 1, "seconds": clock() - begin, "usage": usage(reply),
                          "model": reported_model(reply)})
            status, calls = decision(reply, CALL_LIMIT - attempted)
            attempted += len(calls)
            if status == "answer":
                scoring = grade(question, final_text(reply["output"]), searched, read, documents)
                status = "answered"
                break
            if status != "call":
                if status == "call_limit":
                    events.append({"status": "call_limit", "rejected": len(calls)})
                break
            call, = calls
            if not isinstance(call.get("call_id"), str):
                status = "protocol_failure"
                break
            begin = clock()
            output, event = invoke(arm, call, documents, search)
            events.append({**event, "seconds": clock() - begin})
            searched.update(p for p in event.get("hits", []) if p is not None)
            if event.get("path") is not None:
                read.add(event["path"])
            history.extend(reply["output"])
            history.append({"type": "function_call_output", "call_id": call["call_id"], "output": output})
            status = "turn_limit"
    except TrialDeadline:
        status = "timeout"
    except (AttributeError, *STATE_ERRORS):
        status = "provider_or_protocol_failure"

    native_failed = any(e["status"] in {"native_tool_failure", "partial"} for e in events)
    solved = verdict(status, scoring, native_failed)
    tokens = totals(status, turns)
    return {"status": status, "solved": solved, "score": scoring, "source_failed": native_failed,
            "seconds": clock() - started, "input_tokens": tokens[0], "output_tokens": tokens[1],
            "tool_calls": attempted, "turns": turns, "events": events}


def verdict(status, scoring, native_failed):
    if scoring and scoring["solved"]:
        return True
    if native_failed:
        return None
    if status in {"answered", "turn_limit", "call_limit", "output_limit", "timeout"}:
        return False
    return None


def totals(status, turns):
    if not turns or status in {"timeout", "provider_or_protocol_failure"} or any(
            t["usage"] is None for t in turns):
        return None, None
    return tuple(sum(t["usage"][i] for t in turns) for i in range(2))


def read_jsonl(path):
    if not path.exists():
        return []
    # Only complete lines are receipts; an interrupted final write is missing.
    return [json.loads(line) for line in path.read_text().splitlines(keepends=True)
            if line.endswith("\n")]


def render(out):
    (out / "table.md").write_text(table(json.loads((out / "plan.json").read_text()),
                                       read_jsonl(out / "trials.jsonl")))


def run(opt, limits, model, before_work=lambda: None, local=False):
    work, out, bins = (p.resolve() for p in (opt.work, opt.out, opt.bins))
    work.mkdir(mode=0o700)
    out.mkdir(exist_ok=True)
    (out / "trials.jsonl").touch(exist_ok=False)
    before_work()
    documents = generated_files(decode_rows((HERE / "corpus.jsonl").read_text()))
    corpus = work / "corpus"
    for doc, data in documents.items():
        path = corpus / doc
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data)
    questions = {q["id"]: q for q in hard_questions(read_jsonl(HERE / "questions.jsonl"))}
    plan = schedule(questions.values())
    write_json(out / "plan.json", plan)
    write_json(out / "settings.json", {
        "model": MODEL, "instructions": request("rg", [])["instructions"],
        "tool_schemas": {arm: tools(arm) for arm in ("rg", "files", "spacedrive", "combined")},
        "repeats": REPEATS, "wall_seconds": TRIAL_SECONDS, "model_turns": TURN_LIMIT,
        "max_tool_calls": CALL_LIMIT, "max_results": RESULT_LIMIT, "max_query_bytes": QUERY_BYTES,
        "max_output_tokens_per_turn": OUTPUT_TOKENS, "cgroup": limits, "os": platform.platform(),
        "execution": "local-sandbox" if local else "github-hosted",
        "run_id": os.environ.get("GITHUB_RUN_ID"), "attempt": os.environ.get("GITHUB_RUN_ATTEMPT"),
        "sha": os.environ.get("GITHUB_SHA"), "image": os.environ.get("ImageVersion"),
    })
    signal.signal(signal.SIGALRM, expire)
    unscored = 0
    for (repeat, arm), block in groupby(plan, key=lambda x: (x["repeat"], x["arm"])):
        before_work()
        print(f"Repeat {repeat}: {arm}", flush=True)
        with ExitStack() as stack:
            try:
                search = stack.enter_context(search_setup(arm, bins, work / f"{repeat}-{arm}",
                                                          corpus, documents))
            except (RuntimeError, *STATE_ERRORS):
                search = None
            for key in block:
                if search is None:
                    result = {"status": "setup_failure", "solved": None}
                else:
                    before_work()
                    signal.setitimer(signal.ITIMER_REAL, TRIAL_SECONDS)
                    try:
                        result = trial(arm, questions[key["id"]], documents, model, search)
                    finally:
                        signal.setitimer(signal.ITIMER_REAL, 0)
                unscored += result["solved"] is None
                append(out / "trials.jsonl", {**key, **result})
    render(out)
    return int(bool(unscored))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("out", type=Path)
    parser.add_argument("--work", type=Path)
    parser.add_argument("--bins", type=Path)
    parser.add_argument("--model-port", type=int)
    opt = parser.parse_args()
    if all(v is None for v in (opt.work, opt.bins, opt.model_port)):
        render(opt.out)
        return 0
    if opt.work is None or opt.bins is None or not opt.model_port:
        parser.error("--work, --bins and --model-port are required for measurements")
    _, limits = unit()
    return run(opt, limits, lambda payload: local_model(opt.model_port, payload))


if __name__ == "__main__":
    raise SystemExit(main())
