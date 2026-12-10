#!/usr/bin/env python3
"""Aggregate frozen retrieval receipts and independent grades; never read answers.

Default mode requires all 96 scheduled native receipts. --allow-incomplete is
explicit progress/sanity mode and can never report an accepted quality gate.
Stdout/output contains aggregates and task IDs, never queries, facts or paths.
"""
import argparse
import hashlib
import json
import math
from pathlib import Path
import statistics
import sys

BASE = Path(__file__).resolve().parent
ENGINES = ("grepmesh", "xerj")
TOKEN_FIELDS = {"input_tokens", "cached_input_tokens", "cache_write_input_tokens",
                "output_tokens", "reasoning_output_tokens"}


class MetricInputError(ValueError):
    pass


def require(condition, message):
    if not condition:
        raise MetricInputError(message)


def load(path):
    return json.loads(path.read_text())


def fingerprint(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def numeric(value, name):
    require(isinstance(value, (int, float)) and not isinstance(value, bool)
            and math.isfinite(value) and value >= 0, "invalid numeric field: " + name)
    return value


def percentile(values, fraction):
    """Linear interpolation at (n-1)*fraction, including single-observation sets."""
    if not values:
        return None
    values = sorted(values)
    position = (len(values) - 1) * fraction
    left = int(position)
    right = min(left + 1, len(values) - 1)
    return round(values[left] + (values[right] - values[left]) * (position - left), 4)


def timing(values):
    return {"count": len(values), "p50": percentile(values, .5),
            "p95": percentile(values, .95), "sum": round(sum(values), 4)}


def unique(rows, key, label):
    result = {}
    for row in rows:
        ident = key(row)
        require(ident not in result, "duplicate " + label)
        result[ident] = row
    return result


def retrieval_metrics(path, tasks):
    rows = [json.loads(line) for line in path.read_text().splitlines() if line.strip()]
    keyed = unique(rows, lambda r: (r["engine"], r["task_id"]), "raw engine/task")
    expected = {(engine, task) for engine in ENGINES for task in tasks}
    require(set(keyed) == expected, "raw receipts missing or unexpected engine/task")
    output = {}
    for engine in ENGINES:
        scored = []
        errors = partial = repeated = 0
        latencies = []
        for ident, task in tasks.items():
            row = keyed[engine, ident]
            latencies.append(numeric(row["elapsed_ms"], "elapsed_ms"))
            failed = bool(row.get("error"))
            errors += failed
            require(failed or isinstance(row.get("partial"), bool), "raw partial field missing")
            partial += row.get("partial") is True
            # Strict preregistered primary citations only; no post-output source
            # alternatives. Semantic equivalent sources belong to the judge.
            gold = {fact["citation"]["path"] for fact in task["expected_facts"]}
            locators = [] if failed else row["locators"][:5]
            seen = set()
            relevant = []
            for locator in locators:
                document = locator["path"]
                require(isinstance(document, str) and not document.startswith("/"),
                        "raw document identity must be corpus-relative")
                repeated += document in seen
                relevant.append(document in gold and document not in seen)
                seen.add(document)
            if not task["answerable"]:
                continue
            require(bool(gold), "positive task has no preregistered primary citation")
            first = next((rank for rank, yes in enumerate(relevant, 1) if yes), None)
            dcg = sum(1 / math.log2(rank + 1) for rank, yes in enumerate(relevant, 1) if yes)
            ideal = sum(1 / math.log2(rank + 1) for rank in range(1, min(5, len(gold)) + 1))
            scored.append({"task_id": ident, "natural_language": task["class"] == "natural_language",
                           "hit": first is not None, "recall": sum(relevant) / len(gold),
                           "rr": 1 / first if first else 0., "ndcg": dcg / ideal})

        def summarize(items):
            require(bool(items), "empty retrieval denominator")
            return {"positive_tasks": len(items), "hits_at_5": sum(x["hit"] for x in items),
                    "hit_rate_at_5": round(statistics.mean(x["hit"] for x in items), 6),
                    "macro_recall_at_5": round(statistics.mean(x["recall"] for x in items), 6),
                    "mrr_at_5": round(statistics.mean(x["rr"] for x in items), 6),
                    "binary_ndcg_at_5": round(statistics.mean(x["ndcg"] for x in items), 6)}

        output[engine] = {"all_positive": summarize(scored),
                          "natural_language": summarize([x for x in scored if x["natural_language"]]),
                          "latency_ms": timing(latencies), "errors": errors, "partial": partial,
                          "duplicate_document_positions": repeated,
                          "task_hits": [{"task_id": x["task_id"], "hit": x["hit"]} for x in scored]}
    return output


def native_metrics(runs, tag, schedule_path, tasks, grade_path, allow_incomplete):
    schedule = load(schedule_path)["schedule"]
    scheduled = unique(schedule, lambda r: (r["engine"], r["pass"], r["task_id"]), "scheduled trial")
    expected = {(engine, passno, task) for engine in ENGINES for passno in (1, 2) for task in tasks}
    require(set(scheduled) == expected and len(scheduled) == 96, "schedule must contain exactly 96 trials")
    receipts = []
    for path in sorted(runs.glob(tag + "-*.json")):
        if path == schedule_path or path.name.endswith("-schedule.json"):
            continue
        receipts.append(load(path))
    keyed = unique(receipts, lambda r: (r["engine"], r["pass"], r["task_id"]), "native engine/pass/task")
    unique(receipts, lambda r: r["trial_id"], "native trial ID")
    require(set(keyed) <= expected, "unexpected native trial")
    missing = expected - set(keyed)
    require(allow_incomplete or not missing, "native receipts incomplete; use --allow-incomplete only for progress")
    grades = None
    if grade_path:
        grades = unique(load(grade_path)["grades"], lambda r: (r["engine"], r["pass"], r["task_id"]), "grade engine/pass/task")
        require(set(grades) <= expected, "unexpected independent grade")
        require(allow_incomplete or set(grades) == expected, "independent grades incomplete")
        for key, grade in grades.items():
            require(key in keyed, "grade lacks corresponding receipt")
            require(grade["trial_id"] == keyed[key]["trial_id"]
                    and grade["answer_sha256"] == keyed[key]["answer_sha256"], "grade/receipt identity mismatch")
            require(grade["verdict"] in ("PASS", "FAIL"), "invalid independent verdict")
            require(grade["verdict"] != "PASS" or not grade["deterministic_errors"],
                    "PASS grade conflicts with deterministic integrity errors")

    output = {}
    for engine in ENGINES:
        rr = [r for key, r in keyed.items() if key[0] == engine]
        counters = {}
        for field in ("mcp_calls_attempted", "mcp_calls_completed", "mcp_calls_errors",
                      "native_mcp_calls_attempted", "source_bytes", "tool_response_bytes"):
            counters[field] = sum(numeric(r[field], field) for r in rr)
        for receipt in rr:
            require(receipt["mcp_calls_attempted"] == receipt["mcp_calls_completed"] + receipt["mcp_calls_errors"],
                    "native attempted/completed/error counters inconsistent")
        tokens = {}
        unreported = []
        events = 0
        for receipt in rr:
            require(isinstance(receipt["usage"], list), "usage events missing")
            if not receipt["usage"]:
                unreported.append({"task_id": receipt["task_id"], "pass": receipt["pass"]})
            for usage in receipt["usage"]:
                events += 1
                require("input_tokens" in usage and "output_tokens" in usage, "usage event lacks observed token totals")
                require(set(usage) <= TOKEN_FIELDS, "unrecognized usage fields require explicit schema review")
                for field, value in usage.items():
                    tokens[field] = tokens.get(field, 0) + numeric(value, field)
        item = {"receipts": len(rr), "counters": counters,
                "elapsed_seconds": timing([numeric(r["elapsed_seconds"], "elapsed_seconds") for r in rr]),
                "execution_not_completed": sum(r["execution_status"] != "completed" for r in rr),
                "status_not_completed": sum(r["status"] != "completed" for r in rr),
                "protocol_violation_trials": sum(bool(r["protocol_violations"]) for r in rr),
                "token_usage": {"observed_events": events, "observed_totals": tokens,
                                "trials_without_usage": unreported},
                "answer_quality": None}
        if grades is not None:
            gg = [g for key, g in grades.items() if key[0] == engine]
            positives = [g for g in gg if tasks[g["task_id"]]["answerable"]]
            per_pass = {}
            for passno in (1, 2):
                subset = [g for g in gg if g["pass"] == passno]
                nl = [g for g in subset if tasks[g["task_id"]]["class"] == "natural_language"]
                neg = [g for g in subset if not tasks[g["task_id"]]["answerable"]]
                per_pass[str(passno)] = {"natural_language_pass": sum(g["verdict"] == "PASS" for g in nl),
                                         "natural_language_total": len(nl),
                                         "negative_pass": sum(g["verdict"] == "PASS" for g in neg),
                                         "negative_total": len(neg)}
            passed = sum(g["verdict"] == "PASS" for g in positives)
            complete = len(rr) == len(gg) == 48 and len(positives) == 40
            accepted = complete and passed >= 34 and all(
                p["natural_language_total"] == 7 and p["natural_language_pass"] >= 6
                and p["negative_total"] == 4 and p["negative_pass"] == 4 for p in per_pass.values())
            item["answer_quality"] = {"complete": complete, "positive_pass": passed,
                                      "positive_total": len(positives), "positive_success_rate": passed / len(positives) if positives else None,
                                      "passes": per_pass, "accepted": bool(accepted and not missing and len(grades) == 96),
                                      "task_passes": [{"task_id": g["task_id"], "pass": g["pass"],
                                                       "passed": g["verdict"] == "PASS"} for g in gg]}
        output[engine] = item
    return {"complete96": not missing, "observed": len(keyed), "expected": 96,
            "grades_complete96": grades is not None and set(grades) == expected,
            "independent_grade_count": len(grades) if grades is not None else None,
            "missing": [{"engine": e, "pass": p, "task_id": t} for e, p, t in sorted(missing)],
            "engines": output}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--tasks", type=Path, default=BASE / "contract/tasks.json")
    parser.add_argument("--raw-baseline", type=Path, default=BASE / "runs/literal-baseline.jsonl")
    parser.add_argument("--raw-candidate", type=Path, default=BASE / "runs/literal-candidate2.jsonl")
    parser.add_argument("--runs", type=Path, default=BASE / "runs")
    parser.add_argument("--tag", default="final-v1")
    parser.add_argument("--schedule", type=Path)
    parser.add_argument("--grades", type=Path)
    parser.add_argument("--allow-incomplete", action="store_true")
    parser.add_argument("--out", type=Path)
    args = parser.parse_args()
    tasks = unique(load(args.tasks)["tasks"], lambda t: t["id"], "task ID")
    require(len(tasks) == 24 and sum(t["answerable"] for t in tasks.values()) == 20
            and sum(t["class"] == "natural_language" for t in tasks.values()) == 7,
            "frozen task denominator mismatch")
    schedule = args.schedule or args.runs / (args.tag + "-schedule.json")
    report = {"schema": "quality85-metrics-v1",
              "definitions": {
                  "raw_gold": "Unique preregistered primary citation paths in quality85 tasks.expected_facts; alternatives excluded.",
                  "hit_at_5": "At least one primary gold document among first five returned positions.",
                  "macro_recall_at_5": "Mean fraction of unique primary gold documents retrieved, over 20 positive tasks.",
                  "mrr_at_5": "Mean reciprocal rank of first primary gold hit; zero if absent in first five.",
                  "binary_ndcg_at_5": "DCG=sum(relevance/log2(rank+1)), first occurrence per gold document only; IDCG fills min(5,gold_count) positions. Macro mean over positives.",
                  "duplicates": "Repeated document positions consume rank but receive relevance only once. Duplicate/missing trials are errors, never dropped.",
                  "answer_success": "Independent grades only: >=34/40 positives, >=6/7 natural-language and 4/4 negatives in EACH pass; complete96 required.",
                  "usage": "Observed native usage events summed by field; no cost estimate, no token inference. Missing usage is explicitly reported.",
                  "timing": "P50/P95 linear interpolation at (n-1)*p. Sum is aggregate trial work, not parallel wall-clock elapsed."},
              "input_sha256": {"tasks": fingerprint(args.tasks), "raw_baseline": fingerprint(args.raw_baseline),
                               "raw_candidate": fingerprint(args.raw_candidate), "schedule": fingerprint(schedule)},
              "raw_retrieval": {"baseline": retrieval_metrics(args.raw_baseline, tasks),
                                "candidate2": retrieval_metrics(args.raw_candidate, tasks)},
              "native": native_metrics(args.runs, args.tag, schedule, tasks, args.grades, args.allow_incomplete)}
    if args.grades:
        report["input_sha256"]["independent_grades"] = fingerprint(args.grades)
    encoded = json.dumps(report, ensure_ascii=False, indent=2) + "\n"
    if args.out:
        args.out.write_text(encoded)
        print(json.dumps({"written": True, "native_receipts": report["native"]["observed"],
                          "complete96": report["native"]["complete96"]}))
    else:
        print(encoded, end="")


if __name__ == "__main__":
    try:
        main()
    except (ValueError, KeyError, TypeError, OSError) as error:
        # Do not leak potentially private payloads/paths from malformed input.
        message = str(error) if isinstance(error, MetricInputError) else "invalid metrics input"
        print(json.dumps({"error": message, "kind": type(error).__name__}), file=sys.stderr)
        raise SystemExit(2)
