"""Pure result normalization, federation checks, and four-way reporting."""

from pathlib import PurePosixPath
from statistics import median, quantiles
import json

from scoring import rank_evidence


ARMS = {
    "rg": "ripgrep",
    "files": "GrepMesh",
    "spacedrive": "Spacedrive",
    "combined": "GrepMesh + Spacedrive",
}
PHASES = ("cold", "warm")


def fixture_id(path, root, hosts, documents):
    if isinstance(path, str):
        path = PurePosixPath(path)
        root = PurePosixPath(root)
        if path.is_relative_to(root):
            relative = str(path.relative_to(root))
            if relative.split("/")[0] in hosts and relative in documents:
                return relative
    return None  # An unmapped hit still occupies its slot.


def sd_paths(output):
    files = ([row["file"] for row in output["results"]]
             if output.get("results") else output["files"])
    return [row["sd_path"].get("Physical", {}).get("path")
            if isinstance(row["sd_path"], dict) else row["sd_path"] for row in files]


def mcp_value(reply):
    result = reply.get("result")
    if result is None or result.get("isError"):
        raise ValueError(f"MCP failure: {reply}")
    if "structuredContent" in result:
        return result["structuredContent"]
    return json.loads(next(
        (row["text"] for row in result["content"] if row["type"] == "text"), "null"
    ))


def readiness(status):
    return (status["index_state"] == "Ready" and status["search_ready"]
            and not status["reconciling"] and status["indexed_files"] > 0)


def job_state(job):
    return (job or {}).get("status", "not_visible")


def parity(direct, imported, usable):
    # Federation intentionally de-duplicates hit IDs. Compare unique locators
    # in order, not opaque per-library IDs. Never let unknown locators pass.
    expected = list(dict.fromkeys(direct))
    missing = [doc for doc in expected if doc not in imported]
    extra = [doc for doc in imported if doc not in expected]
    return {
        "missing": missing, "extra": extra, "ordered": expected == imported,
        "passed": usable and None not in [*direct, *imported] and expected == imported,
    }


def reach(question, arm):
    if arm != "rg":
        return question["reach"][arm]
    return "full" if question["kind"] in {"exact", "join"} else "unsupported"


def values(samples):
    if not samples:
        return "—"
    p90 = quantiles(samples, n=10, method="inclusive")[-1] if len(samples) > 1 else samples[0]
    return f"{median(samples):.3g} / {p90:.3g} [{min(samples):.3g}–{max(samples):.3g}]"


def query_cell(rows):
    if not rows:
        return "not run"
    labels = sorted({row["reach"] for row in rows})
    ranks = "; ".join(
        ",".join("–" if rank is None else str(rank) for rank in row["ranks"]["evidence"])
        for row in rows
    )
    flagged = sum(bool(row.get("error") or row["incomplete"]) for row in rows)
    return (f"{values([row['ms'] for row in rows])}; "
            f"{'/'.join(labels)}; {ranks}" + (f"; flagged {flagged}" if flagged else ""))


def markdown(queries, rows, resources, checks):
    lines = [
        "# Public machine benchmark",
        "",
        "Latency and resource cells: median / p90 [min–max].",
        "Query cells: ms; expected reach; one evidence-rank vector per repeat "
        "(one-based, – = absent). Flagged includes errors, partial and truncated replies.",
        "See raw JSONL for individual timings, source diagnostics and hits.",
        "",
    ]
    divider = "|---|" + "---|" * len(ARMS)
    for phase in PHASES:
        lines += [f"## {phase.title()} queries", "",
                  "| Question | " + " | ".join(ARMS.values()) + " |", divider]
        for question in queries:
            cells = [query_cell([row for row in rows
                                 if (row["arm"], row["phase"], row["id"])
                                 == (arm, phase, question["id"])]) for arm in ARMS]
            lines.append(f"| {question['id']} | " + " | ".join(cells) + " |")
        lines.append("")
    lines += ["## Resource use", "", "| Measurement | " + " | ".join(ARMS.values()) + " |", divider]
    for key in ("index_ms", "index_cpu_s", "index_peak_mib", "index_bytes",
                "idle_ms", "idle_cpu_s", "idle_peak_mib"):
        cells = [values([r[key] for r in resources if r["arm"] == arm and r.get(key) is not None])
                 for arm in ARMS]
        lines.append(f"| {key} | " + " | ".join(cells) + " |")
    for phase in PHASES:
        observed = [row for row in checks if row["phase"] == phase]
        ratios = [row["peer_ratio"] for row in observed if row["peer_ratio"] is not None]
        controls = [row["files_control_ratio"] for row in observed
                    if row["files_control_ratio"] is not None]
        lines += ["", f"## Federation checks — {phase}", "",
                  f"- Exact compatible Spacedrive hit preservation and order: "
                  f"{sum(row['parity']['passed'] for row in observed)}/{len(observed)}.",
                  f"- Newer standalone build returned at least one additional locator: "
                  f"{sum(bool(row['latest_only']) for row in observed if row['latest_comparable'])}"
                  f"/{sum(row['latest_comparable'] for row in observed)}.",
                  f"- Files hit sequence preserved: "
                  f"{sum(row['files_preserved'] for row in observed)}/{len(observed)}.",
                  f"- Birch peer wire latency ratio (combined / standalone): {values(ratios)} "
                  f"(n={len(ratios)}); {regression(ratios)}.",
                  f"- Files-only control ratio (on adapter-enabled / standalone): {values(controls)} "
                  f"(n={len(controls)}); {regression(controls)}. See methodology for limits and regression threshold."]
    return "\n".join(lines) + "\n"


def comparison(first, second, factor=10):
    """A >10x change is not the same order; report missing/zero cases separately."""
    if first is None or second is None:
        return "unavailable"
    if first == second:
        return "same"
    if min(first, second) == 0:
        return "zero baseline"
    return "same" if max(first, second) / min(first, second) < factor else "changed"


def compare_runs(left, right):
    def series(bundle):
        values_by_key, flagged_by_key = {}, {}
        for row in bundle["queries"]:
            key = row["arm"], row["phase"], row["id"], "query_ms"
            if row.get("error") or row.get("incomplete"):
                flagged_by_key[key] = flagged_by_key.get(key, 0) + 1
            else:
                values_by_key.setdefault(key, []).append(row["ms"])
        for row in bundle["resources"]:
            for key, value in row.items():
                if key not in {"repeat", "arm"} and type(value) in (float, int):
                    values_by_key.setdefault((row["arm"], "resource", "", key), []).append(value)
        return {key: median(series) for key, series in values_by_key.items()}, flagged_by_key

    a, af = series(left)
    b, bf = series(right)
    return [{"measurement": key, "first": a.get(key), "second": b.get(key),
             "first_flagged": af.get(key, 0), "second_flagged": bf.get(key, 0),
             "order": comparison(a.get(key), b.get(key))}
            for key in sorted(a.keys() | b.keys() | af.keys() | bf.keys())]


def score(question, returned):
    ranks = rank_evidence(question["evidence"], returned)
    return {"first": ranks.first, "complete": ranks.complete, "evidence": ranks.evidence}


def ratio(candidate, baseline):
    return candidate / baseline if candidate is not None and baseline else None


def regression(ratios):
    # On a tiny corpus, classify the median ratio, not single jittery tails.
    return ("not measured" if not ratios else
            "slower (>1.25x)" if median(ratios) > 1.25 else "not detected (≤1.25x)")


def federation_check(combined, oracle, files, control, latest):
    imported_sd = [doc for doc, (host, _) in zip(combined["hits"], combined["locators"])
                   if host == "cove"]
    imported_files = [doc for doc, (host, _) in zip(combined["hits"], combined["locators"])
                      if host in {"alder", "birch"}]
    usable = not (combined["incomplete"] or oracle["incomplete"])
    files_usable = not (combined["incomplete"] or files["incomplete"])

    def peer(row):
        return (sum(wire["ms"] for wire in row["wire"])
                if row["wire"] and all(wire["http"] == 200 for wire in row["wire"]) else None)

    return {
        "id": combined["id"], "repeat": combined["repeat"], "phase": combined["phase"],
        "parity": parity(oracle["hits"], imported_sd, usable),
        "files_preserved": files_usable and imported_files == files["hits"],
        "peer_ratio": ratio(peer(combined), peer(files)) if files_usable else None,
        "files_control_ratio": (ratio(control["ms"], files["ms"])
                                if not (control["incomplete"] or files["incomplete"]) else None),
        "latest_only": list(dict.fromkeys(doc for doc in latest["hits"] if doc not in imported_sd)),
        "latest_comparable": not latest["incomplete"] and usable,
    }
