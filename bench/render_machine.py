"""Render downloaded benchmark artifacts and compare the medians of two runs."""

import argparse
import json
from pathlib import Path

from machine_report import ARMS, PHASES, compare_runs, federation_check, markdown


def read_rows(path):
    return [json.loads(line) for line in path.read_text().splitlines()] if path.exists() else []


def bundle(path):
    return {name: read_rows(path / f"{name}.jsonl")
            for name in ("queries", "resources", "errors")}


def matrix_summary(rows, resource_count, questions, arm_count, phases):
    by_query = {}
    for row in rows:
        key = row["repeat"], row["phase"], row["id"]
        by_query.setdefault(key, {})[row["arm"]] = row
    needed = {"combined", "sd-oracle", "files", "files-control", "spacedrive"}
    groups = list(by_query.values())
    complete = [arms for arms in groups if arms.keys() >= needed]
    expected = len(questions) * 3 * len(phases)
    incomplete = (len(complete) != expected or resource_count != 3 * arm_count
                  or len(rows) != expected * (arm_count + 2))
    return groups, complete, incomplete


def render(out, questions):
    data = bundle(out)
    _, groups, incomplete = matrix_summary(data["queries"], len(data["resources"]),
                                            questions, len(ARMS), PHASES)
    checks = [federation_check(arms["combined"], arms["sd-oracle"], arms["files"],
                               arms["files-control"], arms["spacedrive"]) for arms in groups]
    out.mkdir(parents=True, exist_ok=True)
    (out / "federation.jsonl").write_text("".join(json.dumps(row) + "\n" for row in checks))
    report = markdown(questions, data["queries"], data["resources"], checks)
    report += f"\nRaw arm setup errors: {len(data['errors'])}. Incomplete run matrix: {incomplete}.\n"
    if data["errors"]:
        report += "\n" + "\n".join(f"- {row['arm']} repeat {row['repeat']}: "
                                     f"{row['error'].splitlines()[0]}" for row in data["errors"]) + "\n"
    (out / "table.md").write_text(report)
    return int(incomplete or bool(data["errors"]))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("artifact", type=Path)
    parser.add_argument("--compare", type=Path, help="another artifact from the same benchmark setup")
    args = parser.parse_args()
    if args.compare:
        # Keep every change, including unavailable and zero baselines.
        print(json.dumps(compare_runs(bundle(args.artifact), bundle(args.compare)), indent=2))
        return 0
    return render(args.artifact, read_rows(Path(__file__).with_name("questions.jsonl")))


if __name__ == "__main__":
    raise SystemExit(main())
