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


def render(out, questions):
    data = bundle(out)
    by_query = {}
    for row in data["queries"]:
        key = row["repeat"], row["phase"], row["id"]
        by_query.setdefault(key, {})[row["arm"]] = row
    checks = [
        federation_check(arms["combined"], arms["sd-oracle"], arms["files"],
                         arms["files-control"], arms["spacedrive"])
        for arms in by_query.values()
        if arms.keys() >= {"combined", "sd-oracle", "files", "files-control", "spacedrive"}
    ]
    (out / "federation.jsonl").write_text("".join(json.dumps(row) + "\n" for row in checks))
    report = markdown(questions, data["queries"], data["resources"], checks)
    expected = len(questions) * 3 * len(PHASES)
    incomplete = (len(checks) != expected or len(data["resources"]) != 3 * len(ARMS)
                  or len(data["queries"]) != expected * (len(ARMS) + 2))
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
