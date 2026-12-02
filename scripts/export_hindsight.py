#!/usr/bin/env python3
"""Idempotently export every Hindsight bank's documents and memories."""
import argparse, hashlib, json, os, pathlib, time, urllib.error, urllib.parse, urllib.request

def get(url, token, params=None):
    if params:
        url += ("&" if "?" in url else "?") + urllib.parse.urlencode(params)
    req = urllib.request.Request(url, headers={"Authorization": f"Bearer {token}"})
    for attempt in range(3):
        try:
            with urllib.request.urlopen(req, timeout=30) as response:
                return json.load(response)
        except (OSError, urllib.error.HTTPError):
            if attempt == 2: raise
            time.sleep(2 ** attempt)

def pages(api, token, bank, kind):
    offset, result = 0, []
    while True:
        page = get(f"{api}/banks/{urllib.parse.quote(bank, safe='')}/{kind}", token,
                   {"limit": 100, "offset": offset})
        items = page.get("items", [])
        result.extend(items)
        if len(items) < page.get("limit", 100): return result
        offset += len(items)

def frontmatter(meta):
    return "---\n" + "".join(f"{k}: {json.dumps(v, ensure_ascii=False)}\n" for k, v in meta.items()) + "---\n\n"

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--api", default=os.environ.get("HINDSIGHT_API_URL", "https://hindsight.bezrabotnyi.com/v1/default"))
    parser.add_argument("--token-file", default=os.path.expanduser("~/.hindsight/coding-agent.json"))
    parser.add_argument("--output", required=True)
    args = parser.parse_args()
    token = json.load(open(args.token_file))["apiToken"]
    output = pathlib.Path(args.output); output.mkdir(parents=True, exist_ok=True)
    report = {"api": args.api, "banks": [], "generated_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())}
    for bank in get(f"{args.api}/banks", token).get("banks", []):
        bank_id = bank["bank_id"]
        documents = pages(args.api, token, bank_id, "documents")
        memories = pages(args.api, token, bank_id, "memories/list")
        bank_dir = output / urllib.parse.quote(bank_id, safe="")
        bank_dir.mkdir(exist_ok=True)
        for kind, rows in (("document", documents), ("memory", memories)):
            for row in rows:
                row_id = str(row.get("id", "unknown")).replace("/", "_")
                filename_id = row_id[:120] + "-" + hashlib.sha256(row_id.encode()).hexdigest()[:16]
                metadata = {"bank_id": bank_id, "record_type": kind, "record_id": row_id,
                            "created_at": row.get("created_at"), "updated_at": row.get("updated_at"),
                            "tags": row.get("tags", []), "project": row.get("metadata", {}).get("project"),
                            "harness": row.get("metadata", {}).get("harness"), "session": row.get("metadata", {}).get("session")}
                text = row.get("text", "")
                (bank_dir / f"{kind}-{filename_id}.md").write_text(frontmatter(metadata) + text + "\n", encoding="utf-8")
        report["banks"].append({"bank_id": bank_id, "hindsight_documents": len(documents),
                                "exported_documents": len(documents),
                                "hindsight_memories": len(memories),
                                "exported_memories": len(memories),
                                "fact_count": bank.get("fact_count", 0)})
    pathlib.Path(args.output, "REPORT.json").write_text(json.dumps(report, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")

if __name__ == "__main__": main()
