"""Pure request, scoring, and reporting rules for the public Luna benchmark."""

from hashlib import sha256
import json
import random
import re
from statistics import median

from machine_report import ARMS

MODEL = "gpt-6-luna"
REPEATS = 3
TURN_LIMIT = 9
CALL_LIMIT = 8
RESULT_LIMIT = 20
OUTPUT_TOKENS = 2048
TRIAL_SECONDS = 75
QUERY_BYTES = 256
SCOPE = {"rg": ("alder", "birch", "cove"), "files": ("alder", "birch"),
         "spacedrive": ("cove",), "combined": ("alder", "birch", "cove")}
SOURCES = {"files": ("files",), "combined": ("files", "spacedrive")}
PROMPT = (
    "Answer using only the supplied tools and their public benchmark fixture. "
    "Search and inspect evidence as needed. For a request to find a file or image, "
    "answer with its exact fixture-relative path. For other questions, answer with "
    "the shortest factual phrase (no explanation). Cite the exact fixture-relative "
    "paths that support your answer, including every leg of a join. If you cannot "
    "answer, use null. Your final reply must be a JSON object with exactly "
    "two keys: answer (string or null) and evidence (array of path strings)."
)

# Frozen benchmark aliases, not exposed to the model. Media is graded by path.
# Spellings from the public answer key are always accepted for facts.
ALIASES = {
    "meaning-01": ("catch pan beneath the brine vat", "catch pan under the brine vat",
                   "a catch pan beneath the brine vat", "drip tray under the tank",
                   "drip tray", "catch pan", "a drip tray beneath the brine vat"),
    "meaning-02": ("a hand-cranked hoist", "hand-cranked hoist", "manually winched platform",
                   "a manually winched platform", "manually winched lifting platform",
                   "hand-cranked winch", "a hand winch"),
    "meaning-03": ("removable glass cloches", "glass cloches", "glass covers"),
    "meaning-04": ("blue lantern at the west entrance", "a blue lantern at the west entrance",
                   "cobalt lamp at the western entryway", "cobalt lamp at the west entrance",
                   "blue lamp at the western entrance", "a blue lamp marked the west entrance"),
    "meaning-05": ("transparent inspection strips", "clear sight strips",
                   "clear inspection strips", "transparent sight strips"),
    "meaning-06": ("slow paddle", "a slow paddle", "a rotating vane", "rotating vane",
                   "continuous gentle agitation from a rotating vane", "continuous gentle agitation"),
    "join-01": ("n4", "crate n4"),
    "join-02": ("east kiosk", "the east kiosk"),
    "join-03": ("north gallery", "the north gallery"),
    "join-04": ("24", "24 trays", "twenty-four trays"),
}


def hard_questions(questions):
    return [q for q in questions if q["kind"] in {"meaning", "media", "join"}
            or q["id"].startswith("mixed-")]


def schedule(questions):
    """Shuffle questions identically for each arm; rotate arm blocks by repeat."""
    plan = []
    for repeat in range(1, REPEATS + 1):
        order = sorted(q["id"] for q in questions)
        random.Random(repeat).shuffle(order)
        arms = list(ARMS)
        for arm in arms[repeat - 1:] + arms[:repeat - 1]:
            plan.extend({"repeat": repeat, "arm": arm, "id": qid} for qid in order)
    return plan


def tool(name, description, properties):
    return {"type": "function", "name": name, "description": description, "strict": True,
            "parameters": {"type": "object", "properties": properties,
                           "required": list(properties), "additionalProperties": False}}


def tools(arm):
    query = {"type": "string"}
    if arm == "rg":
        search = tool("ripgrep", "ripgrep (rg) recursively searches text lines for a Rust regex. "
                      "Use content for case-insensitive regex matches (matching file paths), "
                      "or files for rg --files with a path glob such as *.txt or *.png.",
                      {"mode": {"type": "string", "enum": ["content", "files"]}, "query": query})
    elif arm == "spacedrive":
        search = tool("spacedrive_search_files", "Spacedrive sd search files searches the "
                      "current library and returns files ranked by relevance. The CLI exposes "
                      "fast, normal and full search modes; use normal unless you need another mode.",
                      {"query": query, "mode": {"type": "string", "enum": ["fast", "normal", "full"]}})
    else:
        selection = (["files"] if arm == "files" else ["both", "files", "spacedrive"])
        description = ("GrepMesh federated_search queries selected sources in parallel and merges "
                       "by reciprocal rank. Sources interpret words in their own way. A failed "
                       "source does not discard other hits. files searches indexed files on "
                       "Alder and Birch.")
        if arm == "combined":
            description += (" spacedrive searches the Cove library through Spacedrive search.files. "
                            "Use both to query both sources.")
        search = tool("federated_search", description,
                      {"query": query, "where": {"type": "string", "enum": selection}})
    return [search, tool("read_fixture", "Read a public text file or view a PNG by its "
                         "fixture-relative path. Only this setup's roots are accessible.",
                         {"path": {"type": "string"}})]


def request(arm, history):
    return {"model": MODEL, "instructions": PROMPT, "input": list(history), "tools": tools(arm),
            "parallel_tool_calls": False, "max_output_tokens": OUTPUT_TOKENS,
            "store": False, "include": ["reasoning.encrypted_content"]}


def decode_call(arm, call):
    """Only these names/fields can cross into the native adapters."""
    name = call.get("name")
    spec = next((t["parameters"] for t in tools(arm) if t["name"] == name), None)
    if spec is None:
        return None, {}
    try:
        args = json.loads(call["arguments"])
    except (ValueError, KeyError, TypeError):
        return name, {}
    props = spec["properties"]
    if not isinstance(args, dict) or args.keys() != props.keys():
        return name, {}
    if any(not isinstance(value, str) or not value.strip() or "\x00" in value
           or len(value.encode("utf-8", "replace")) > QUERY_BYTES
           or ("enum" in props[key] and value not in props[key]["enum"])
           for key, value in args.items()):
        return name, {}
    return name, args


def selected_sources(arm, where):
    return list(SOURCES[arm]) if where == "both" else [where]


def usage(reply):
    value = reply.get("usage")
    if not isinstance(value, dict):
        return None
    counts = [value.get(k) for k in ("input_tokens", "output_tokens")]
    return counts if all(type(n) is int and n >= 0 for n in counts) else None


def reported_model(reply):
    value = reply.get("model")
    return value if isinstance(value, str) and re.fullmatch(
        rf"{MODEL}(?:-\d{{4}}-\d{{2}}-\d{{2}})?", value) else None


def final_text(items):
    return "".join(part["text"] for item in items if item["type"] == "message"
                   for part in item["content"] if part["type"] == "output_text")


def digest(text):
    return sha256(text.encode("utf-8", "replace")).hexdigest()


def normalize(text):
    return " ".join(re.findall(r"[a-z0-9]+", text.casefold()))


def grade(q, raw, searched, read, public_paths):
    try:
        reply = json.loads(raw)
    except ValueError:
        reply = None
    parsed = (isinstance(reply, dict) and reply.keys() == {"answer", "evidence"}
              and (reply["answer"] is None or isinstance(reply["answer"], str))
              and isinstance(reply["evidence"], list)
              and all(isinstance(p, str) for p in reply["evidence"]))
    answer = reply["answer"] if parsed else None
    cited = reply["evidence"] if parsed else []
    gold = set(q["evidence"])
    path_question = q["kind"] in {"exact", "media"}
    answer_ok = isinstance(answer, str) and (
        answer.strip() == q["evidence"][0] if path_question else
        normalize(answer) in {normalize(x) for x in (q["answer"], *ALIASES.get(q["id"], ()))})
    observed = searched | read if q["kind"] == "exact" and not q["id"].startswith("mixed-") else read
    grounded = gold <= set(cited) <= observed
    return {"parsed": parsed, "answer_matches": answer_ok, "grounded": grounded,
            "answer_sha256": digest(raw), "evidence": [p if p in public_paths else None for p in cited],
            "solved": answer_ok and grounded}


def med(rows, field):
    values = [r[field] for r in rows if r[field] is not None]
    return f"{median(values):.1f}" if values else "—"


def table(plan, trials):
    keys = [(r["arm"], r["repeat"], r["id"]) for r in plan]
    recorded = {(r["arm"], r["repeat"], r["id"]): r for r in trials}
    if len(recorded) != len(trials) or len(set(keys)) != len(keys) or set(recorded) - set(keys):
        raise ValueError("duplicate or unplanned trial")
    lines = ["# Luna on the hard federation questions", "",
             "| Metric | " + " | ".join(ARMS.values()) + " |",
             "| --- | " + " | ".join(["---:"] * len(ARMS)) + " |"]
    cells = {}
    for arm in ARMS:
        planned = [key for key in keys if key[0] == arm]
        rows = [recorded[key] for key in planned if key in recorded]
        judged = [r for r in rows if r["solved"] is not None]
        solved = sum(r["solved"] for r in judged)
        cells[arm] = [f"{solved}/{len(judged)} ({solved/len(judged):.1%})" if judged else "—",
                      f"{len(rows)}/{len(planned)}",
                      str(len(rows) - len(judged)),
                      med(judged, "input_tokens"), med(judged, "output_tokens"),
                      str(sum(r["input_tokens"] is not None for r in judged)),
                      med(judged, "tool_calls"), med(judged, "seconds")]
    metrics = ("Solved / scored", "Recorded / planned", "Recorded but unscored",
               "Median input tokens", "Median output tokens", "Scored with token totals",
               "Median tool calls", "Median time (s)")
    lines += ["| " + metric + " | " + " | ".join(cells[a][i] for a in ARMS) + " |"
              for i, metric in enumerate(metrics)]
    lines += ["", "Medians use scored trials; missing or incomplete provider token totals are omitted.",
              "Tool/model/setup failures and missing trials are not counted as ordinary misses.", "",
              "| Question | " + " | ".join(ARMS.values()) + " |",
              "| --- | " + " | ".join(["---:"] * len(ARMS)) + " |"]
    for qid in sorted({key[2] for key in keys}):
        rows = [[r["solved"] for (a, _, q), r in recorded.items()
                 if a == arm and q == qid and r["solved"] is not None] for arm in ARMS]
        lines.append(f"| {qid} | " + " | ".join(f"{sum(x)}/{len(x)}" if x else "—" for x in rows) + " |")
    return "\n".join(lines) + "\n"
