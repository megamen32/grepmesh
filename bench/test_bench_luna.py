"""Only synthetic unit inputs: no fixture files, processes, network, or clocks."""

import json
from pathlib import Path
import unittest

from luna_protocol import (ARMS, CALL_LIMIT, MODEL, decode_call, grade, hard_questions,
                           request, schedule, table)
from luna_proxy import admit, endpoint_ok, probe_result
from luna_tools import (gm_args, normalize_hits, read_public, rg_args, sd_args, source_failed, source_states)
from run_luna import decision, invoke, totals, trial, verdict

PATH = "alder/badges/card.png"
QUESTION = {"id": "media-example", "kind": "media", "question": "Find the example badge.",
            "answer": "The example badge is on the only card.", "evidence": [PATH]}
REPLY = {"model": MODEL, "status": "completed", "usage": {"input_tokens": 15, "output_tokens": 3}}
CALL = {"type": "function_call", "name": "read_fixture", "call_id": "call_1",
        "arguments": json.dumps({"path": PATH})}


def response(*items):
    return {**REPLY, "output": list(items)}


class LunaTests(unittest.TestCase):
    def test_schedule_and_equal_request_limits(self):
        questions = [{"id": qid, "kind": kind} for qid, kind in (
            ("exact-01", "exact"), ("mixed-01", "exact"), ("join-01", "join"),
            ("meaning-01", "meaning"), ("media-01", "media"))]
        hard = hard_questions(questions)
        self.assertEqual(len(hard), 4)
        plan = schedule(hard)
        self.assertEqual(plan, schedule(list(reversed(hard))))
        self.assertEqual(len(plan), 48)
        self.assertEqual(len({tuple(row.values()) for row in plan}), len(plan))
        for repeat in (1, 2, 3):
            per_arm = [[p["id"] for p in plan if p["repeat"] == repeat and p["arm"] == a]
                       for a in ARMS]
            self.assertTrue(all(order == per_arm[0] for order in per_arm))
        payloads = [request(arm, ["same question"]) for arm in ARMS]
        self.assertEqual(len({json.dumps(x.pop("tools")) for x in payloads}), 4)
        self.assertTrue(all(p == payloads[0] for p in payloads))

    def test_native_tool_boundaries(self):
        for arm, name, args, expected in (
                ("files", "federated_search", {"query": "q", "where": "both"}, {}),
                ("combined", "federated_search", {"query": "q", "where": "both"},
                 {"query": "q", "where": "both"}),
                ("rg", "ripgrep", {"mode": "content", "query": "--no-ignore"},
                 {"mode": "content", "query": "--no-ignore"}),
                ("rg", "ripgrep", {"mode": "files", "query": "q" * 257}, {}),
                ("rg", "exec", {"command": "ls"}, {})):
            self.assertEqual(decode_call(arm, {"name": name, "arguments": json.dumps(args)})[1], expected)
        self.assertIn("--regexp=--no-ignore", rg_args("rg", Path("/public"), {
            "mode": "content", "query": "--no-ignore"}))
        self.assertIn("--glob=*.txt", rg_args("rg", Path("/public"), {"mode": "files", "query": "*.txt"}))
        self.assertEqual(sd_args(["sd"], {"mode": "normal", "query": "--flag"})[-2:], ["--", "--flag"])
        self.assertEqual(gm_args("combined", {"where": "both", "query": "test"})["sources"],
                         ["files", "spacedrive"])
        self.assertEqual(gm_args("files", {"where": "files", "query": "test"})["sources"], ["files"])
        docs = {PATH: b"png", "cove/note.txt": b"public synthetic note"}
        self.assertEqual(normalize_hits([("cove", "/public/" + PATH), ("alder", "/public/" + PATH),
                                         ("alder", "/public/" + PATH)], "/public", docs, "files"),
                         [None, PATH, PATH])
        self.assertEqual(read_public("files", "cove/note.txt", docs), ({"error": "path_not_found"}, None))
        self.assertEqual(read_public("rg", "../outside", docs), ({"error": "path_not_found"}, None))
        self.assertEqual(read_public("combined", "cove/note.txt", docs)[0]["text"], "public synthetic note")
        self.assertEqual(source_states({"files": {"state": "ok"}, "spacedrive": {"state": "timeout"},
                                        "unknown secret": {"state": "error"}}),
                         {"files": "ok", "spacedrive": "timeout"})
        for arm, where, partial, states, expected in (
                ("files", "files", False, {"files": "ok"}, False),
                ("files", "files", True, {"files": "ok"}, True),
                ("combined", "both", False, {"files": "ok"}, True),
                ("combined", "both", False, {"files": "ok", "spacedrive": "error"}, True),
                ("combined", "files", False, {"files": "ok", "spacedrive": "error"}, False)):
            self.assertEqual(source_failed(arm, where, partial, states), expected)
        _, rejected = invoke("rg", {**CALL, "name": "arbitrary_command"}, docs, self.fail)
        self.assertEqual(rejected, {"name": None, "status": "invalid_call"})

    def test_grade_requires_correct_fact_and_all_read_evidence(self):
        q = {"id": "join-01", "kind": "join", "answer": "Crate N4.",
             "evidence": ["alder/a.txt", "birch/b.txt"]}
        evidence = set(q["evidence"])
        for answer, cited, read, solved in (
                ("N4", q["evidence"], evidence, True),
                ("N4", q["evidence"], {"alder/a.txt"}, False),
                ("N4", ["alder/a.txt"], evidence, False),
                ("N4", [*q["evidence"], "/private/secret"], evidence, False),
                ("B7", q["evidence"], evidence, False),
                (None, [], evidence, False)):
            scored = grade(q, json.dumps({"answer": answer, "evidence": cited}), evidence, read, evidence)
            self.assertEqual(scored["solved"], solved)
            self.assertNotIn("/private/secret", json.dumps(scored))
        self.assertFalse(grade(q, "not JSON", evidence, evidence, evidence)["parsed"])
        self.assertFalse(grade(QUESTION, json.dumps({"answer": PATH, "evidence": [PATH]}),
                               {PATH}, set(), {PATH})["solved"])

    def test_provider_rules_and_deadlines(self):
        for packet, left, expected in (
                (response(CALL), 1, "call"),
                (response(CALL), 0, "call_limit"),
                (response(CALL, CALL), 2, "protocol_failure"),
                ({**response(CALL), "model": MODEL + "-2027-01-01"}, 2, "call"),
                ({**response(CALL), "model": "other-model"}, 2, "unexpected_model"),
                ({**response(CALL), "status": "failed"}, 2, "provider_failure"),
                ({**response(CALL), "status": "incomplete",
                  "incomplete_details": {"reason": "max_output_tokens"}}, 2, "output_limit")):
            self.assertEqual(decision(packet, left)[0], expected)
        self.assertEqual(totals("answered", [{"usage": [15, 3]}, {"usage": [20, 1]}]), (35, 4))
        self.assertEqual(totals("answered", [{"usage": None}]), (None, None))
        self.assertEqual(totals("timeout", [{"usage": [10, 1]}]), (None, None))
        self.assertEqual(verdict("timeout", None, False), False)
        self.assertIsNone(verdict("answered", {"solved": False}, True))
        self.assertIsNone(verdict("provider_failure", None, False))
        self.assertTrue(verdict("answered", {"solved": True}, True))

    def test_fresh_agent_loop_with_image_and_raw_receipt(self):
        packet = response({"type": "message", "content": [{"type": "output_text", "text":
                          json.dumps({"answer": PATH, "evidence": [PATH]})}]})
        packets = iter([response(CALL), packet])
        requests = []

        def model(body):
            requests.append(body)
            return next(packets)

        result = trial("rg", QUESTION, {PATH: b"png"}, model, self.fail, lambda: 0)
        self.assertEqual(requests[0]["input"], [{"role": "user", "content": QUESTION["question"]}])
        self.assertIn("data:image/png;base64,cG5n", json.dumps(requests[1]))
        self.assertTrue(result["solved"])
        self.assertEqual((result["input_tokens"], result["output_tokens"], result["tool_calls"]), (30, 6, 1))
        self.assertNotIn("base64", json.dumps(result))
        limited = trial("rg", QUESTION, {PATH: b"png"}, lambda _: response(CALL), self.fail, lambda: 0)
        self.assertEqual((limited["status"], limited["tool_calls"]), ("call_limit", CALL_LIMIT + 1))

    def test_probe_classification_table(self):
        rows = ((REPLY, True), ({**REPLY, "status": "failed"}, False),
                ({**REPLY, "model": "other"}, False),
                ({**REPLY, "usage": None}, False), ([], False))
        for candidate, expected in rows:
            with self.subTest(candidate=candidate):
                self.assertEqual(probe_result(candidate), expected)

    def test_public_table_and_proxy_admission(self):
        plan = schedule([QUESTION])
        row = {**plan[0], "solved": True, "input_tokens": 30, "output_tokens": 6,
               "tool_calls": 1, "seconds": 2}
        unavailable = {**plan[1], "solved": None}
        output = table(plan, [row, unavailable])
        self.assertIn("| Solved / scored | 1/1 (100.0%) | — | — | — |", output)
        self.assertIn("| Recorded / planned | 1/3 | 1/3 | 0/3 | 0/3 |", output)
        self.assertIn("| Recorded but unscored | 0 | 1 | 0 | 0 |", output)
        with self.assertRaises(ValueError):
            table(plan, [row, row])
        self.assertTrue(endpoint_ok("https://proxy.example/v1/responses"))
        for bad in ("http://proxy.example/v1/responses", "https://key@proxy.example/responses",
                    "https://proxy.example/responses?auth=key", "https://proxy.example/chat"):
            self.assertFalse(endpoint_ok(bad))
        self.assertTrue(admit({"model": MODEL, "store": False}))
        self.assertFalse(admit({"model": MODEL, "store": True}))
        self.assertFalse(admit({"model": "another", "store": False}))


if __name__ == "__main__":
    unittest.main()
