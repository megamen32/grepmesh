"""Pure benchmark tests; no benchmark service, clock, files or network."""

import unittest
from pathlib import Path

from machine_report import (compare_runs, comparison, federation_check, fixture_id,
                            job_state, markdown, mcp_value, parity, query_cell, ratio,
                            reach, readiness, regression, score, sd_paths, values)
from run_machine import (call_plan, gm_config, gm_search, message, proc_usage, ripgrep_hits,
                         sd_request, sd_search, unit_allowed)
from render_machine import matrix_summary


class Normalize(unittest.TestCase):
    def test_scoped_locator(self):
        for path, hosts, want in [
            ("/c/birch/n.txt", {"birch"}, "birch/n.txt"),
            ("/c/birch/n.txt", {"alder"}, None),
            ("/other/birch/n.txt", {"birch"}, None),
            ("n.txt", {"birch"}, None),
            (None, {"birch"}, None),
        ]:
            with self.subTest(path=path, hosts=hosts):
                self.assertEqual(fixture_id(path, "/c", hosts, {"birch/n.txt"}), want)

    def test_order_and_envelopes(self):
        a = {"sd_path": {"Physical": {"path": "/cove/x"}}}
        b = {"sd_path": {"Content": "unknown"}}
        for payload, expected in [
            ({"results": [{"file": a}, {"file": b}], "files": [b]}, ["/cove/x", None]),
            ({"results": [], "files": [a]}, ["/cove/x"]),
            ({"files": []}, []),
        ]:
            self.assertEqual(sd_paths(payload), expected)
        for envelope in [{"structuredContent": {"files": []}},
                         {"content": [{"type": "text", "text": '{"files": []}'}]}]:
            self.assertEqual(mcp_value({"result": envelope}), {"files": []})
        with self.assertRaises(ValueError):
            mcp_value({"result": {"isError": True}})

    def test_ready_status(self):
        ready = {"indexed_files": 2, "search_ready": True, "reconciling": False,
                 "index_state": "Ready"}
        self.assertTrue(readiness(ready))
        for key, value in [("indexed_files", 0), ("reconciling", True),
                           ("search_ready", False), ("index_state", "Building")]:
            self.assertFalse(readiness({**ready, key: value}))
        self.assertEqual([job_state(None), job_state({"status": "completed"})],
                         ["not_visible", "completed"])

    def test_adapters_and_proc_stats(self):
        self.assertEqual(ripgrep_hits(b"a\x00b\x00", b"b\x00c\x00").hits,
                         [("all", "a"), ("all", "b"), ("all", "c")])
        self.assertEqual(sd_search({"files": [], "pagination": {"has_next": True}}).incomplete,
                         True)
        page = gm_search({"hits": [{"source": "files",
                                    "locator": {"source_host": "birch", "path": "/b"}},
                                   {"source": "spacedrive", "locator": {"path": "/c"}}],
                          "source_status": {}, "partial": False, "truncated": False})
        self.assertEqual(page.hits, [("birch", "/b"), ("cove", "/c")])
        self.assertEqual(proc_usage("813 (space ) name) S " + " ".join(map(str, range(1, 23)))),
                         (2, 50, 21))

    def test_requests(self):
        self.assertNotIn("id", message(None, "notifications/initialized", {}))
        self.assertEqual(sd_request("red fish")["params"]["arguments"]["input"],
                         {"query": "red fish", "scope": "Library", "mode": "Normal",
                          "filters": {}, "sort": {"field": "Relevance", "direction": "Desc"},
                          "pagination": {"limit": 100, "offset": 0}})
        config = gm_config(Path("/corpus/birch"), Path("/private"), "birch", 123)
        self.assertEqual((config["bind"], config["root"], config["index_path"]),
                         ("127.0.0.1:123", "/corpus/birch", "/private/db/index.sqlite"))


class Report(unittest.TestCase):
    def test_parity(self):
        for expected, observed, usable, passed in [
            (["a", "a", "b"], ["a", "b"], True, True),
            (["a", "b"], ["b", "a"], True, False),
            (["a", "b"], ["a"], True, False),
            ([], [], False, False),
            ([None], [None], True, False),
            ([], ["unexpected"], True, False),
        ]:
            with self.subTest(expected=expected, observed=observed):
                self.assertEqual(parity(expected, observed, usable)["passed"], passed)

    def test_file_comparison_and_ratio(self):
        base = {"id": "join-01", "repeat": 1, "phase": "cold", "ms": 10, "hits": ["f"],
                "incomplete": False, "wire": [{"http": 200, "ms": 2}]}
        combined = {**base, "hits": ["s", "f"], "locators": [("cove", "s"), ("alder", "f")],
                    "wire": [{"http": 200, "ms": 3}]}
        row = federation_check(combined, {**base, "hits": ["s"]}, base,
                               {**base, "ms": 8}, {**base, "hits": ["s", "other"]})
        self.assertTrue(row["parity"]["passed"])
        self.assertTrue(row["files_preserved"])
        self.assertEqual((row["peer_ratio"], row["files_control_ratio"], row["latest_only"]),
                         (1.5, 0.8, ["other"]))
        self.assertIsNone(ratio(4, 0))
        self.assertIn("slower", regression([1.5]))
        self.assertIn("not detected", regression([1.25]))
        self.assertEqual(regression([]), "not measured")

    def test_markdown_and_ranks(self):
        q = {"id": "join-01", "kind": "join", "evidence": ["x", "z"], "reach": {"combined": "full"}}
        self.assertEqual((reach(q, "rg"), reach(q, "combined")), ("full", "full"))
        self.assertEqual(reach({**q, "kind": "meaning"}, "rg"), "unsupported")
        self.assertEqual(score(q, [None, "z", "z"]), {"first": 2, "complete": None, "evidence": (None, 2)})
        self.assertEqual(values([]), "—")
        self.assertEqual(query_cell([]), "not run")
        row = {"id": q["id"], "arm": "rg", "phase": "cold", "reach": "full", "ms": 1,
               "ranks": score(q, ["z"]), "incomplete": True}
        report = markdown([q], [row], [], [])
        for text in ("## Warm queries", "GrepMesh + Spacedrive", "–,1; flagged 1", "index_bytes"):
            self.assertIn(text, report)

    def test_machine_policy_and_call_planning(self):
        limits = {"cpu.max": "200000 100000", "memory.high": str(4 << 30),
                  "memory.max": str(6 << 30), "memory.swap.max": str(1 << 30),
                  "pids.max": "384"}
        self.assertTrue(unit_allowed("github-hosted", "runner", "system.slice/grepmesh-bench-x", limits))
        self.assertFalse(unit_allowed("self-hosted", "runner", "system.slice/grepmesh-bench-x", limits))
        self.assertFalse(unit_allowed("github-hosted", "server-100", "system.slice/grepmesh-bench-x", limits))
        self.assertEqual(call_plan("combined", 1, 0), ("combined", "files-control", "sd-oracle"))
        self.assertEqual(call_plan("combined", 1, 1), ("files-control", "combined", "sd-oracle"))
        self.assertEqual(call_plan("rg", 1, 0), ("rg",))

    def test_matrix_summary(self):
        rows = [{"repeat": 1, "phase": "cold", "id": "q", "arm": arm}
                for arm in ("combined", "sd-oracle", "files", "files-control", "spacedrive")]
        groups, complete, incomplete = matrix_summary(rows, 4, [{"id": "q"}], 1, ("cold",))
        self.assertEqual((len(groups), len(complete)), (1, 1))
        self.assertTrue(incomplete)  # Deliberately partial expected matrix.

    def test_rerun_order(self):
        for a, b, expected in [(None, 1, "unavailable"), (0, 0, "same"), (0, 5, "zero baseline"),
                               (1, 9.9, "same"), (10, 1, "changed")]:
            self.assertEqual(comparison(a, b), expected)
        a = {"queries": [{"arm": "rg", "phase": "cold", "id": "q", "ms": 100}],
             "resources": [{"arm": "files", "repeat": 1, "index_bytes": 4}]}
        b = {"queries": [{**a["queries"][0], "ms": 5}], "resources": []}
        self.assertEqual([row["order"] for row in compare_runs(a, b)], ["unavailable", "changed"])

    def test_rerun_separates_failed_observations(self):
        row = {"arm": "rg", "phase": "cold", "id": "q", "ms": 10}
        first = {"queries": [row, {**row, "ms": 999, "incomplete": True}], "resources": []}
        second = {"queries": [{**row, "ms": 1, "error": "timeout"}], "resources": []}
        self.assertEqual(compare_runs(first, second), [{
            "measurement": ("rg", "cold", "q", "query_ms"), "first": 10, "second": None,
            "first_flagged": 1, "second_flagged": 1, "order": "unavailable",
        }])
