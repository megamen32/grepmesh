"""The questions have exactly the answers that a plain read of the files gives. Pure: nothing touches the disk."""
import os
import re
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from ask_grepmesh import arguments, reply
from check import judge, request
from make_sample import build


class SampleTest(unittest.TestCase):
    def test_answers_match_a_plain_read(self):
        files, questions = build("seed")
        texts = {p: data.decode("utf-8", "ignore") for p, data in files.items() if not p.endswith(".docx")}
        self.assertEqual(len(questions), 11)
        for q in (q for q in questions if q["id"] != "docx"):
            pattern = q["query"] if q.get("regex") else re.escape(q["query"])
            inside = q["folder"] + "/" if q.get("folder") else ""
            found = sorted(p for p, t in texts.items() if p.startswith(inside) and re.search(pattern, t, re.I))
            self.assertEqual(found, q["paths"], q["id"])

    def test_same_seed_same_sample(self):
        self.assertEqual(build("a"), build("a"))
        self.assertNotEqual(build("a")[1], build("b")[1])

    def test_judge(self):
        q = {"query": "x", "paths": ["a/b"], "folder": "a"}
        self.assertEqual(request(q, "d:")["path"], "d:/a")
        self.assertEqual(judge(q, "d:", {"paths": ["d:/a/b"], "complete": True}), "")
        self.assertIn("complete False", judge(q, "d:", {"paths": ["d:/a/b"], "complete": False}))
        self.assertIn("extra ['d:/c']", judge(q, "d:", {"paths": ["d:/a/b", "d:/c"], "complete": True}))

    def test_the_client_is_asked_and_understood(self):
        q = {"query": "-x", "path": "d:/a", "regex": True}
        self.assertEqual(arguments(q), ["--json", "--regex", "--in", "d:/a", "--", "-x"])
        self.assertIn("--ignore-case", arguments({**q, "regex": False}))
        line = '{"path": "d:/a/b"}\n'
        self.assertEqual(reply(0, line + line), {"paths": ["d:/a/b"], "complete": True})
        self.assertEqual(reply(1, ""), {"paths": [], "complete": True})
        self.assertFalse(reply(2, line)["complete"])


if __name__ == "__main__":
    unittest.main()
