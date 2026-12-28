"""The questions have exactly the answers that a plain read of the files gives."""
import json, os, re, subprocess, sys, tempfile, unittest

HERE = os.path.dirname(os.path.abspath(__file__))


class SampleTest(unittest.TestCase):
    def test_answers_match_a_plain_read(self):
        with tempfile.TemporaryDirectory() as folder:
            out = os.path.join(folder, "sample")
            subprocess.run([sys.executable, os.path.join(HERE, "make_sample.py"), "seed", out], check=True)
            questions = json.load(open(out + "-answers.json"))
            files = [os.path.relpath(os.path.join(d, f), out) for d, _, names in os.walk(out) for f in names]
            texts = {p: open(os.path.join(out, p), "rb").read().decode("utf-8", "ignore") for p in files if not p.endswith(".docx")}
            self.assertEqual(len(questions), 11)
            for q in (q for q in questions if q["id"] != "docx"):
                pattern = q["query"] if q.get("regex") else re.escape(q["query"])
                inside = q.get("folder", "")
                found = sorted(p for p, t in texts.items() if p.startswith(inside) and re.search(pattern, t, re.I))
                self.assertEqual(found, q["paths"], q["id"])


if __name__ == "__main__":
    unittest.main()
