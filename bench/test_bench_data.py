import json
from pathlib import Path
import struct
import subprocess
import sys
import tempfile
import unittest
import zlib

from generate_corpus import decode_rows, generated_files, png
from scoring import Ranks, rank_evidence


class RankTests(unittest.TestCase):
    def test_positions(self):
        for evidence, returned, expected in [
            (["A"], ["A", "B"], Ranks((1,), 1, 1)),
            (["A"], ["B", "A"], Ranks((2,), 2, 2)),
            (["A"], ["a", "B"], Ranks((None,), None, None)),
            (["A"], [], Ranks((None,), None, None)),
            (["A", "B"], ["B", "B", "noise", "A"], Ranks((4, 1), 1, 4)),
            (["A", "B"], ["B", "noise"], Ranks((None, 1), 1, None)),
            (["alder/note.txt"], ["birch/note.txt"], Ranks((None,), None, None)),
        ]:
            with self.subTest(evidence=evidence, returned=returned):
                self.assertEqual(rank_evidence(evidence, returned), expected)

    def test_bad_gold(self):
        for evidence in ([], ["A", "A"], [""]):
            with self.subTest(evidence=evidence), self.assertRaises(ValueError):
                rank_evidence(evidence, [])


class GeneratorTests(unittest.TestCase):
    def test_decode_rows(self):
        self.assertEqual(decode_rows('{"n":1}\n{"n":2}\n'), [{"n": 1}, {"n": 2}])
        with self.assertRaises(ValueError):
            decode_rows('{"n":1}\nnot json')

    def test_generated_files(self):
        a = {"id": "alder/note.txt", "data": "Café"}
        b = {"id": "cove/two.txt", "data": "next"}
        for rows in ([a, b], [b, a]):
            self.assertEqual(list(generated_files(rows).items()), [
                ("alder/note.txt", b"Caf\xc3\xa9\n"),
                ("cove/two.txt", b"next\n"),
            ])
        for rows in ([a, a], [{"id": "../note.txt", "data": "no"}],
                     [{"id": "alder/sub/../note.txt", "data": "no"}],
                     [{"id": "alder/note.png", "data": "no"}],
                     [{"id": "cove/note.txt", "data": ["1"]}]):
            with self.subTest(rows=rows), self.assertRaises(ValueError):
                generated_files(rows)

    def test_png_pixels(self):
        for pattern, first, second in [
            (["10", "01"], (0, 255), (255, 0)),
            (["01", "10"], (255, 0), (0, 255)),
        ]:
            with self.subTest(pattern=pattern):
                image = png(pattern)
                self.assertEqual(image[:8], b"\x89PNG\r\n\x1a\n")
                chunks = {}
                pos = 8
                while pos < len(image):
                    size, kind = struct.unpack_from(">I4s", image, pos)
                    end = pos + 8 + size
                    chunks[kind] = image[pos + 8:end]
                    self.assertEqual(struct.unpack_from(">I", image, end)[0],
                                     zlib.crc32(image[pos + 4:end]))
                    pos = end + 4
                self.assertEqual(set(chunks), {b"IHDR", b"IDAT", b"IEND"})
                self.assertEqual(struct.unpack(">IIBBBBB", chunks[b"IHDR"]),
                                 (64, 64, 8, 0, 0, 0, 0))
                raw = zlib.decompress(chunks[b"IDAT"])
                self.assertEqual(len(raw), 64 * 65)
                self.assertEqual(raw[:65], bytes([0] + [255] * 64))
                for line, colors in [(16, first), (32, second)]:
                    offset = line * 65
                    self.assertEqual(raw[offset:offset+65],
                                     bytes([0] + [255]*16 + [colors[0]]*16
                                           + [colors[1]]*16 + [255]*16))
        for pattern in ([], [""], ["10", "1"], ["x"], ["1" * 13], ["1"] * 13):
            with self.subTest(pattern=pattern), self.assertRaises(ValueError):
                png(pattern)

    def test_public_fixture_end_to_end(self):
        bench = Path(__file__).resolve().parent
        questions = [json.loads(line) for line in
                     (bench / "questions.jsonl").read_text(encoding="utf-8").splitlines()]
        with tempfile.TemporaryDirectory() as work:
            copies = []
            for name in ("first", "second"):
                dest = Path(work) / name
                subprocess.run([sys.executable, str(bench / "generate_corpus.py"), str(dest)],
                               check=True)
                copies.append({p.relative_to(dest).as_posix(): p.read_bytes()
                               for p in dest.rglob("*") if p.is_file()})
        corpus, copy = copies
        self.assertEqual(corpus, copy)
        self.assertEqual({name.split("/")[0] for name in corpus}, {"alder", "birch", "cove"})
        self.assertGreaterEqual(len(questions), 30)
        self.assertEqual(len({q["id"] for q in questions}), len(questions))
        self.assertEqual({q["kind"] for q in questions}, {"exact", "meaning", "media", "join"})
        self.assertGreaterEqual(sum(q["reach"] == {
            "files": "out_of_scope", "spacedrive": "full", "combined": "full",
        } for q in questions), 3)
        for q in questions:
            with self.subTest(id=q["id"]):
                self.assertTrue(q["query"] and q["question"] and q["answer"])
                self.assertTrue(q["evidence"])
                self.assertLessEqual(set(q["evidence"]), corpus.keys())
                hosts = {doc.split("/")[0] for doc in q["evidence"]}
                if q["kind"] == "join":
                    self.assertGreaterEqual(len(hosts), 2)
                if q["kind"] == "media":
                    self.assertTrue(all(corpus[doc].startswith(b"\x89PNG\r\n\x1a\n")
                                        for doc in q["evidence"]))
                for arm, scope in [("files", {"alder", "birch"}), ("spacedrive", {"cove"}),
                                   ("combined", {"alder", "birch", "cove"})]:
                    reach = q["reach"][arm]
                    if not hosts & scope:
                        self.assertEqual(reach, "out_of_scope")
                    elif q["kind"] in {"media", "meaning"}:
                        self.assertEqual(reach, "unsupported")
                    elif hosts <= scope:
                        self.assertEqual(reach, "full")
                    else:
                        self.assertEqual(reach, "partial")
