"""Deterministic sample for a cloud contents index: make_sample.py SEED OUT_DIR -> files + answers.json next to OUT_DIR."""
import io, json, os, random, sys, zipfile

EN = "table river window engine paper signal garden bridge silver method border candle packet orange valley market number shadow kernel letter".split()
RU = "дорога окно город письмо река мотор бумага сигнал мост метод граница пакет долина рынок число тень буква сад камень ветер".split()
NL = chr(10)


def docx(paragraphs):
    b = io.BytesIO(); z = zipfile.ZipFile(b, "w", zipfile.ZIP_DEFLATED)
    def add(n, s): z.writestr(zipfile.ZipInfo(n, (2026, 1, 1, 0, 0, 0)), s)
    add("[Content_Types].xml", '<?xml version="1.0"?><Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types"><Default Extension="rels" ContentType="application/vnd.openxmlformats-package.relationships+xml"/><Default Extension="xml" ContentType="application/xml"/><Override PartName="/word/document.xml" ContentType="application/vnd.openxmlformats-officedocument.wordprocessingml.document.main+xml"/></Types>')
    add("_rels/.rels", '<?xml version="1.0"?><Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships"><Relationship Id="r1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/officeDocument" Target="word/document.xml"/></Relationships>')
    add("word/document.xml", '<?xml version="1.0" encoding="UTF-8"?><w:document xmlns:w="http://schemas.openxmlformats.org/wordprocessingml/2006/main"><w:body>' + "".join("<w:p><w:r><w:t>%s</w:t></w:r></w:p>" % p for p in paragraphs) + "</w:body></w:document>")
    z.close(); return b.getvalue()


def pdf(lines):
    body = "BT /F1 11 Tf 50 780 Td 14 TL " + " ".join("(%s) Tj T*" % l for l in lines) + " ET"
    objs = ["<< /Type /Catalog /Pages 2 0 R >>", "<< /Type /Pages /Kids [3 0 R] /Count 1 >>", "<< /Type /Page /Parent 2 0 R /MediaBox [0 0 595 842] /Contents 4 0 R /Resources << /Font << /F1 5 0 R >> >> >>", "<< /Length %d >>%sstream%s%s%sendstream" % (len(body), NL, NL, body, NL), "<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>"]
    s = "%PDF-1.4" + NL; off = []
    for i, o in enumerate(objs, 1): off.append(len(s)); s += "%d 0 obj%s%s%sendobj%s" % (i, NL, o, NL, NL)
    x = len(s); s += "xref%s0 6%s0000000000 65535 f %s" % (NL, NL, NL) + "".join("%010d 00000 n %s" % (o, NL) for o in off)
    return (s + "trailer << /Size 6 /Root 1 0 R >>%sstartxref%s%d%s%%%%EOF%s" % (NL, NL, x, NL, NL)).encode("latin-1")


def build(seed):
    """The whole sample as data: {path: bytes} and the questions with their answers. Touches no disk."""
    R = random.Random(seed)
    files = {}
    def coin(alphabet, n): return "".join(R.choice(alphabet) for _ in range(n))
    def word_en(): return coin("bdfgklmnprstvz", 1) + coin("aeiou", 1) + coin("bdfgklmnprstvz", 1) + coin("aeiou", 1) + coin("bdfgklmnprstvz", 1) + coin("aeiou", 1) + coin("xqz", 1) + coin("0123456789", 3)
    def word_ru(): return coin("бвгдклмнпрст", 1) + coin("аеиоу", 1) + coin("бвгдклмнпрст", 1) + coin("аеиоу", 1) + coin("щэъ", 1) + coin("аеиоу", 1) + coin("бвгдклмнпрст", 2)
    def line(words): return " ".join(R.choice(words) for _ in range(9))
    def text(n, words): return [line(words) for _ in range(n)]
    def put(path, data): files[path] = data if isinstance(data, bytes) else data.encode("utf-8")
    dirs = ["code/api", "code/web/src", "notes", "заметки/2025 год", "заметки/разное", "logs", "deep/a/b/c/d/e"]
    ext = {"code/api": "py", "code/web/src": "ts", "notes": "md", "logs": "log"}
    small = []
    for i in range(240):
        d = dirs[i % len(dirs)]; ru = d.startswith("заметки")
        small.append(["%s/%s-%03d.%s" % (d, R.choice(RU if ru else EN), i, ext.get(d, "txt")), text(R.randint(5, 60), RU if ru else EN)])
    Q = []
    def q(id, query, paths, **kw): Q.append(dict(id=id, query=query, paths=sorted(paths), **kw))
    def plant(f, s): f[1][R.randrange(len(f[1]))] += " " + s
    pick = R.sample(range(240), 40); it = iter(pick)
    en = [small[i] for i in pick if not small[i][0].startswith("заметки")]; ru = [small[i] for i in pick if small[i][0].startswith("заметки")]
    w = word_en(); f = en.pop(); plant(f, w); q("word", w, [f[0]])
    w = word_en(); f = en.pop(); plant(f, "The %s Report Is Ready" % w); q("phrase-any-case", ("the %s report is ready" % w), [f[0]])
    w = word_ru(); f = ru.pop(); plant(f, "Договор %s подписан" % w.capitalize()); q("cyrillic-any-case", "договор %s подписан" % w, [f[0]])
    w = word_en(); fs = [en.pop() for _ in range(3)]
    for n, f in enumerate(fs): plant(f, "%s_%d=on" % (w, 100 + n))
    q("regex", w + "_10[02]=on", [fs[0][0], fs[2][0]], regex=True)
    w = word_en(); a, b = en.pop(), en.pop(); plant(a, w); plant(b, w); q("inside-one-folder", w, [a[0]], folder=os.path.dirname(a[0])) if os.path.dirname(a[0]) != os.path.dirname(b[0]) else q("inside-one-folder", w, [a[0], b[0]], folder=os.path.dirname(a[0]))
    w = word_en(); same = text(30, EN) + ["shared " + w]
    for p in ("code/api/copy-one.py", "notes/copy-two.md", "deep/a/b/copy three.txt"): put(p, NL.join(same) + NL)
    q("same-text-three-places", w, ["code/api/copy-one.py", "notes/copy-two.md", "deep/a/b/copy three.txt"])
    w = word_en(); big = text(90000, EN); big[-2] = "last lines " + w; put("logs/big.log", NL.join(big) + NL); q("end-of-a-5-MB-log", w, ["logs/big.log"])
    w = word_ru(); put("заметки/Договор аренды.docx", docx(text(12, RU) + ["Арендатор " + w] + text(4, RU))); q("docx", w, ["заметки/Договор аренды.docx"])
    w = word_en(); put("notes/invoice.pdf", pdf(text(12, EN) + ["Invoice " + w])); q("pdf", w, ["notes/invoice.pdf"])
    w = word_en(); put("deep/a/README", NL.join(text(9, EN) + ["see " + w]) + NL); q("no-extension", w, ["deep/a/README"])
    q("absent-word", word_en(), [])
    for p, l in small: put(p, NL.join(l) + NL)
    put("notes/broken.docx", b"PK" + bytes(R.randrange(256) for _ in range(4000)))
    put("code/blob.bin", bytes(R.randrange(256) for _ in range(300000)))
    z = io.BytesIO(); zz = zipfile.ZipFile(z, "w"); zz.writestr(zipfile.ZipInfo("inside.txt", (2026, 1, 1, 0, 0, 0)), "inside an archive"); zz.close(); put("notes/old.zip", z.getvalue())
    return files, Q


def save(files, questions, out):
    for path, data in files.items():
        full = os.path.join(out, path)
        os.makedirs(os.path.dirname(full), exist_ok=True)
        with open(full, "wb") as f:
            f.write(data)
    with open(out.rstrip("/") + "-answers.json", "w") as f:
        json.dump(questions, f, ensure_ascii=False, indent=1)


if __name__ == "__main__":
    save(*build(sys.argv[1]), sys.argv[2])
