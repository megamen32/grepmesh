# Does a search find what is inside files on a cloud disk?

`make_sample.py SEED OUT_DIR` writes about 250 files (7 MB) and `OUT_DIR-answers.json` with 11 questions: words, a phrase in any case, Cyrillic, a regex, one folder only, the same text in three places, the end of a 5 MB log, DOCX, PDF, a file without an extension and a word that is nowhere. A broken DOCX, a ZIP and random bytes are there to be survived. The same seed gives the same files.

`check.py ANSWERS.json ROOT COMMAND…` asks every question through `COMMAND` and compares the paths. The top of the file describes the command. An answer over 60 seconds or one that does not call itself complete counts as wrong.
