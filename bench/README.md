# Public federation benchmark data (v1)

From the repository root, with Python 3.10+ and a destination that does not
exist:

```sh
python3 bench/generate_corpus.py /tmp/grepmesh-bench-v1
```

This builds the same relative paths and file bytes from `corpus.jsonl` on
every run. It needs no downloads, packages, machine data, or GrepMesh
process. File timestamps are not part of the fixture. The generator does not
replace an existing directory. The text, pixel art and questions were written
for this fixture and are covered by the repository's [MIT license](../LICENSE),
including the generated files. No third-party or private corpus is used.

## Three logical machines, two sources, three arms

| Machine | Index only in | Content |
| --- | --- | --- |
| `alder` | GrepMesh `files` (peer 1) | Text notes, reports, image cards and join records |
| `birch` | GrepMesh `files` (peer 2) | Text notes, reports, image cards and join records |
| `cove` | Spacedrive library | Library-only names, competing records and join legs |

Use isolated test instances and a dedicated Spacedrive library. Register
only `alder` and `birch` as GrepMesh file roots; **never** give `files` a
parent root that also contains `cove`. Conversely, track only `cove` in
Spacedrive. The machines are synthetic roles; test instances can share a host
if their roots and library scopes remain separate. Use the same caller and
limit for each arm of GrepMesh `federated_search` (`sources` below); send
`query` verbatim. See [Spacedrive setup](../docs/search-sources.md#spacedrive)
for the owner access required by the adapter. Spacedrive is a **source** of
GrepMesh, not a competing product.

| Arm | `sources` |
| --- | --- |
| `files` | `["files"]` |
| `spacedrive` | `["spacedrive"]` |
| `combined` | `["files", "spacedrive"]` |

`questions.jsonl` is the frozen answer key, with 34 questions in increasing
difficulty: exact terms (including source-only and mixed-source ranking
probes), descriptions by meaning, images with no searchable text, and joins.
`question` is the human task, `query` is the fixed retrieval input, `answer`
is the known answer for review, and `evidence` lists every document needed.
For mixed-source ranking probes the other source has a matching decoy: the
relevant file's position in the **combined** response matters, not just
whether the source was called. Join queries use a shared key, but answering
requires connecting the facts across two machines; no single document is
sufficient.

Each question labels each arm's **expected evidence reach**, not observed
performance:

- `full`: all evidence is in scope and the arm has the required lookup mode.
- `partial`: the arm can reach only some required documents, e.g. one join leg.
- `out_of_scope`: none of the required documents are in the arm's index.
- `unsupported`: the documents are in scope but the current search arm lacks
  meaning or visual lookup for the question. Incidental lexical matches do
  not establish that capability.

`full` on a join means retrieval of both documents, not automatic synthesis
of the answer; none of these retrieval arms is expected to synthesize it.
Keep non-`full` rows visible but label or report them separately rather than
treating them as ordinary misses in supported-only summaries. Treat source
errors, timeouts and unavailability as such, not as scope exclusions.

## Scoring contract

A runner maps each returned hit to its fixture ID (`machine/relative/path`)
using the source and its registered root or library mapping. For files, use
the original host and path; for Spacedrive, map the locator to the registered
library root. Do not match on basename or opaque hit ID. If a hit is not a
fixture document, use a non-gold ID and keep its slot. Preserve the original
ordering and duplicates. Pass the ordered IDs and the question's evidence to
`scoring.rank_evidence`: it returns one-based positions per required document,
the first relevant position, and the position by which all evidence appeared.
Missing positions are `None`. Use the same result depth for all three arms.

Pin the answer-key commit and tool versions in any future measurement. Do not
change v1 answers to fit measured results. This change contains no harness
runs or measurements. Existing benchmarks elsewhere in the repository are
not measurements of this fixture.

The hosted PR unit job runs the benchmark's unit and fixture smoke tests with
`python3 -m unittest discover -s bench -p test_bench_data.py`. They do not start
GrepMesh or Spacedrive.
