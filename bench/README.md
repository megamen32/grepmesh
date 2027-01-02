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

## Public four-column Luna benchmark

[Public Luna benchmark](../.github/workflows/bench-luna.yml) runs
`gpt-6-luna` on the **18 hard questions** from the frozen key: all mixed-source
decoy, meaning, media and join cases. There are three fresh model conversations
per question per column (216 trials). Prompts use `question` verbatim, not the
machine benchmark's suggested `query`, gold answers, evidence or reach labels.
Each trial has the same instructions, 75-second wall deadline, eight tool
calls, nine model turns, 2,048 output tokens per turn and 20 search hits per
call. The schedule shuffles questions consistently across columns and rotates
column blocks between repeats. Index setup is outside the trial timer; the
timed interval includes model requests and tool work.

| ripgrep | GrepMesh | Spacedrive | GrepMesh + Spacedrive |
| --- | --- | --- | --- |
| Packaged `rg`: [recursive regex search and `--files` with glob](https://github.com/BurntSushi/ripgrep/blob/master/GUIDE.md). Scans all three roots. | [GrepMesh `federated_search`](../docs/search-sources.md) with only `files`; two loopback instances index only Alder and Birch. | [Spacedrive `sd search files`](https://github.com/spacedriveapp/spacedrive/blob/c73c4d4f43082f60abc30dd35fa23521d6fe9a1a/apps/cli/src/domains/search/args.rs) on the latest pinned standalone nightly, with only Cove tracked. | Same GrepMesh and roots, with the compatible pinned Spacedrive nightly connected via `search.files` for Cove. The agent may select either or both sources. |

These are the machine benchmark's search entry points and version pins, not
every command in each product. The adapter differences and source scopes are
intentional; this is a comparison of the four published setups, not a
same-version or same-index ablation. Search replies preserve native ordering
and map locators to public fixture IDs. A common read-only `read_fixture` tool
returns text or a PNG from the current setup's roots; no shell, arbitrary
file reads, external search or additional product is exposed. OCR is off:
the model may inspect a PNG itself. The machine benchmark's reach labels are
not exclusions from agent scoring.

### Run and repeat

Use the GitHub-hosted workflow on a trusted ref; never run it on a fleet
machine. The repository needs Actions secrets `LUNA_RESPONSES_URL` (the
usual model proxy's full HTTPS Responses API URL ending in `/responses`) and
`LUNA_API_KEY` (its bearer credential). The proxy must accept stateless
Responses function calling, including image function outputs, and report
Luna usage and model identity. A fixture-free preflight verifies the model
and usage before fetching any tools. The native processes run in a
loopback-only transient systemd unit; only the separate model relay has the
proxy credential and external model access. The workflow reuses the
checksummed native binaries from the machine benchmark, not a build. Repeat
runs require those pinned upstream archives to remain available; the fetch
step fails rather than substituting a newer Spacedrive binary.

After the workflow is on the default branch:

```sh
gh workflow run bench-luna.yml
gh run list --workflow bench-luna.yml
gh run download RUN_ID -n luna-benchmark-RUN_ID-1 -D /tmp/luna-run-1
# Same workflow commit, new model conversations; save attempt 1 first:
gh run rerun RUN_ID
gh run download RUN_ID -n luna-benchmark-RUN_ID-2 -D /tmp/luna-run-2
# Offline re-render (artifact directory containing plan.json):
python3 -B bench/run_luna.py /tmp/luna-run-1
```

### Local Linux with an existing proxy

The hosted workflow remains the default. Use this alternative only on a
runner approved for benchmark execution; it does not authorize fleet use.
Server-88 and server-44 are excluded. The one-off server-100 exception
requires low disk pressure, small generated data, and no builds or default
service/index. No GitHub secrets, GitHub runner variables or new proxy
credentials are necessary for the local path.

Check `cat /proc/pressure/io` first: `full avg10` must be below 1% before
preparing tools. Set `RESPONSES_URL` to an existing authorized proxy's
`/responses` endpoint (numeric loopback HTTP or HTTPS). If the proxy needs a
bearer credential, add `--key-file /path/to/existing-credential` to the launch
command; don't put a credential in the URL or in the report. The launcher
accepts an already-budgeted systemd unit; it does not invoke sudo. The
example uses the system manager from a shell authorized to create that unit.
A delegated user manager works only if all listed controllers are effective,
including I/O weight; use `systemd-run --user` and omit `--uid` in that case.

```sh
session=$(mktemp -d)
bash bench/fetch_machine.sh "$session/bins" "$session/pins"
git rev-parse HEAD > "$session/pins/harness-commit.txt"
systemd-run --wait --collect --pipe --uid="$(id -u)" \
  --unit=grepmesh-bench-luna-local-run --working-directory="$PWD" \
  -p CPUQuota=200% -p MemoryHigh=4G -p MemoryMax=6G -p MemorySwapMax=1G \
  -p TasksMax=384 -p IOWeight=20 -p RuntimeMaxSec=310min \
  /usr/bin/python3 -B bench/luna_local.py "$session/report" \
    --bins "$session/bins" --responses-url "$RESPONSES_URL"
# Re-render existing complete receipts even if the run stopped early:
python3 -B bench/run_luna.py "$session/report"
```

The sandbox checks that it cannot see host home, host configuration, or the
production index before probing the proxy. Its own loopback network cannot
contact host services. The serial relay uses a private Unix socket;
credentials and host filesystem access stay outside the measurement worker.
Only pinned tools, generated fixtures, and benchmark code/data are available
to the constrained tool adapters. Indexes and raw service logs are temporary
and are not part of the report. The launcher waits up to 60 seconds for disk
pressure to subside before starting new work; sustained pressure aborts or
leaves partial receipts. Trial limits are unchanged, so waiting during a
model turn counts against its wall limit.

Publish only the four files in `report` (`plan.json`, `settings.json`,
`trials.jsonl`, and `table.md`) together with the commit, version and checksum files
in `pins`. Do not publish the session directory or its binaries.

Open the artifact's `table.md` for four-column solved shares, coverage, median
input/output tokens, tool calls and elapsed time, and per-question counts.
`trials.jsonl` is the raw **structured** log: trial status, returned per-turn
token usage, tool attempts, result IDs in native order, source states, timing
and scoring decisions. `plan.json`, `settings.json`, version pins and hashes
record what was run. Free-form model text, query strings, native paths, raw
service logs and HTTP bodies/headers are not uploaded. Queries and final
answers are represented by SHA-256, and evidence IDs are checked against the
public fixture before logging. This log can regenerate the table, but cannot
reconstruct model transcripts.

A solve requires a matching path or accepted factual phrase plus all required
evidence cited and observed. For these hard cases the agent must read the
cited evidence, including both join legs and the relevant PNG. The factual
matcher in `luna_protocol.py` is deliberately conservative, not a semantic
judge. An incorrect answer, abstention, malformed final answer, or exhausted
agent limit is not solved. Setup/provider errors and unsolved attempts with
native source failures are shown as unscored; use coverage to distinguish
partial runs from a complete comparison. Time and call medians use scored
trials. Call counts include rejected attempts (a ninth attempt is recorded but
not executed). Token medians also require complete provider usage for the entire
trial: sums of reported input/output counts across turns, including
replayed context, not tokenizer estimates. Publish the table and structured
artifact together only after reviewing coverage; never substitute a fixture
or mock transcript for a Luna measurement.

## Public four-column machine benchmark

See the [published reference run and its same-commit rerun](results/53071833167/README.md)
for complete tables, raw observations, and the comparison.

Run [Public machine benchmark](../.github/workflows/bench-machine.yml) via
`workflow_dispatch` **after the workflow is on the default branch**:

```sh
gh workflow run bench-machine.yml
# Save attempt 1's artifact when it completes, before requesting a rerun:
gh run download RUN_ID -n machine-benchmark-RUN_ID-1 -D /tmp/bench-run-1
gh run rerun RUN_ID
# Download attempt 2's artifact when it completes:
gh run download RUN_ID -n machine-benchmark-RUN_ID-2 -D /tmp/bench-run-2
```

Open `table.md` in the artifact. Use the artifact directory containing that
file for comparison (when `gh run download` creates a subdirectory, use the
subdirectory):

```sh
python3 bench/render_machine.py FIRST_ARTIFACT --compare SECOND_ARTIFACT > comparison.json
```

Compare per-question latency medians from successful, complete replies (cold
and warm separately) and resource medians. Failed or incomplete replies are
counted separately. A ratio of 10× or more is a different order; zero baselines
and unavailable measurements are explicit. Also inspect the raw ranks and
diagnostics: timings alone are not evidence of equivalent retrieval. Commit
the two runs' `runner.json`, `versions.txt`, digest lists, `queries.jsonl`,
`resources.jsonl`, `federation.jsonl`, `errors.jsonl`, and `table.md`, plus
the comparison, under `bench/results/`. Do not commit logs or binary
archives. Do not copy the files from failed runs as if they were successful.

### Setup and comparability

- One GitHub-hosted Ubuntu 24.04 x86-64 VM, one job, no builds, no fleet
  execution. All measured programs run in one budgeted transient unit with
  loopback-only network access. The workflow reuses the checksummed v0.2.38
  GrepMesh release (including its packaged ripgrep). One GrepMesh indexer
  finishes initial indexing before the next starts. All state is fresh and
  private to the run; no Spacedrive project writes.
- All arms use the unchanged data and questions from answer-key commit
  `f796b6c`, pass the same literal query and return at most 100 results.
  The corpus is identical; source access intentionally differs as specified
  above. Ripgrep scans all three roots. GrepMesh's files source sees **only**
  `alder` and `birch` via two loopback instances with separate indexes.
  Spacedrive sees **only** `cove`. Neither single-source arm gets the other
  arm's root as a fallback.
- Ripgrep uses fixed-string, case-insensitive path and content matching.
  It uses `rg --files` and `rg --null-data` for relative path matches, then
  `rg --files-with-matches` for content. Both lists are path-sorted, with
  unique name matches before unique content-only matches, not a relevance
  model. It has no persistent index or idle process.
- Spacedrive alone uses the newest Linux nightly identified by the upstream
  [nightly release](https://github.com/spacedriveapp/spacedrive/releases/tag/nightly)
  when this setup was frozen (2027-01-01 UTC, commit `c73c4d4f4308`). The
  runner uses the checksummed Linux CI archive from that same successful
  nightly run, not the stable 0.4.3 desktop release or a moving tag.
  The combined arm uses the earlier Linux beta verified against the adapter
  in [#216](https://github.com/megamen32/grepmesh/pull/216). Both use the
  [upstream native CLI instructions](https://github.com/spacedriveapp/spacedrive/blob/628114d17c1789bdcccabf1991c5f14793d921a4/docs/cli/linux-deployment.mdx#native-binary-deployment):
  install as adjacent `sd-cli` and `sd-daemon`, private `--data-dir`, `start --foreground
  --no-default-sources`, a selected library named `Benchmark`, and
  `sources track --in-library` for just `cove`. The artifact records saved
  source settings and the index job result. Standalone uses `sd search
  files --mode normal` with relevance descending; combined uses the
  unchanged GrepMesh STDIO `search.files` adapter. This is a fixed file
  retrieval comparison, not a sweep of each product's optional content,
  OCR, semantic, visual, or query-rewriting features. OCR and STT are
  disabled in GrepMesh, and no models are downloaded.
- Versions and SHA-256 digests are recorded in `bench/fetch_machine.sh`.
  The upstream Actions archives are public but download may require a token
  with Actions read access to that repository. The workflow tries its
  GitHub token (or an optional `SPACEDRIVE_ARTIFACT_READ_TOKEN`) first, then
  uses the public nightly.link redirect to the same pinned run archive. Both
  paths require the GitHub-published ZIP digest before extraction. These
  archives expire upstream in March 2027; preserve the verified archives before expiration to replay
  the exact binaries, or repin the setup and report a **new series**. An
  expired archive is not silently replaced by a different version.

### Measurements and checks

- Three independent repeats with fresh indexes. Arm order rotates and query
  order is deterministically shuffled by repeat. **Cold** means the Linux
  filesystem page/dentry/inode caches were evicted on the disposable VM before
  each query; the services and their in-process caches stay resident. **Warm**
  is the immediate repeat through the same endpoint. These are not
  cold-daemon-start query timings. Latency includes the caller's CLI startup
  or loopback HTTP round trip and reply decoding, but not cache eviction or
  rank scoring. A timeout is a flagged measurement, not a zero or an omission.
- Index elapsed time is startup through observed search readiness on both
  GrepMesh nodes, or Spacedrive's foreground startup through completion of the
  tracked source's indexing job. The combined column includes all three
  services in serial startup order. Polling adds up to roughly one poll
  interval plus probe cost per service; this matters on the tiny v1 corpus.
  Index size is logical bytes of GrepMesh's DB directory (including SQLite
  sidecars) or Spacedrive's private catalog/state tree (excluding log
  directories); combined sums both. This is not filesystem block usage.
- CPU is process-group user+system seconds (including reaped child CPU);
  peak RAM is maximum sampled summed RSS at a nominal 20 ms cadence (shared
  pages may count more than once, and shorter transients can be missed).
  Filesystem cache is not RSS. Resource scopes are the long-running service
  groups, not the Python harness, short setup/status clients or the proxy.
  Idle is a 10-second query-free window after index readiness. Ripgrep has
  zero index and idle CPU/RAM by design; its query time includes process
  creation. The artifact includes observed index readiness and separate
  raw resource observations for every repeat.
- Combined results are filtered to Spacedrive locators and compared with a
  direct MCP call to the **same compatible** Spacedrive library at the same
  depth. The comparison requires every unique locator, in source order,
  with no extras (the merger can interleave sources and deduplicates IDs).
  Unknown paths, truncation and partial responses cannot pass. The raw
  check also lists hits unique to the newer standalone build, so version
  differences are not reported as adapter losses. The four-column table
  still exposes relevant rank changes caused by interleaving via the
  untouched v1 gold key, including mixed decoys and all join legs.
- To check other-source slowdown, compare files hit sequences against
  GrepMesh alone, time Birch's peer request on the same loopback proxy
  during both arms, and time a files-only request on the adapter-enabled
  instance. Report the paired ratios by cache regime; a median >1.25× is
  flagged as slower. Control order alternates relative to combined queries.
  The proxy isolates the measured remote file leg from the time spent
  **waiting** for Spacedrive; it does not instrument the local file leg
  during a combined call. Check the combined end-to-end tables for the
  caller-visible wait. Tiny-corpus ratios are descriptive, not a guarantee
  about performance on other hardware or data.
