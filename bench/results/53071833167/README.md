# Hosted four-column machine benchmark

[GitHub Actions dispatch 53071833167](https://github.com/megamen32/grepmesh/actions/runs/53071833167)
and its rerun both completed at harness commit `287c51e7d640c4d242200c0be249a4f3229e3157`.
Both used the GitHub-hosted `ubuntu-24.04` x64 runner type (image
`20261129.29.1`, 4 vCPUs), but GitHub assigned different CPUs: AMD EPYC
7763 for attempt 1 and Intel Xeon 6973P-C for attempt 2. Each used the
same 52-document corpus, 34 frozen questions, three fresh-index repeats,
and a depth of 100. Fixture and binary digests match between attempts.

| Attempt | Hosted run | Full results | Environment and binaries | Example Spacedrive settings |
| --- | --- | --- | --- | --- |
| 1 | [Dispatch](https://github.com/megamen32/grepmesh/actions/runs/53071833167/attempts/1) | [Cold, warm, and resources](attempt-1/table.md) | [Runner](attempt-1/runner.json) · [Versions](attempt-1/versions.txt) | [Standalone](attempt-1/1-spacedrive/spacedrive-setup.json) · [Adapter](attempt-1/1-combined/spacedrive-setup.json) |
| 2 | [Same-commit rerun](https://github.com/megamen32/grepmesh/actions/runs/53071833167/attempts/2) | [Cold, warm, and resources](attempt-2/table.md) | [Runner](attempt-2/runner.json) · [Versions](attempt-2/versions.txt) | [Standalone](attempt-2/1-spacedrive/spacedrive-setup.json) · [Adapter](attempt-2/1-combined/spacedrive-setup.json) |

The two attempt directories retain the raw query, resource, and federation
observations, plus setup and readiness records for every repeat. Spacedrive
standalone uses the latest Linux nightly at the 2027-01-01 UTC setup freeze
(`c73c4d4f4308`); the combined arm uses the adapter-compatible Spacedrive
build `628114d17c17`. Both use native CLI setup with fresh private storage
and track only `cove`.
See the [methodology](../../README.md#public-four-column-machine-benchmark)
for the source scopes, cache definitions, and pinned setup. No benchmark
workloads ran on fleet hosts.

## Four-column summary

Cells are **attempt 1 → attempt 2**. Latency is the median across all
questions and repeats in each cache regime, not a relevance score. Resource
values are medians across the three repeats; idle CPU is measured over a
10-second query-free window. Ripgrep does not keep an index or daemon.

| Metric | ripgrep | GrepMesh | Spacedrive | GrepMesh + Spacedrive |
| --- | ---: | ---: | ---: | ---: |
| Cold query (ms) | 42.43 → 41.64 | 109.19 → 102.05 | 32.18 → 30.81 | 143.94 → 127.24 |
| Warm query (ms) | 9.03 → 6.53 | 101.05 → 92.17 | 6.34 → 5.77 | 107.34 → 96.00 |
| Indexing time (s) | 0 → 0 | 2.653 → 2.676 | 2.934 → 2.971 | 5.583 → 5.596 |
| Indexing CPU (s) | 0 → 0 | 0.11 → 0.09 | 0.54 → 0.44 | 0.63 → 0.52 |
| Indexing peak RAM (MiB RSS) | 0 → 0 | 79.8 → 80.1 | 87.2 → 88.8 | 168.5 → 168.7 |
| Idle CPU (s) | 0 → 0 | 0.02 → 0.01 | 0.04 → 0.03 | 0.07 → 0.04 |
| Idle peak RAM (MiB RSS) | 0 → 0 | 80.2 → 80.6 | 87.6 → 89.1 | 169.3 → 169.5 |
| Index size (MiB, logical) | 0 → 0 | 3.10 → 3.10 | 4.53 → 4.53 | 7.62 → 7.62 |

Combined had the highest end-to-end median latency, indexing cost, and
idle RAM in both attempts. The full tables retain every evidence rank and
scope limitation, including unsupported meaning and media searches.
`mixed-01` and `mixed-02` move from rank 1 in standalone Spacedrive to rank
2 when other sources' hits are interleaved. Combined recovers both
legs of `join-03` and `join-04`, where each standalone service returns only
one; ripgrep, which sees all three roots, also retrieves both.

## Federation: hit parity passed; the slowdown check did not

In **each** attempt and cache regime, combined preserved the compatible
Spacedrive hit sequence and the GrepMesh files hit sequence in 102/102
paired checks. Of those, 42 checks per regime had nonempty compatible
Spacedrive results. The newer standalone Spacedrive found no additional
locators in this fixture. This checks order within each source, not
unchanged absolute ranks after merging.

| Median paired latency ratio | Attempt 1 cold | Attempt 2 cold | Attempt 1 warm | Attempt 2 warm |
| --- | ---: | ---: | ---: | ---: |
| Birch peer wire, combined / GrepMesh alone | **1.59×** | **1.53×** | **1.37×** | 1.23× |
| Files-only control, adapter enabled / GrepMesh alone | 1.08× | 1.09× | 1.02× | 1.02× |

Bold values exceed the 1.25× slowdown threshold. Cold peer slowdown
reproduced; warm exceeded the threshold in attempt 1 but not attempt 2.
The files-only control did not exceed the threshold in either run.
This does not establish that combined search leaves other sources
unaffected. The peer probe measures Birch on loopback, not the local
files leg during a combined call.

## Rerun comparison

All 436 median pairs in [comparison.json](comparison.json) were of the
same order (the predeclared cutoff is a 10× change). Including the
controls, the largest factors between nonzero latency medians were 1.29×
cold and 1.44× warm. The largest resource factor was 2.00× (GrepMesh idle
CPU, 0.02 s vs. 0.01 s). All 1,224 per-repeat evidence-rank vectors,
including controls, were identical. Both measurement matrices were
complete, with no flagged query replies or setup errors.

Regenerate the comparison from repository root without running any search
tools:

```sh
python3 bench/render_machine.py bench/results/53071833167/attempt-1 \
  --compare bench/results/53071833167/attempt-2
```
