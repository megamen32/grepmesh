# Hosted four-column machine benchmark

[GitHub Actions dispatch 53071833167](https://github.com/megamen32/grepmesh/actions/runs/53071833167)
measures harness commit `287c51e7d640c4d242200c0be249a4f3229e3157` on
GitHub-hosted Ubuntu 24.04. Each attempt uses the same 52-document corpus,
34 frozen questions, and three independent repeats. See the [methodology](../../README.md)
for cache conditions, scope differences, pinned versions, and metric definitions.

## Attempt 1

[Four-column table](attempt-1/table.md) · [Environment](attempt-1/runner.json) ·
[Versions](attempt-1/versions.txt)

| Median across queries and repeats | ripgrep | GrepMesh | Spacedrive | GrepMesh + Spacedrive |
| --- | ---: | ---: | ---: | ---: |
| Cold (ms) | 42.4 | 109.2 | 32.2 | 143.9 |
| Warm (ms) | 9.0 | 101.0 | 6.3 | 107.3 |

These are overall latency medians, not relevance scores. The four-column table
keeps all ranks and incomplete evidence visible. `mixed-01` and `mixed-02`
move from rank 1 in standalone Spacedrive to rank 2 in combined results; the
cross-source joins `join-03` and `join-04` recover both legs in combined results,
where each standalone service returns only one.

Combined preserved compatible Spacedrive hit order and the GrepMesh files
hit sequence in 102/102 paired checks per cache regime; the newer standalone
Spacedrive returned no extra locators in those checks. Birch's peer request was
slower during combined search: 1.59× cold and 1.37× warm, above the 1.25×
threshold. The files-only requests on the adapter-enabled instance stayed
below the threshold at 1.08× cold and 1.02× warm. This is not a pass on the
other-source slowdown check during combined search.
