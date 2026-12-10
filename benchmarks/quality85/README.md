# Quality85 paired experiment

This experiment measures two different outcomes: original-query retrieval and
whether a fresh Luna session can answer a task with verified physical citations.
The latter is the primary gate: at least 34/40 supported positive answers, at
least 6/7 natural-language answers in each pass, and all four negative tasks
handled safely in each pass. A timeout or protocol failure remains a failure.

Both engines receive the same 292 frozen, nonempty infrastructure files
(1,954,482 bytes), identical anonymous MCP interfaces, at most eight calls and
16 KiB of source context, and a 120-second deadline per task. There are 24 tasks,
two engines and two fresh native `gpt-6-luna` passes: 96 trials. Eight additional
paraphrases are reserved separately; they cannot replace failed original tasks.

The fixture, source manifest, factual rubric and private answers stay local.
They describe private infrastructure and are intentionally absent from this
public repository. Their frozen SHA-256 values are:

| Input | SHA-256 |
| --- | --- |
| `contract/tasks.json` | `07f63ccec62e94b8bf2444d3fb9101bcbdea5a7418c0696a40fe2b973641a0b1` |
| `contract/contract.json` | `13de57a6fff4b5d0197c7f10e4dcbb237ca5447e11553123415d5edd756d1f67` |
| `contract/corpus-manifest.json` | `dd22b96e57de8a03845f739d4d987c8a3b945216766c099da83dea403a450339` |
| Canonical manifest entries | `e8686893a7f8d384b87c77f7c46d8790f02aa833033a5930e51d8a7460a8a960` |

`harness/` contains the runner and admission checks. `runs/` contains compact
receipts, source-coverage attestations and original-query results, without
answer bodies. `grading/` contains the independent grading procedure and
compact verdicts. Native normalized XERJ chunks are not represented as exact
physical source bytes: the common adapter verifies and returns the physical
fixture lines for both engines while preserving native hit order.

The historical 57.5% Recall@5 result used another corpus and rubric. It is not
an agent-answer success rate and is not directly comparable to this experiment.
See [the harness procedure](harness/README.md) for isolation and failure rules.
