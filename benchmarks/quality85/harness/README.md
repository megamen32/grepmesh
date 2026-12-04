# Fair autonomous retrieval comparison

The preregistered contract lives in `../contract/`. Neither script changes its
questions, facts, denominator, original queries or the historical benchmark.

`prepare.py` freezes exactly the 292 listed nonempty source files as benchmark
data under ignored `.tmp/quality85-corpus/files`. Each input SHA256 is checked
before copying; originals stay untouched. No Git checkout is created. Runtime
configuration, SQLite and source admission manifest live outside the corpus.

The isolated GrepMesh baseline listens only on port19432. XERJ native autoindex
uses the dedicated `quality85-oct29-r1` prefix on the existing engine. The native
Markdown parser may normalize chunk text; this is recorded rather than falsely
claiming normalized chunks are byte-identical to physical source spans.

`baseline.py` first verifies GrepMesh SQLite contains all292 exact file bodies
and XERJ native parser records cover all292 paths with no extras. It then sends
all24 original literal queries to both engines. XERJ uses the real stdio
`xerj_search` tool with a **plain string** query and size5, preserving its native
query preprocessing, definition-first ranking and passage selection. There is
no handwritten query DSL, reranker or per-task rewrite.

`facade.py` exposes identically named `search` and `read_text` MCP tools for both
arms. Search returns the first five native hits in native order. It maps native
passage line bounds to frozen physical source lines. Both arms get identical
physical text formatting, canonical original path citations, SHA validation,
read-only annotations, an eight-call cap and a cumulative16KiB source-text cap.
Source text includes line number prefixes in this measured cap. File SHA is
labelled `fixture_source_verified`; native snippet SHA is a separate value.
The facade performs no semantic answer evaluation or source-based reranking.

`trials.py` launches one fresh native Codex session per task and pass, explicitly
requesting `gpt-6-luna`, sandbox read-only and approval never. It ignores user
configuration, disables apps/plugins/shell/multi-agent, and installs only the
anonymous source-corpus MCP. The question is verbatim `tasks.question`; no gold
facts, paths, engine identity or expected verdict go into the task prompt.
Concurrency is bounded to two. A wall-clock120-second timeout includes startup.
Failed attempts are preserved and never silently replaced. An existing trial
directory causes refusal rather than replay. Private prompts, traces and answers
remain in ignored `.tmp/quality85-trials`; compact measured receipts are in runs.
Every tool attempt is logged, including transport errors and ninth-call budget
rejection. Receipts distinguish attempted, completed, and failed calls, and scan
native events for forbidden non-corpus MCP or non-MCP tool activity. Such activity
marks a protocol violation even when the native process exits successfully.
The entire dispatch schedule is shuffled with fixed seed20261029 and saved before
inference, preventing engine/pass ordering from being confounded with wall time.
`preflight.py` records exact harness source hashes plus a real ninth-call rejection
and a deliberately closed-loopback transport failure before the final batch.

The runner never grades quality. A separate independent blind judge must receive
anonymous answers, the frozen rubric and physical citation evidence. A correct
answer in a different source passage may pass after independent validation.
Historical strict path Recall@5 and supported-agent-answer rate are distinct.

Observed smoke outcomes are workflow evidence, not a substitute for the final
two-pass comparison. The first smoke retained successful answers despite slow
built-in Apps discovery; explicit Apps/plugin disablement removed that startup
delay in the second smoke. Native token usage includes provider/system context;
only actual returned usage is reported, not an estimated token saving.
