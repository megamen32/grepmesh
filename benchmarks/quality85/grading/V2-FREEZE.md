# Citation evaluation v2 — frozen before new v2 trial outputs

The first final-v1 96 trials and their strict v1 grades remain unchanged:
GrepMesh 11/40 positive answers; XERJ 18/40. XERJ negative acceptance is 3/4
in both passes (including the second-pass citation failure). These are not
regraded or included in v2. The independent grader challenge documents why
the first trial's e02 section heading and f02 table heading were treated
inconsistently. The correction is versioned, not a retroactive percentage.

Uniform v2 rule: an exact physical path/range containing the claimed evidence
is valid. A citation to the actual heading of the same Markdown section or
the header of the same table is also valid only when the answer actually
received physical evidence supporting the claim within that section/table.
A section ends at the next equal/higher-level heading and may contain nested
subsections; a table ends at its first non-table line. Heading-like lines inside
fenced code are not anchors. An arbitrary nearby line, a different section,
a merely related file or a rubric-only passage cannot supply missing support.
Only actually received headings/table headers are offered as anchor candidates.
The judge receives their boundaries, never additional unseen source text.

All questions, frozen mandatory fact groups, evidence hashes and denominators
remain unchanged. In particular, e03's additional router-role requirement is
still mandatory despite its documented scope concern. Every material claim
must be correct and supported; missing required facts still fail. Operational
failures and protocol/source-integrity violations still force FAIL. Positives
require at least 34/40, natural-language at least 6/7 per pass and all four
negative tasks per pass. Smoke is separate and cannot satisfy these gates.

New trials use the compact-v2 tag, fixed contract and identical tool budgets
for both anonymous engines. `grade_v2.py` reuses unchanged v1 integrity/gate
code and adds only this rule and explicit eligible anchor boundaries.
`watch_v2.py` consumes each completed trial once. Private mapping, packets,
judge outputs and usage remain ignored; public results contain generic reasons.
Existing artifacts halt replay rather than being silently overwritten.
