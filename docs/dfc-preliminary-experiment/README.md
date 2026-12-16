# DFC research | Preliminary experiment

Status: 9 December 2026.

## Research question

Can language models translate statutory requirements into structured DFC policy candidates, and can their semantic completeness and policy behavior be assessed systematically?

## Automated assessment

![Assessment workflow](figures/experiment-workflow.svg)

The experiment compares models G and Q across three fixed input conditions: Section 195 and conditions A and B for Section 274. Each model and condition combination has three planned requests.

Candidate and assessment temperatures are 0. Their output limits are 5,500 and 8,192 tokens, respectively.

### Assessment instruction

The assessment instruction consists of a fixed V3 prompt and a structured payload containing statutory material, semantic elements, rule labels and candidate fields. The payload also retains response status and schema information.

The assessment instruction asks the model to examine each semantic element against substantive candidate fields and fixed statutory material.

The summary below describes the instruction rather than reproducing its exact wording.

| State | Meaning |
|---|---|
| M | Every required component is satisfied |
| P | Substantive but incomplete expression |
| N | No substantive support |
| X | Explicit material contradiction |

The model returns structured ratings with field identifiers and short reasons. The program checks the response format, element identifiers and evidence references before calculating criterion scores.

A criterion receives 2 points when every element is M, 0 when any element is X or every element is N, and 1 otherwise.

The normalized score is the point sum divided by the maximum possible points.

| Rubric | Criteria | Semantic elements |
|---|---:|---:|
| Section 195 | 10 | 39 |
| Section 274 | 17 | 34 |

The exact historical instructions and method files are retained separately for review.

### Replication status

Offline verification reproduces all 23 validated assessment records from their recorded model responses. This confirms deterministic validation and scoring, not identical results from fresh model requests.

| Stage | Result |
|---|---:|
| Candidate responses | 17/18 |
| Assessment responses | 29/30 |
| Valid assessment responses | 23/29 |
| Valid primary assessments | 14/18 |
| Primary criterion ratings | 196 |

## Preliminary results

![Primary score ranges](figures/score-ranges.svg)

Section 195 has complete primary assessment data, with mean scores of 93.33% for G and 73.33% for Q. Section 274 comparisons remain indeterminate across the permitted missing-score ranges.

All 29 assessment responses come from model G, which is also a candidate model. Independent assessment remains necessary before interpreting score differences as differences in model capability.

## Assessment consistency

![Repeated assessment agreement](figures/assessment-agreement.svg)

Eleven of 18 planned assessment pairs permit strict comparison. These pairs contain 145 criterion comparisons and 404 of 642 planned element comparisons.

Repeated assessment agreement does not establish agreement with an independent assessor.

## Policy behavior

![Annual aggregation example](figures/annual-aggregation.svg)

One gift rule receives M for the annual-limit element, yet its row constraint admits two expenses of $12.50 and $12.51 individually. Their annual sum is $25.01, above the provisional $25.00 limit.

The example demonstrates why semantic assessment and deterministic policy checks remain distinct.

| Direct comparison result | Count |
|---|---:|
| Match across references | 111 |
| Conflict across references | 18 |
| Reference uncertainty | 12 |
| Total | 141 |

These comparisons concern five directly compiled rules and provisional references. They do not establish complete statutory correctness.

## Remaining methodological work

- Independent review of the fixed rubric and assessment instruction.
- Independent assessment of 214 elements across six candidate responses.
- Confirmation of the formal experimental procedure and sample size.
- Confirmation of the complete model experiment in a separate environment.
