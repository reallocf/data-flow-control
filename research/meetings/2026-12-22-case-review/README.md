
# Section 274 case review

December 22, 2026 research discussion.

## Research question

Can additional relational facts distinguish statutory
situations that are indistinguishable in the fixed
relational model?

The investigation separates statutory interpretation,
factual sufficiency, policy construction, and DFC behavior.

DFC denotes data flow control.

## Terminology

| Term | Definition |
|---|---|
| Candidate policy description | Historical model output describing statutory conditions. |
| Tested DFC condition | Researcher-written condition examined through actual database queries. |
| Assessment position | One candidate policy paired with one predefined statutory requirement. |
| Deficiency indication | A provisional diagnostic classification, not an independently confirmed legal error. |
| Constraint scope | The taxpayer, recipient, and taxable year associated with a monetary restriction. |
| Case identifier | An experimental fixture identifier, not a statutory grouping dimension. |
| Attributed amount | An amount stipulated as belonging to a particular constraint scope. |
| Proposed deduction | An amount submitted for checking, not an approved deduction. |
| Qualifying expense | A gift expense assumed to satisfy the other relevant legal requirements in these examples. |

## Assessment counts

| Quantity | Count |
|---|---:|
| Planned candidates | 27 |
| Reviewed candidates | 26 |
| Planned assessment positions | 963 |
| Reviewed assessment positions | 929 |
| Missing assessment positions | 34 |
| Substantive deficiency indications | 27 |
| Scope indications within those 27 | 18 |

One candidate accounts for all 34 missing positions.

The ratio 18/27 describes the composition of the
identified indications. It does not establish the
failure rate of all candidate policies.

## Two targeted cases

1. [Partnership scope attribution](scope_case.md)
2. [Chronological monetary conditions](chronology_case.md)
3. [DFC behavior and mechanism boundaries](mechanism_results.md)

## Historical relational definitions

The retained table definitions appear below.


```sql
CREATE TABLE AnnualFacts (
    case_id INTEGER NOT NULL,
    item_id INTEGER NOT NULL,
    family VARCHAR NOT NULL,
    owner_key VARCHAR NOT NULL,
    subject_key VARCHAR NOT NULL,
    tax_year INTEGER NOT NULL,
    amount_cents BIGINT NOT NULL,
    eligible BOOLEAN,
    qualified_plan BOOLEAN,
    PRIMARY KEY (case_id,item_id)
);

CREATE TABLE DraftAmounts (
    case_id INTEGER NOT NULL,
    item_id INTEGER NOT NULL,
    proposed_cents BIGINT
);
```

The owner_key field identifies a taxpayer group
in the gift examples. It does not independently
establish entity type or membership.

The subject_key field identifies the recipient.

The family, eligible, and qualified_plan fields
remain part of the historical schema.

Gift classification and eligibility are stipulated
for the targeted examples. Award plan classification
is irrelevant to these gift examples.

The investigation concerns specific monetary restrictions,
not complete statutory deduction entitlement.


## Interpretation of query results

A returned monetary amount is a proposed deduction
that satisfies the tested conditions for the specified
fixture and query.

It does not constitute approval by a tax authority.

The term case refers to a synthetic experimental
fixture, not a proceeding or agency determination.
