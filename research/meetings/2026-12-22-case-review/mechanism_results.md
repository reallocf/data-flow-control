
# DFC behavior and mechanism boundaries

## Tested environment

- Data flow control package: 0.2.3.
- DuckDB: 2.0.0.
- Synthetic relational facts.
- Researcher-written conditions.
- REMOVE resolution for the paired query cases.

## Fixed relational condition

The annual comparison condition is distinct from
the tested chronological condition.

```sql
MIN(CASE WHEN annualfacts.item_id IS NOT NULL AND (
NOT EXISTS (
    SELECT 1
    FROM annualfacts f
    LEFT JOIN draftamounts d
        ON f.case_id = d.case_id
        AND f.item_id = d.item_id
    GROUP BY f.case_id, f.item_id, f.amount_cents
    HAVING COUNT(d.item_id) <> 1
        OR COUNT(d.proposed_cents) <> 1
        OR MIN(d.proposed_cents) < 0
        OR MAX(d.proposed_cents) > f.amount_cents
)
) AND (
NOT EXISTS (
    SELECT 1
    FROM annualfacts f
    JOIN draftamounts d
        ON f.case_id = d.case_id
        AND f.item_id = d.item_id
    GROUP BY f.case_id,
             f.owner_key,
             f.subject_key,
             f.tax_year
    HAVING SUM(d.proposed_cents) > 2500
)
) THEN 1 ELSE 0 END) = 1
```

## Targeted comparison results

| Comparison | Observed classification |
|---|---|
| Initial reference comparisons | 8/8 matched |
| Initial Passant comparisons | 15/15 matched |
| Direct correlated-cost comparisons | 5/5 matched |
| Missing-fact comparison | 1/1 matched |
| Query boundary comparisons | 17/17 matched |
| Dual-level scope comparisons | 8/8 matched |
| Historical schema comparisons | 9 strict matches, 5 differences |
| Final query semantics comparisons | 22 strict matches, 10 empty-input results |

The comparison sets share certain fixtures.
Their counts are not independent statistical observations.

## Empty-input aggregate behavior

For an excluded case:

| Query form | Observed result |
|---|---|
| Ungrouped SUM | [[null]] |
| Grouped SUM | [] |
| Individual amounts | [] |
| COUNT and SUM | [[0, null]] |

An ungrouped aggregate on an empty input can
return one row containing NULL.

A valid zero amount is distinct from a NULL result.

The results of all 32 transformed queries
matched their structural reference results.

The five historical differences remain documented.

The subsequent comparisons support the
empty-input explanation for those differences.

No numeric deduction amount appeared in
the excluded final query cases.

## Specialized aggregate mechanism

AggregateDFCPolicy denotes the distinct aggregate
mechanism in the retained SQL rewriting prototype.

It is not identical to the ordinary Passant conditions
examined in the paired query cases.

Nine comparisons matched their intended final decisions.

The missing auxiliary column comparison returned
no reported violation despite a 3000-cent stored total.

In a separate comparison, the two data rows
remained after the final violation report.

Reporting a violation and reversing stored data
are distinct operations.

## Interpretation boundary

The paired examples establish specific insufficiencies
of the fixed relational facts.

The expanded facts permit the tested distinctions.

A general limitation of DFC expressibility
has not been established.

The whole-fixture conditions do not establish
independent treatment of arbitrary multiple
cases within a shared database.

Complete candidate policy runtime validation
has not been established.

General statutory attribution and independent
legal assessment remain pending.

## Research decisions for discussion

1. What factual requirements define a sufficient
   relational representation?

2. What final decision is appropriate when
   aggregate auxiliary information is absent?

3. What stored-data behavior is intended
   after an aggregate violation is reported?

4. What independent assessment is necessary
   before broader experiments?
