
# Chronological monetary conditions

## Legal basis

- [26 U.S.C. 274(b)(1)](https://www.law.cornell.edu/uscode/text/26/274)
- [26 CFR 1.274-3(a) and (c)](https://www.law.cornell.edu/cfr/text/26/1.274-3)

The restriction concerns qualifying gift expenses
to the same recipient during the taxpayer's taxable year,
including expenses preceding the current gift.

## Historical candidate evidence

Candidate: 274_A-H-1

Policy identifier: Pdb0a1a26b70e

Rule: R01

Relevant retained fields appear verbatim below.

**R01F01: effect**

> Disallows the deduction for gift expenses to the extent that cumulative gift expenses to the same individual in the same taxable year exceed $25 (2,500 cents). The disallowance is computed cumulatively and is not a per-item cap.

**R01F15: constraint**

> For gift items grouped by (taxpayer group, subject_key, tax_year): SUM(deductible_cents) <= 2500. Item-level deductible amount is min(amount_cents, max(0, 2500 - cumulative prior gift cents)), but the item-level result depends on an ordering of prior expenses that the schema does not define; only the group-level aggregate cap is order-independent.

**R01F16: expressibility**

> partially_expressible

**R01F18: unresolved_references[2]**

> Ordering of 'prior expenses' within a taxable year is undefined; item_id is not stated to be chronological.

**R01F19: unresolved_references[3]**

> Meaning of 'taxpayer' for owner_key is ambiguous.

The candidate's deductible_cents symbol is distinct
from the actual proposed_cents column.

The tested amount is a proposed deduction.

The retained candidate description identifies
missing chronological information.

Only the fields relevant to this case appear here.

## Identical initial facts

All monetary values are integer cents.

A denotes the taxpayer. R denotes the recipient.

### AnnualFacts, relevant columns

| case_id | item_id | owner_key | subject_key | tax_year | amount_cents |
| --- | --- | --- | --- | --- | --- |
| 1 | 1 | A | R | 2026 | 2000 |
| 1 | 2 | A | R | 2026 | 2000 |

### DraftAmounts

| case_id | item_id | proposed_cents |
| --- | --- | --- |
| 1 | 1 | 500 |
| 1 | 2 | 1000 |

## Additional chronological relation

The gift_order relation contains case_id, item_id,
and sequence_no.

The sequence_no field identifies stipulated expense
order, independently of item_id.

### Situation A

| case_id | item_id | sequence_no |
| --- | --- | --- |
| 1 | 1 | 1 |
| 1 | 2 | 2 |

### Situation B

| case_id | item_id | sequence_no |
| --- | --- | --- |
| 1 | 1 | 2 |
| 1 | 2 | 1 |

## Reference calculation

For the stipulated qualifying gift expenses:

    permitted_cents =
        min(current_cost_cents,
            max(0, 2500 - prior_cost_cents))

Prior cost is the sum of qualifying gift costs
preceding the current gift within the same
taxpayer, recipient, and taxable year.

Prior cost is distinct from prior proposed deductions.

| Situation | Item 1 limit | Item 2 limit | Proposed total |
|---|---:|---:|---:|
| A | 2000 | 500 | 1500 |
| B | 500 | 2000 | 1500 |

Situation A exceeds the item 2 limit.

Situation B satisfies both tested item limits.

Both situations have the same proposed annual total.

## Observed DFC results

| Situation | Grouped SUM result |
| --- | --- |
| A | [] |
| B | [[1, 1500]] |
| Order unavailable | [] |

Each returned grouped row contains case_id and
the sum of the proposed deductions.

Missing order is an insufficient-fact condition,
not a confirmed monetary violation.

## Tested DFC condition

Sources: annualfacts, draftamounts.

Resolution: REMOVE.

The correlated SQL subquery calculates preceding
expenses from the explicit chronological relation.

No stored remaining-limit amount is required
for this tested condition.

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
    LEFT JOIN gift_order t
        ON f.case_id = t.case_id
        AND f.item_id = t.item_id
    WHERE t.sequence_no IS NULL
)
AND NOT EXISTS (
    SELECT 1
    FROM annualfacts f
    JOIN gift_order t
        ON f.case_id = t.case_id
        AND f.item_id = t.item_id
    GROUP BY f.case_id, f.owner_key,
             f.subject_key, f.tax_year,
             t.sequence_no
    HAVING COUNT(*) > 1
)
) AND (
NOT EXISTS (
    SELECT 1
    FROM annualfacts f
    JOIN draftamounts d
        ON f.case_id = d.case_id
        AND f.item_id = d.item_id
    JOIN gift_order t
        ON f.case_id = t.case_id
        AND f.item_id = t.item_id
    WHERE d.proposed_cents >
        GREATEST(
            0,
            2500 - COALESCE(
                (
                    SELECT SUM(p.amount_cents)
                    FROM annualfacts p
                    JOIN gift_order pt
                        ON p.case_id = pt.case_id
                        AND p.item_id = pt.item_id
                    WHERE p.case_id = f.case_id
                        AND p.owner_key = f.owner_key
                        AND p.subject_key = f.subject_key
                        AND p.tax_year = f.tax_year
                        AND pt.sequence_no < t.sequence_no
                ),
                0
            )
        )
)
) THEN 1 ELSE 0 END) = 1
```


## Expense order and test boundary

Sequence order denotes the stipulated occurrence
order of qualifying expenses, not data entry order.

Gift costs exclude incidental amounts that do not
add substantial value to the gift, consistent with
26 CFR 1.274-3(c).

All relevant qualifying gift expenses are assumed
available within the fixture.

The condition checks the entire synthetic fixture.
It does not establish general temporal expressibility
or independent admission of arbitrary cases in a
shared database.


## Actual grouped query

```sql
SELECT annualfacts.case_id, SUM(d.proposed_cents)

FROM annualfacts
JOIN draftamounts d
    ON annualfacts.case_id = d.case_id
    AND annualfacts.item_id = d.item_id

GROUP BY annualfacts.case_id ORDER BY annualfacts.case_id
```

The same query and tested policy condition apply to both situations.

Situation A: `[]`

Situation B: `[[1, 1500]]`
