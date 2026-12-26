
# Partnership scope attribution

## Legal basis

- [26 U.S.C. 274(b)(2)(A)](https://www.law.cornell.edu/uscode/text/26/274)
- [26 CFR 1.274-3(f)(1)](https://www.law.cornell.edu/cfr/text/26/1.274-3)

The annual gift restriction concerns both a
partnership and its members.

## Historical candidate evidence

Candidate: 274_A-H-1

Policy identifier: Pdb0a1a26b70e

Rule: R03

Relevant retained fields appear verbatim below.


**R03F01: effect**

> Applies the $25 limit to a partnership's gifts both at the partnership level and at each member level, so a single gift may be subject to limit at more than one taxpayer level.

**R03F02: conditions[1]**

> The gift is made by a partnership.

**R03F03: required_facts[1]**

> Whether owner_key denotes a partnership

**R03F04: required_facts[2]**

> Identity of partnership members and their allocations

**R03F05: required_facts[3]**

> Whether gifts are attributed to members

**R03F10: expressibility**

> not_expressible

**R03F11: unresolved_references[1]**

> No partnership membership or entity-type data exists in schema.

**R03F12: unresolved_references[2]**

> Method for allocating gift cost among members is not stated in the supplied text.

The historical rule contains no constraint field.

The label not_expressible is the candidate's
assessment of the available representation.

It does not establish mathematical impossibility
or a general limitation of DFC.

Only the fields relevant to this case appear here.

## Identical initial facts

All monetary values are integer cents.

P denotes a partnership. M and Q denote distinct
stipulated member identities. R denotes the recipient.

The two initial tables are identical in situations A and B.

### AnnualFacts, relevant columns

| case_id | item_id | owner_key | subject_key | tax_year | amount_cents |
| --- | --- | --- | --- | --- | --- |
| 1 | 1 | P | R | 2026 | 1500 |
| 1 | 2 | M | R | 2026 | 1500 |

### DraftAmounts

| case_id | item_id | proposed_cents |
| --- | --- | --- |
| 1 | 1 | 1500 |
| 1 | 2 | 1500 |

## Additional relational information

The scope_attribution relation associates an item
with a stipulated constraint scope and amount.

### Situation A

| case_id | item_id | scope_id | attributed_cents |
| --- | --- | --- | --- |
| 1 | 1 | P | 1500 |
| 1 | 1 | Q | 1500 |
| 1 | 2 | M | 1500 |

### Situation B

| case_id | item_id | scope_id | attributed_cents |
| --- | --- | --- | --- |
| 1 | 1 | P | 1500 |
| 1 | 1 | M | 1500 |
| 1 | 2 | M | 1500 |

The scope_state relation contains case_id and
a Boolean complete field.

The complete field is true in situations A and B.
It is false in the unavailable-attribution comparison.

The completeness value is a stipulated factual
assumption, not a proof of legal completeness.

Multiple attribution entries for one gift do not
create additional proposed deductions.

The attribution amounts are stipulated facts,
not a general statutory allocation formula.

## Reference decisions and observed results

| Situation | Scope totals in cents | Reference decision |
|---|---|---|
| A | P: 1500, Q: 1500, M: 1500 | Within tested limits |
| B | P: 1500, M: 3000 | Member limit exceeded |
| Attribution unavailable | Undetermined | Insufficient facts |

| Situation | Grouped SUM result |
| --- | --- |
| A | [[1, 3000]] |
| B | [] |
| Attribution unavailable | [] |

Each returned grouped row contains case_id and
the sum of the proposed deductions.

An empty result contains no admitted monetary row.

The unavailable-attribution case is undetermined,
not a confirmed monetary violation.

The fixed relational facts cannot distinguish
situations A and B.

## Tested DFC condition

This researcher-written condition is distinct from
the historical candidate description.

Sources: annualfacts, draftamounts.

Resolution: REMOVE.

The additional relations are referenced within
the SQL condition.

The comparison concerns full-cost deduction
proposals and the stipulated scope facts.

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
) AND (
NOT EXISTS (
    SELECT 1
    FROM annualfacts f
    JOIN draftamounts d
        ON f.case_id = d.case_id
        AND f.item_id = d.item_id
    WHERE d.proposed_cents <> f.amount_cents
)
) AND (
NOT EXISTS (
    SELECT 1
    FROM annualfacts f
    LEFT JOIN scope_state s
        ON f.case_id = s.case_id
    WHERE s.complete IS DISTINCT FROM TRUE
       OR NOT EXISTS (
           SELECT 1
           FROM scope_attribution a
           WHERE a.case_id = f.case_id
             AND a.item_id = f.item_id
       )
)
) AND (
NOT EXISTS (
    SELECT 1
    FROM annualfacts f
    JOIN scope_attribution a
        ON f.case_id = a.case_id
        AND f.item_id = a.item_id
    GROUP BY f.case_id,
             a.scope_id,
             f.subject_key,
             f.tax_year
    HAVING SUM(a.attributed_cents) > 2500
)
) THEN 1 ELSE 0 END) = 1
```


## Scope information and test boundary

The scope_id field identifies a stipulated taxpayer
scope. It does not independently establish legal
entity classification or partnership membership.

The attributed_cents field contains an amount assigned
to that scope for the conditional monetary comparison.

The scope condition compares attributed costs, with
full-cost proposed deductions stipulated in these cases.

The condition checks the entire synthetic fixture.
The comparison does not establish independent
admission of arbitrary cases in a shared database.

The added relations have the required fields below.

| Relation | Field | Meaning |
|---|---|---|
| scope_attribution | case_id | Experimental fixture identity |
| scope_attribution | item_id | Gift identity within the fixture |
| scope_attribution | scope_id | Stipulated taxpayer scope |
| scope_attribution | attributed_cents | Amount assigned to that scope |
| scope_state | case_id | Experimental fixture identity |
| scope_state | complete | Stipulated attribution completeness |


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

Situation A: `[[1, 3000]]`

Situation B: `[]`
