# ADR 031: Recorded facts are incremental, calculated facts are rebuilt

## Status

Accepted. Splits the fact of ADR-003 and ADR-020 in two. Amends ADR-024.

## Context

`fct_compute_offers` had one row per machine, census and tariff tier, and mixed two kinds of data:

- **Recorded:** what Vast.ai reported in a census (specs, ask, verification, available GPUs). It can't be fetched again.
- **Calculated:** cost and profit, from the tariffs, fees, VAT and exchange rate in our own dims. It can always be
  calculated again.

Both were incremental, which caused three problems:

- A census was priced once. Correcting a tariff or exchange rate later didn't reprice it without a full refresh.
- A census without an exchange rate or tariff was dropped by the inner joins. The grain test started from the fact's
  own rows, so it never saw the missing machines.
- Every machine was repeated for 7 tiers, so `mart_gpu_model_summary` needed a `select distinct` to count machines.

## Decision

- **Recorded data is incremental; data calculated from our dims is rebuilt in full on every run.**
- **`fct_compute_offers`** has one row per machine and census. It stays incremental and is the only one of the two that
  closes rows (`close_old_versions`, ADR-024).
- **`fct_compute_offers_by_tier`** has one row per machine, census and tariff tier: tariff, fees, VAT, exchange rate,
  cost and profit. It is a full table and copies `valid_from`, `valid_to`, the GPU
  model and memory, and the verification from the machine row; rebuilt every run, the copies can't go stale.
- **The exchange rate belongs to the by-tier table**, though it doesn't depend on the tier: it is an input of the
  calculation, and in the incremental table a corrected rate would never arrive.
- **The joins stay inner, and the test starts from `fct_compute_offers`.** Every machine row must have the tiers in
  force at its census, so a missing rate fails `assert_fct_compute_offers_by_tier_every_tier`. Once the dim is fixed,
  the next run prices the census.
- **The GPU variants split the same way**, so both levels read alike: `fct_gpu_variants` (counts, specs, ask) and
  `fct_gpu_variants_by_tier` (cost and profit). Each groups the machine table of the same shape, since a median profit
  needs each machine's own profit. The marts join them; the forecast needs only the first.

## Considered Options

- **Keep one fact and re-read the last 3 days on each run.** Smaller change. Rejected: a correction older than 3 days
  still needs a full refresh.
- **Two incremental facts.** Rejected: two copies of the closing logic, and corrections still don't reprice.
- **Left joins with a null cost.** Rejected: the broken rows would stay in the table and the medians would skip them
  without a word.

## Consequences

- **Positive**:
  - Costs and profits always match the current dims, and a missing rate turns the run red.
  - One row is one machine in `fct_compute_offers`: 46,857 rows instead of 327,999 on 2026-12-19.
- **Negative**:
  - Correcting a past tariff changes past profits, so an earlier number can't be reproduced from the table.
  - The by-tier table is recalculated for all censuses on every run, ~57,600 more rows each day. If that gets slow,
    it can become incremental again.
  - The new grain needs one `dbt build --full-refresh --select fct_compute_offers+` when this is deployed.

## Amendment (2026-12-21): the price marts read one table

- **`fct_compute_offers_by_tier` carries every column** of the `fct_compute_offers` row (`o.*`), not only the ones
  its cost needs.
- **`fct_gpu_variants_by_tier` takes all its medians from it**: counts, TDP, TFLOPS, the three asks, cost, profit.
  `mart_gpu_profitability` and `mart_gpu_history` read only this table; they no longer join `fct_gpu_variants`.
- **`fct_gpu_variants` stays for the forecast**, which prices future hours with today's tariffs and so needs the
  medians with no tier.
- **Cost:** the machine medians are written once per tier (7×) and in two models. Both are rebuilt from the same
  machines on every run, so they agree; the tables hold hundreds of rows per census.

## Amendment (2026-12-22): one TDP per GPU variant, no machine-by-tier table

_The median TDP is replaced by official TDPs since 2026-12-26 (ADR-034)._

- **Every machine of a GPU variant is priced with the same TDP**: the median of what all hosts of that variant report
  in the census, whatever their verification. The electricity cost then depends on the variant and tier, not the
  machine.
- **`fct_compute_offers_by_tier` is gone.** `fct_gpu_variants_by_tier` prices the variants itself, and is still rebuilt
  in full on every run. `fct_compute_offers` keeps the TDP each host reported.
- **`fct_gpu_variants` is gone.** The forecast reads `fct_gpu_variants_by_tier` too, so it uses the tariffs and
  exchange rate of the latest census day; new ones reach it with the next census.
- **Rejected: the highest TDP.** One host allowing 600 W would raise the cost of every RTX 4090 by a third.
- **Rejected: official TDPs from DBGPU.** For most common cards the median is already close to them, so it isn't worth
  the name matching.
- **Cost:** hosts who limit their power no longer show a lower cost, and the TDP of a variant with few machines can move
  between censuses. On 2026-11-15, 20 of 1,001 rows with 5 or more machines changed sign, 18 of them to a loss.
