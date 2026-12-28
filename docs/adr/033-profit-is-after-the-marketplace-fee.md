# ADR 033: Profit is after the marketplace's fee

## Status

Accepted (2026-12-24). Amended 2026-12-28: Vast.ai's share is 0.80, not 0.75 (see the end).

## Context

Both sites' APIs return the price the renter pays. The host is paid less, and profit counted the full price, so it was
too high and couldn't say which site pays a host more.

- **Clore.ai publishes its fee** (<https://docs.clore.ai/for-hosts/host-fees>): the host keeps 80% when paid in BTC or
  dollar coins, 95% when paid in CLORE.
- **Vast.ai publishes no number.** It says hosts earn the price they set and customers may see another one
  (<https://vast.ai/hosting/calculator>). Two hosts arrive at 75% separately: one compares its own price with its public
  offer (<https://github.com/Toanzzz/vastai-hosting>), one says renters pay about 33% on top
  (<https://vast.sale/articles/a30?lang=en>).

## Decision

- **One host share per marketplace**, in `dbt_project.yml`: 0.75 for Vast.ai, 0.80 for Clore.ai.
- **Profit = median ask x host share - electricity cost.** `pct_profitable` compares each machine's own ask x host share
  with the cost.
- **Asks stay the renter's price.** `host_share` and `host_earnings_per_gpu_usd_per_hr` sit beside them in
  `fct_gpu_variants_by_tier` and the three marts with profit.
- **The forecast takes its profit from `fct_gpu_variants_by_tier`** instead of calculating it again.

## Considered Options

- **80% for both.** Rejected: the hosts' own figures for Vast.ai say 75%.
- **95% for Clore.ai.** Rejected as the default: it needs the host to be paid in CLORE, whose price moves.

## Consequences

- On 2026-12-24, 144 of 1,953 Vast.ai rows and 48 of 763 Clore.ai rows (variant x verification x tier) went from
  profit to loss.
- Vast.ai's share is an estimate: a different real fee moves every Vast.ai profit.
- The shares also apply to past censuses, since older ones aren't known.
- For a Clore.ai host paid in CLORE, profit is too low.
- A user's own price in the app is the renter's price, like the asks: their profit is price x `host_share` - cost.

## Amendment (2026-12-28): 80% for Vast.ai

Vast.ai does give a number, in an article of 2026-05-18
(<https://vast.ai/article/how-much-money-can-you-earn-renting-out-your-gpu-on-vast-ai>): "Live GPU prices are typically
about 25% above what hosts earn." The host's part of the renter's price is then 1 / 1.25 = 80%.

- **`vast_ai_host_share` is 0.80**, the same as Clore.ai's. Vast.ai's own figure is preferred to the two hosts' 75%.
- It is still an estimate: "typically" is not a fixed fee, and the sentence is about GPU prices only.
- In the census of 2026-12-28, 33 of 1,876 Vast.ai rows (variant x verification x tier) go from loss to profit.
