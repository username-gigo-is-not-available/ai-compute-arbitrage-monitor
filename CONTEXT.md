# AI Compute Arbitrage Monitor

A dbt project that ingests Vast.ai GPU compute offers, joins them with Macedonian EVN electricity tariff tiers and time-of-use schedules, and produces mart-level profitability analytics for arbitrage opportunities.

## Language

**Marketplace**:
A site where hosts list their machines for rent at their own price: Vast.ai or Clore.ai. The marts have separate rows for each, but a GPU variant has one GPU and one CPU TDP across both (ADR-034).
_Avoid_: Provider, platform, cloud

**Machine**:
A physical GPU server listed on a marketplace, identified by `marketplace` and `machine_id`; the same number on the other site is a different machine. The unit of market-benchmarking: every offer on a machine has the same per-GPU price, and its **machine size** (total GPU count, rented or not) is known from any one of its offers (ADR-020).
_Avoid_: Node, instance, box

**GPU variant**:
A GPU model with a specific memory size, e.g. RTX 3080 12 GB, which is a different variant from RTX 3080 10 GB. The level at which the marts show prices and profit.
_Avoid_: GPU model (one model can have several memory sizes), SKU

**Offer**:
A single Vast.ai rental listing — one slice of a machine's GPUs, at the machine's price. Identified by `offer_id`. A machine is usually listed as several overlapping offers (e.g. 1, 2 and all of its GPUs), so offers count listings, not GPUs.
_Avoid_: Instance, node, machine (these conflate the listing with the physical server)

**Slice**:
The specific set of a machine's GPUs that one offer rents. Slices of the same machine overlap; renting one makes the overlapping ones disappear.
_Avoid_: Bundle, partition

**Offer type**:
The pricing modality of an offer — `on_demand`, `bid`, or `reserved`. Only on-demand offers are collected: the bid price is the on-demand offer's minimum bid, and reserved prices equal on-demand prices unless a rental duration is given (ADR-020).
_Avoid_: Pricing mode, plan

**Census**:
One complete sweep of the Vast.ai on-demand market in which every listed machine appears, as opposed to a sample. A census is all-or-nothing: an incomplete one is never published (ADR-020).
_Avoid_: Scrape, pull, fetch, sample

**Offer snapshot**:
The market as of a scheduled day, built from one complete census, one row per offer keyed by `(offer_id, snapshot_at)`. `snapshot_at` is the ingest run's scheduled time floored to the UTC day (ADR-019), not the fetch moment — that is `ingested_at`. `int_vast_ai_machines` maps `snapshot_at` to `valid_from`.
_Avoid_: Record, row, version

**Available / Taken**:
A **GPU** is available when an offer that can be rented right now lists it (Vast.ai's `rentable` flag); otherwise it is **taken** — usually rented by someone, possibly switched off by its owner (the two cannot be told apart), or listed in no offer. A **machine** is available when any of its GPUs is and taken when any of its GPUs is, so a partly rented machine is both. `pct_available` counts GPUs, not machines (ADR-030).
_Avoid_: Rented (Vast.ai's `rented` flag means rented by the API caller, not by anyone)

**Verification**:
Vast.ai's trust status of a machine: `verified` (passed Vast.ai's reliability checks), `unverified` (not yet checked; every new host starts here) or `deverified` (lost its verification). Clore.ai has no such status, so its machines are `not_applicable`. A market median is computed per verification value. There is no median for all machines together: a host is always one value, so the API asks which (ADR-026).
_Avoid_: Verified flag, trusted

**Tariff tier**:
A specific EVN electricity price configuration — a combination of `consumer_category`, `tariff_window_type`, and `tariff_block_number` — valid for a date range. Versioned as SCD Type 2 with `tariff_tier_skey`.
_Avoid_: Tariff, rate, price tier

**Tariff window type**:
The low/high time-of-use window of a tariff tier (`low` or `high`). This is a property of the tier itself, not of the time of day.
_Avoid_: Scheduled window, TOU window

**Scheduled tariff window type**:
The effective tariff window at a specific hour, determined by the intersection of a tariff tier's `tariff_window_type` and the EVN time-of-use schedule (`dim_electricity_tariff_window_schedule`). Only present in `mart_gpu_history` and `mart_gpu_forecast`, where the join keeps the hours where the tier's window matches the schedule.
_Avoid_: Scheduled window, effective window, live window

**Tariff tier skey**:
Surrogate key for a tariff tier version in `dim_electricity_tariff_tiers`. Used as a foreign key in `fct_gpu_variants_by_tier` and as a grain column in the marts.
_Avoid_: Tier id, tier key

**Tariff fee**:
A charge component in the EVN electricity bill. Two types: `distribution` (per-kWh surcharge) and `access` (fixed monthly charge). Stored in `dim_electricity_tariff_fees` with `fee_type` column.
_Avoid_: Tariff charge, fee

**Tariff block**:
A progressive range of a household's high-tariff consumption within a billing period, each priced at its own per-kWh rate, like a tax bracket. Its kWh bounds scale with the billing period's length; low-tariff and business tiers have no blocks.
_Avoid_: Consumption tier, usage band

**Billing period**:
The interval between two consecutive EVN meter readings of one household, about 30 days long, on dates that differ per household. Tariff block consumption resets to zero when a new one starts.
_Avoid_: Month, calendar month, billing cycle

**Billing-period consumption**:
The high-tariff kWh the host's household has consumed so far in the current billing period, read from the host's own meter. It places the host in a tariff block.
_Avoid_: kWh consumed, monthly consumption, expected consumption

**Marginal tariff rate**:
The per-kWh price of the next high-tariff kWh the host consumes: the rate of the tariff block that contains the billing-period consumption.
_Avoid_: Average rate, effective rate, blended rate

**Cost**:
The hourly cost of running the host's GPU: its electricity at the tariff rate plus the per-kWh distribution fee, with VAT for household hosts. It excludes charges paid whether or not the GPU runs (the access fee and the public-lighting tax), so it is what running the GPU adds to the bill (ADR-025).
_Avoid_: Marginal cost, average cost, running cost, total cost

**Host share**:
The part of the renter's price the host is paid after the marketplace's fee: 80% on Vast.ai (its own typical figure, not a fixed fee) and 80% on Clore.ai. The asking price is always the renter's price; ask × host share is the host's earnings, and profit is earnings minus cost (ADR-033).
_Avoid_: Commission, take rate, payout

**Expected profit**:
What a GPU earns per hour on average, rented or not: the profit at the median ask of the taken machines × the share of GPUs taken. An idle hour counts as 0, and a loss stays negative. Profit without "expected" is per rented hour, at the median ask of all machines (ADR-030).
_Avoid_: Average profit, real profit, net profit

**Valid from / Valid to**:
SCD Type 2 validity endpoints. Provenance is per-entity: for the four EVN tariff
tables `valid_from` is a date parsed from the source text during refine
(`refine/assets/extraction.py:extract_valid_from_date`, `dd.mm.yyyy` →
`to_date`); it is not the snapshot or ingest timestamp. `valid_to` is
`9999-12-31` for the current version. Validity ranges are half-open
`[valid_from, valid_to)` per the **Validity range** entry.
_Avoid_: Effective date, expiry, as-of

**Validity range**:
A version's half-open interval `[valid_from, valid_to)` — it covers `valid_from <= t < valid_to`. Adjacent
versions never overlap and the boundary instant belongs to exactly one version. The SCD Type 2 integrity
invariant is contiguity per natural key: at most one active version (no double active) and no overlapping
ranges, enforced by the `assert_scd2_double_active` and `assert_scd2_no_overlapping_ranges` tests.
_Avoid_: Closed interval, active period, effective window

**Host**:
The economic actor this project models — someone who owns GPUs, places them in Macedonia at EVN electricity rates, and rents them out on Vast.ai at the global market price. The cost model is the host's electricity; the revenue is the host share of the rental price. The host is a household or a small customer (under 50 employees and €2M revenue), the only consumers on EVN's regulated universal-supply tariffs; typically 1–4 consumer GPUs. Larger operators buy power on the open market at contract prices the cost model doesn't cover, so the marts' cost for datacenter GPUs (B200, H200) is not what their owners pay.
_Avoid_: Renter, consumer, buyer

**Market-benchmarking**:
The practice of treating competitors' Vast.ai machines as a proxy for what the host can charge for a similar GPU. Taken machines show prices that are being paid; available machines show the competition. The marts compare machines to answer "which GPU config is worth hosting," not to model the host's own listings.
_Avoid_: Own-inventory, confirmed demand (a taken machine may be offline, not rented)

**Fact / Opinion**:
The line between the marts and the API. A **fact** has one right answer whoever asks (a GPU's machine count, its median ask) and is computed in dbt. An **opinion** depends on who asks (how many machines are enough to trust, which metric to rank by) and is applied by the API as a parameter. Marts never rank, threshold or hide rows; they keep the counts the API needs to do so (ADR-026).
_Avoid_: Business logic (too vague to say which side something belongs on)

**Electricity-only cost model**:
The deliberate scope of the cost model — it covers only the electricity of the GPU and its share of the CPU (TDP-based), not hardware capex, maintenance, or placement fees. The host is assumed to already own the GPU; this is not a break-even calculator.
_Avoid_: Total-cost, ROI, break-even

**TDP**:
The manufacturer's power figure of a GPU or CPU, the most the cost model lets it draw. The same for every host.
_Avoid_: Power limit (what one host has set on their own card, often lower)

**Utilization**:
The share of its TDP a part is assumed to draw while the machine is rented: a fixed value in the marts, a slider in the app.
_Avoid_: Load, usage

**Forecast**:
A forward-looking, per-machine, tariff-window-aware projection of electricity cost and profit over a specific future time window (e.g., "my GTX 3080 over this weekend"). Distinct from market-scanning, which ranks current offers.
_Avoid_: Scenario, projection, estimate
