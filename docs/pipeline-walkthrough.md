# Compute offers: from Vast.ai to the marts

A plain-English walk through the `vast_ai_offers` pipeline, following one machine from Vast.ai to the
reports. The design decisions behind it are in [ADR-020](adr/020-compute-offers-market-census.md); the
terms (Offer, Slice, Machine, Census, Available / Taken) are defined in [CONTEXT.md](../CONTEXT.md).

**The example:** machine **#15489**, an RTX 4090 box with **5 GPUs** at **$0.40 per GPU per hour**. Vast.ai
lists it as several overlapping offers (slices): rent 1 GPU, rent 2, rent 4, and so on. The numbers are
rounded from a probe on 2026-10-03 and are illustrative.

Every night at **00:00 UTC**, when Vast.ai's daily quota resets, Airflow runs three stages in order:
**download → clean → report**.

```
Vast.ai ──(download, 00:00 UTC)──▶ BRONZE: raw offers, as Vast.ai sent them
        ──(clean, Spark)──────────▶ SILVER: clean offers
        ──(dbt)──▶ stg (offers) ──▶ int (MACHINES) ──▶ fct (machines × tariffs, cost + profit) ──▶ marts
```

Bronze and Silver keep what Vast.ai said (offers). Gold reshapes it into what is real (machines). If the
way machines are built ever changes, Gold can be rebuilt from Silver without downloading anything again.

---

## Stage 1: Download → Bronze (raw data)

*Code: `src/ingest/sources/vast_ai_offers.py` · Table: `bronze_sources.vast_ai_offers`*

**Goal:** every offer on the Vast.ai on-demand market, stored exactly as Vast.ai sent it.

1. **Label the snapshot.** The run gets the UTC day it was scheduled for, e.g. `2026-10-06 00:00` UTC.
   Everything from this run carries that label (`snapshot_at`), and so does any re-run that day. The real
   fetch time is `ingested_at`.
2. **Download the whole market in pieces.** Vast.ai returns at most 512 offers per request, a random
   sample when more match, so:
   - Ask for every offer ID → 512 come back → too many, so it is a sample. Use the sample's IDs to cut the
     ID range into 128 pieces (crowded ID stretches get narrower pieces).
   - Ask for each piece → each returns fewer than 512 → that piece is complete.
   - A piece that still comes back full fails the run with "raise census_range_count" (`fetch_census()`).
   - About 130 requests at one per second, using ~13–14k of the 20k rows/day quota.
3. **All or nothing.** If any piece fails, the run stops and nothing is saved. If Vast.ai answers that the
   quota is used up (a `Retry-After` of hours), it stops at once instead of retrying.
4. **Save.** Each offer becomes one row of ~40 columns: prices, GPU model, CPU, disk, location,
   `rentable_flag`, and the slice columns `gpu_fraction_of_machine` and `gpu_ids`.

**Our machine in Bronze**: one row per slice Vast.ai returned:

| offer_id | machine_id | GPUs | price/hr | gpu_fraction_of_machine | rentable |
|---|---|---|---|---|---|
| 8936322 | 15489 | 1 | $0.40 | 0.2 | yes |
| 8936325 | 15489 | 2 | $0.80 | 0.4 | yes |
| 8936323 | 15489 | 4 | $1.60 | 0.8 | yes |

Bronze only grows; nothing in it is changed or deleted. It is the raw history.

---

## Stage 2: Clean → Silver

*Code: `src/refine/sources/vast_ai_offers.py` (Spark) · Table: `silver_sources.vast_ai_offers`*

**Goal:** the same rows, cleaned and reliable.

1. **Read only what is new.** Bronze rows fetched (`ingested_at`) after anything already in Silver, so
   running it twice does not duplicate data (ADR-023).
2. **Clean the text:** remove non-ASCII characters, trim spaces, turn empty strings into nulls, shorten CPU
   names (`"AMD EPYC 7B13 64-Core Processor"` → `"AMD EPYC 7B13"`).
3. **Deduplicate.** If a download was retried, keep only the latest attempt for that snapshot.
4. **Fix the types** to the Silver schema and overwrite that day in Silver, so a re-run of a day replaces
   it.

**Our machine in Silver:** the same 3 rows, clean. Silver is still one row per offer: the trustworthy copy
of what Vast.ai said.

---

## Stage 3: Report → Gold (dbt on BigQuery)

*Code: `src/transform/models/`*

### 3a. `stg_vast_ai_offers`: staging

Renames and types the columns. Still one row per offer.

### 3b. `int_vast_ai_machines`: one row per machine

1. **Group the slices by machine.** Our 3 rows form one group: #15489.
2. **Machine size from any slice:** GPUs ÷ fraction = 1 ÷ 0.2 = **5 GPUs**, even though the biggest slice
   returned was 4. Every slice gives the same answer. A machine whose slices disagree on GPU model, size
   or per-GPU price (13–20 per census, e.g. a 5090 next to four 4090s) is dropped; the test
   `assert_stg_vast_ai_offers_machine_slices_agree` warns with them.
3. **Specs from the biggest slice** (CPU, RAM, disk), scaled to the whole machine when that slice is only
   part of it (here ×5/4). The DL score doesn't grow in step with GPUs, so it is left blank then (#134).
4. **Price for the whole machine:** $0.40 per GPU × 5 = **$2.00/hr**. The per-GPU price is the same on
   every slice; the same test checks it.
5. **Available GPUs:** the distinct `gpu_ids` listed by slices that can be rented now. The rest are taken
   (rented, switched off by its owner, or in no listed slice; the data cannot tell these apart). A machine
   with some GPUs available and some taken counts as both available and taken (ADR-030).

| machine_id | GPU | GPUs | price/hr | available GPUs |
|---|---|---|---|---|
| 15489 | RTX 4090 | 5 | $2.00 | 5 |

On 2026-10-05: 13,069 offers → **7,338 machines**, 23,362 GPUs (19 mixed machines dropped).

### 3c. The facts: machines, then cost and profit

**Goal:** for each GPU variant (model + memory), its profit if it ran in Macedonia, under every EVN tariff.

`fct_machines` keeps each census as the site reported it, one row per machine: 7,338 rows on 2026-10-05. Since
2026-12-22 it also holds Clore.ai's machines, about 3,000 a day; `marketplace` says which site a row is from (ADR-032).
When a site's next census arrives, its previous rows get an end (`valid_to`); current rows have
`valid_to = 9999-12-31`.

`fct_gpu_variants_by_tier` turns those machines into one typical machine per variant and prices it. It is rebuilt on
every run, so a corrected tariff or exchange rate reprices past censuses too (ADR-031):

1. **One GPU and one CPU TDP per variant** (ADR-034), from GPUArk and CodeCarbon, whatever power limit the hosts set. The
   GPUs of a machine share its CPU: for an RTX 4090 24 GB that is 450 W for the GPU and 85 W of CPU, the median of its
   machines.
2. **One row per marketplace, variant, verification value and tariff tier.** There are 7 tiers (consumer category × low/high
   window × block).
3. **Look up that day's values:** USD→MKD exchange rate, the tier's price per kWh, distribution fee.
4. **Calculate, per GPU:**
   - power: 450 W + half of 85 W = 492.5 W = 0.4925 kWh per hour
   - **cost** per hour (what running the GPU adds to the bill): kWh × (tariff + distribution fee), plus 18% VAT for
     households, ÷ exchange rate. The monthly access fee is left out: the host pays it whether the GPU runs or not
     (ADR-025)
   - ask: the median price per GPU
   - host earnings: ask × the site's host share, 80% on both today (ADR-033)
   - profit: host earnings − cost, also per TFLOP
   - % profitable: the share of machines whose own ask × host share is above that cost
   - expected profit: (the median price of the taken machines × host share − cost) × the share of GPUs taken (ADR-030)

### 3d. The marts: the answers

Profitability, history and the forecast read only `fct_gpu_variants_by_tier`. The market mart counts machines in
`fct_machines`. The marts DAG builds these two tables as well, after either site's DAG finishes.

| Mart | Question it answers |
|---|---|
| `mart_gpu_profitability` | For each GPU variant, tier and verification value, its typical machine's price (all, available, taken), cost and profit per GPU, % profitable |
| `mart_gpu_market` | Per GPU variant and census day, no tier: machines, GPUs, % verified, % available, host reliability |
| `mart_gpu_forecast` | "My GPU over the next hours": median market price per GPU × my GPU count, against the hourly EVN schedule |
| `mart_gpu_history` | Profit by hour per GPU variant: each census's machines priced at every local hour of its day (#40) |

In the first census, taken machines were cheaper per GPU than available ones (RTX 4090: ~$0.44 vs ~$0.51),
so the taken price is the more realistic expectation for a host.
