# ADR 032: Clore.ai is the second marketplace

## Status

Accepted (2026-12-22).

## Context

The project prices a host's GPU on Vast.ai only. A second marketplace would answer where to list it. It has to take new
hosts and publish each machine's price and whether it is rented, or the medians and the share taken can't be computed.

## Decision

- **Clore.ai is the second marketplace.** Hosts set their own price, and one public request returns every machine
  (3,148 on 2026-12-22), one row per machine.
- **Collected once a day.** The response is today's market, so a day not collected is lost (ADR-019).
- **Bronze keeps Clore's own names and units**: price per day for the whole machine, in each currency the host accepts.
- **Silver gives the GPUs Vast.ai's names** (`RTX 4070 Ti SUPER` -> `RTX 4070S Ti`), by fixed rules, so both sites share
  one GPU variant and nothing changes for Vast.ai's history.
- **Names are the site plus what one row is**: `vast_ai_offers` up to `stg`, `int_vast_ai_machines` from there, and
  `clore_ai_machines` throughout. `compute_offers` in older ADRs is today's `vast_ai_offers`.
- **`int_clore_ai_machines` gives Vast.ai's units**: price per hour, memory snapped to the card's size. The price is the
  dollar price, or the coin price in dollars where the host takes no dollars (2%).

## Considered Options

- **RunPod.** Rejected: closed to new hosts, one price per GPU type, no machines and no rented share.
- **TensorDock.** Rejected: its API is shut down.
- **Akash.** Rejected: its public price API is per GPU type and covers about 400 GPUs.
- **Fuzzy name matching.** Rejected: "RTX 4070 Ti" and "RTX 4070 Ti SUPER" look alike, and a wrong match is silent.

## Consequences

- A GPU that needs a new name rule shows up as its own variant until the rule is added.
- Clore's power limits are the hosts' settings, often below the card's default, so they are not its TDP.
- About 4% of machines mix GPU models; `int_clore_ai_machines` drops them, as Vast.ai's are.

## Amendment (2026-12-22): both marketplaces share one fact table

- **`fct_machines` replaces `fct_compute_offers`**: one row per marketplace, machine and census. 30 machine IDs exist on
  both sites for different machines, so `marketplace` is part of the key.
- **Each marketplace loads and closes on its own.** Closing at the table's next census would end a site's rows on a day
  only the other site was collected.
- **The marts have rows per marketplace.** Clore.ai's verification is `not_applicable`: calling its hosts `unverified`
  would mean they have yet to pass a check that doesn't exist.
- **One TDP per GPU variant over both sites** (ADR-031; an official one since ADR-034). On 2026-12-22 it moved 15 of 79 shared variants by more than 5%,
  since Clore.ai's hosts set lower limits; the RTX 5090 went from 570 to 550 W and the RTX 4090 stayed at 450 W.
- **Clore.ai's TFLOPS are the variant's median on Vast.ai**, as it reports none. Cards only Clore.ai lists have none.
  _(Since ADR-034 the marts use GPUArk's TFLOPS for both sites.)_
- **The marts DAG builds `fct_machines` and `fct_gpu_variants_by_tier`.** Two dataset DAGs would write to one table at
  the same time; the marts DAG runs once at a time, after either.
- **Marketplace fees came later**, in ADR-033. Here profit was the ask minus electricity.
