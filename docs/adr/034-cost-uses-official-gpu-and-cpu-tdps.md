# ADR 034: The electricity cost uses official GPU and CPU TDPs

## Status

Accepted (2026-12-26). Replaces the median TDP of ADR-031's amendment of 2026-12-22.

## Context

The cost counted the GPU only, at the median power limit its hosts set. That limit is a setting, not the card's TDP: it
moves between censuses and is often lower on Clore.ai. The CPU wasn't counted at all. The app will let a user lower the
power of both parts, which needs a fixed maximum for each.

## Decision

- **kWh per GPU = (GPU TDP x GPU utilization + CPU TDP per GPU x CPU utilization) / 1000.** The marts use 100% and 50%
  (`dbt_project.yml`); in the app they are the starting positions of two sliders. RTX 4090 24 GB: 450 + 85 x 50% = 492.5 W.
- **GPU TDP from GPUArk** (<https://gpuark.com/datasets/>, CC BY 4.0), in `dim_gpu_specs`. A memory size it doesn't
  list takes the closest one of the same model. Four wrong values are corrected in `src/refine/seeds/gpu_specs.py`.
- **TFLOPS from GPUArk too**, one value per variant on both marketplaces: Clore.ai reports none.
- **CPU TDP from CodeCarbon** (MIT), in `dim_cpu_specs`, with the cores of one CPU.
- **Both lists are datasets like EVN's**: read from the web every day, through Bronze and Silver. Silver gives the GPUs our
  names; CPUs join on the macro `cpu_key`. The latest fetch prices past censuses too, so a correction reaches them.
- **A GPU or CPU missing from the latest list keeps its last known values** (2026-12-28), so it doesn't vanish from the
  marts when a list drops or renames it. One removed because it was wrong stays too, until we remove it.
- **A TDP or TFLOPS that moves more than 20% between two fetches gives a warning**, since a card's specs don't change. The
  new value is still used.
- **CPU TDP per GPU = CPU TDP x CPUs / GPUs of the machine**, because the GPUs share the CPUs. CPUs = threads / (2 x
  cores), at least one. The variant takes the median of its machines whose CPU is listed.
- **A machine with an unknown CPU still counts for the price.** A variant without a GPU TDP or any known CPU has no cost
  and is left out of the profit marts; `assert_fct_machines_gpu_variants_have_tdp` warns with it. `fct_machines` and
  `mart_gpu_market` keep everything, with the limit each host reported.
- **`gpu_min_watts`** is the 10th percentile of the hosts' limits, the lowest position of the GPU slider.

## Considered Options

- **Two CSV files in the repo, loaded by `dbt seed`.** Less code, and every value is reviewed before it is used. Rejected:
  new cards would have to be added by hand, and every other source is read live.
- **Keep the hosts' median for the GPU.** Rejected: two kinds of TDP in one formula, and no maximum for a slider.
- **GetDeploying's GPU list.** Matches 89% of the GPUs against GPUArk's 96%, and has wrong values for some A100, H100
  and H200 cards. It is the backup.
- **A fixed number of watts for the rest of the machine.** Rejected: it would be a guess, the same for every machine.
- **RAM, by CodeCarbon's estimate.** Left out: it changes little.

## Consequences

- In the census of 2026-12-26 the average cost rose from $0.0639 to $0.0766 per GPU-hour, and 197 of 2,303 profitable
  rows (variant x verification x tier) turned into a loss.
- 23 variants of that census have no cost, 71 machines of 12,011. The largest is the P104-100 (34 machines).
- A new GPU or CPU arrives with the daily fetch. One spelled in a new way needs a new name rule (#205): the test warns
  about a GPU, a CPU is only skipped.
- GPUArk doesn't say where its values come from. The 50% is CodeCarbon's assumption, not a measurement.
- Board, RAM, fans, disks and power supply losses are still not counted.
