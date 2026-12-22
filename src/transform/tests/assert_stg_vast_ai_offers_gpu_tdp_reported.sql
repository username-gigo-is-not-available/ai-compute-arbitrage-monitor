{{ config(severity = 'warn') }}

-- Every machine in a census reports a GPU power draw. Cost is TDP x tariff, so int_vast_ai_machines drops the
-- machines without one (#53); this warns with them.

select
    machine_id,
    snapshot_at,
    max(gpu_tdp_watts) as max_gpu_tdp_watts
from {{ ref('stg_vast_ai_offers') }}
group by machine_id, snapshot_at
having coalesce(max(gpu_tdp_watts), 0) <= 0
