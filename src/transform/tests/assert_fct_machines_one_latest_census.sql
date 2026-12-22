-- Each marketplace has exactly one current census in fct_machines: its own latest day, even when the other site has a
-- newer one (ADR-032).

select
    marketplace,
    count(distinct if(valid_to = timestamp '9999-12-31', valid_from, null)) as current_censuses,
    max(if(valid_to = timestamp '9999-12-31', valid_from, null)) as current_valid_from,
    max(valid_from) as latest_valid_from
from {{ ref('fct_machines') }}
group by marketplace
having
    current_censuses != 1
    or current_valid_from != latest_valid_from
