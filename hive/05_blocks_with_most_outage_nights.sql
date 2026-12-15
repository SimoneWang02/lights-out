-- Q5. The 20 blocks with the most nights under an open outage complaint
--
-- A block here is one H3 cell (about 66 m across), counted on its own
-- without its neighbours (geo 'r10k0').

USE lightsout;

SELECT
    cell,
    count(*)           AS outage_nights,
    max(n_complaints)  AS most_complaints_open_at_once
FROM gold_exposure
WHERE spec   = 'A'
  AND geo    = 'r10k0'
  AND kind   = 'dark'
  AND period = 'night'
GROUP BY cell
ORDER BY outage_nights DESC
LIMIT 20;
