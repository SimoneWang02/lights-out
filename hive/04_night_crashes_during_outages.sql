-- Q4. Night pedestrian crashes that happened during a lamp outage, by borough
--
-- Joins every crash to the exposure table (95.5M rows): was a dark-lamp
-- complaint open on that block, or the 6 around it, on that night?
-- spec 'A' = open from created to closed, geo 'r10k1' = the block plus its neighbours.
-- A NULL borough means NYPD left it blank; the crash still has coordinates.

USE lightsout;

SELECT
    c.borough,
    count(*) AS night_ped_crashes_during_outage
FROM gold_crashes c
JOIN gold_exposure e
    ON  e.cell   = c.cell
    AND e.`date` = c.period_date
    AND e.period = c.period
WHERE c.is_ped
  AND c.period = 'night'
  AND e.spec   = 'A'
  AND e.geo    = 'r10k1'
  AND e.kind   = 'dark'
GROUP BY c.borough
ORDER BY night_ped_crashes_during_outage DESC;
