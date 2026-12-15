-- Q1. Pedestrian crashes by year, day vs night
--
-- Night has fewer pedestrian crashes than day, but more pedestrian deaths.

USE lightsout;

SELECT
    year(crash_date)  AS yr,
    period,
    count(*)          AS crashes,
    sum(ped_injured)  AS pedestrians_injured,
    sum(ped_killed)   AS pedestrians_killed
FROM gold_crashes
WHERE is_ped
GROUP BY year(crash_date), period
ORDER BY yr, period;
