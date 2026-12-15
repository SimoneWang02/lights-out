-- Q2. Pedestrian crashes per 1,000 hours of darkness vs daylight, by month
--
-- Days and nights change length over the year, so we divide by the hours.
-- In winter the evening rush happens after sunset and the night rate goes up.

USE lightsout;

SELECT
    c.mon,
    c.period,
    c.crashes,
    p.hours,
    round(c.crashes / p.hours * 1000, 2) AS crashes_per_1000_hours
FROM (
    SELECT month(period_date) AS mon, period, count(*) AS crashes
    FROM gold_crashes
    WHERE is_ped
    GROUP BY month(period_date), period
) c
JOIN (
    SELECT month(`date`) AS mon, period, sum(hours) AS hours
    FROM gold_periods
    GROUP BY month(`date`), period
) p
    ON c.mon = p.mon AND c.period = p.period
ORDER BY c.mon, c.period;
