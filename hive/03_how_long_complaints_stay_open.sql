-- Q3. How long do dark-lamp complaints stay open?
--
-- A lot of them close before they were even created, or within a day.
-- That's why we don't trust closed_date on its own and use two outage windows.
-- The number in front of each bucket is only there to sort them.

USE lightsout;

SELECT
    CASE
        WHEN interval_quality = 'negative' THEN '0 closed before created'
        WHEN interval_quality = 'open'     THEN '9 still open'
        WHEN duration_days < 1             THEN '1 under 1 day'
        WHEN duration_days < 7             THEN '2 1-7 days'
        WHEN duration_days < 30            THEN '3 7-30 days'
        WHEN duration_days < 90            THEN '4 30-90 days'
        ELSE                                    '5 90 days or more'
    END       AS bucket,
    count(*)  AS complaints
FROM gold_complaints
WHERE kind = 'dark'
GROUP BY 1
ORDER BY 1;
