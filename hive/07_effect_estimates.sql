-- Q7. Does an open streetlight complaint raise night crash risk?
--
-- One row per version of the analysis (stage 5 of the pipeline).
-- ratio = night rate ratio / day rate ratio, with its 95% interval (lo, hi).
-- 1.0 means no effect. The main estimate is 0.96 and every version is close to 1.

USE lightsout;

SELECT
    label,
    round(rr_night, 3) AS rr_night,
    round(rr_day, 3)   AS rr_day,
    round(ratio, 3)    AS ratio,
    round(ratio_lo, 3) AS lo,
    round(ratio_hi, 3) AS hi,
    night_crashes_outage
FROM out_effects;
