-- Q6. Open dark-lamp complaints: our ranking vs first come, first served
--
-- rank_by_score is where our priority score puts the complaint.
-- rank_by_arrival is where it would be if crews fixed them in the order they came in.
-- These are the same places as the dots on the map.

USE lightsout;

SELECT
    rank_by_score,
    rank_by_arrival,
    round(score, 2) AS score,
    days_open,
    borough,
    intersection_street_1,
    intersection_street_2
FROM out_open_ranked
ORDER BY rank_by_score
LIMIT 25;
