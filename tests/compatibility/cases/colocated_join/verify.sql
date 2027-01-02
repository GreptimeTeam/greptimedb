-- SQLNESS PROTOCOL MYSQL
SET experimental_dist_join = true;

-- SQLNESS PROTOCOL MYSQL
SELECT
    l.l_key,
    l.l_value,
    r.r_label
FROM colocated_left AS l
INNER JOIN colocated_right AS r
    ON l.l_key = r.r_key
ORDER BY l.l_key;
