rm -rf "$E2E_CASE_OUT"
mkdir -p "$E2E_CASE_OUT"

db_exec mysql "
DROP TABLE IF EXISTS e2e_dt_src;
CREATE TABLE e2e_dt_src (
    id INT PRIMARY KEY,
    d  DATE,
    t  TIME(6)
);
INSERT INTO e2e_dt_src (id, d, t) VALUES
    (1, '2024-02-29', '03:04:05.123456'),
    (2, '1582-10-15', '00:00:00.000001'),
    (3, '1582-10-10', '12:30:45.654321'),
    (4, '1582-10-04', '23:59:59.999999'),
    (5, '1500-02-28', '16:45:00.000000'),
    (6, '1000-01-01', '01:02:03.000000'),
    (7, NULL, NULL);
"

db_exec postgres "
DROP TABLE IF EXISTS e2e_dt_dst;
CREATE TABLE e2e_dt_dst (
    id INT PRIMARY KEY,
    d  DATE,
    t  TIME(6)
);
"
