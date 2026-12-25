db_exec mysql "
DROP TABLE IF EXISTS e2e_probe_time_first_src;
CREATE TABLE e2e_probe_time_first_src (
    id INT PRIMARY KEY,
    t  TIME(6)
);
INSERT INTO e2e_probe_time_first_src (id, t) VALUES
    (1, '25:00:00.000000'),
    (2, '12:34:56.789123'),
    (3, '00:00:01.000005'),
    (4, NULL);

DROP TABLE IF EXISTS e2e_probe_time_mid_src;
CREATE TABLE e2e_probe_time_mid_src (
    id INT PRIMARY KEY,
    t  TIME(6)
);
INSERT INTO e2e_probe_time_mid_src (id, t) VALUES
    (1, NULL),
    (2, '03:04:05.123456'),
    (3, '25:00:00.000000'),
    (4, '23:59:59.654321');

SET SESSION sql_mode = '';
DROP TABLE IF EXISTS e2e_probe_date_src;
CREATE TABLE e2e_probe_date_src (
    id INT PRIMARY KEY,
    d  DATE
);
INSERT INTO e2e_probe_date_src (id, d) VALUES
    (1, '2020-02-00'),
    (2, '1582-10-10'),
    (3, '1582-10-04'),
    (4, '2024-02-29'),
    (5, NULL);
"

db_exec postgres "
DROP TABLE IF EXISTS e2e_probe_time_first_dst;
CREATE TABLE e2e_probe_time_first_dst (
    id INT PRIMARY KEY,
    t  TIME(6)
);

DROP TABLE IF EXISTS e2e_probe_time_mid_dst;
CREATE TABLE e2e_probe_time_mid_dst (
    id INT PRIMARY KEY,
    t  TIME(6)
);

DROP TABLE IF EXISTS e2e_probe_pg_timetz_src;
CREATE TABLE e2e_probe_pg_timetz_src (
    id       INT PRIMARY KEY,
    t_before TIME(6),
    t_tz     TIMETZ,
    t_after  TIME(6)
);
INSERT INTO e2e_probe_pg_timetz_src (id, t_before, t_tz, t_after) VALUES
    (1, '01:02:03.123456', NULL, '04:05:06.654321'),
    (2, '12:34:56.789123', '08:30:45+00', '23:59:59.000001'),
    (3, '00:00:00.000009', '16:15:10+00', '19:20:21.987654');

DROP TABLE IF EXISTS e2e_probe_pg_timetz_dst;
CREATE TABLE e2e_probe_pg_timetz_dst (
    id       INT PRIMARY KEY,
    t_before TIME(6),
    t_tz     VARCHAR(32),
    t_after  TIME(6)
);

DROP TABLE IF EXISTS e2e_probe_date_dst;
CREATE TABLE e2e_probe_date_dst (
    id INT PRIMARY KEY,
    d  DATE
);
"
