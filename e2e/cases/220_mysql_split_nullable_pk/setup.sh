# Split keys are usually NOT NULL primary keys, but a nullable indexed column is
# allowed too. NULL rows satisfy none of the range predicates, so the reader must
# detect them and add a dedicated IS NULL slice -- and that slice must still honour
# the user's WHERE clause. The seed mixes NULLs with duplicate values at the min/max
# ends and a WHERE clause whose OR would be misgrouped without parentheses.
db_exec mysql "
DROP TABLE IF EXISTS e2e_split_null_src;
CREATE TABLE e2e_split_null_src
(
    id   int         NOT NULL PRIMARY KEY,
    sk   int         NULL,
    note varchar(16) NOT NULL,
    KEY ix_sk (sk)
) ENGINE = InnoDB
  DEFAULT CHARSET = utf8mb4;

DROP TABLE IF EXISTS e2e_split_null_dst_all;
CREATE TABLE e2e_split_null_dst_all LIKE e2e_split_null_src;

DROP TABLE IF EXISTS e2e_split_null_dst_filtered;
CREATE TABLE e2e_split_null_dst_filtered LIKE e2e_split_null_src;

DROP TABLE IF EXISTS e2e_split_null_dst_notnull;
CREATE TABLE e2e_split_null_dst_notnull LIKE e2e_split_null_src;

INSERT INTO e2e_split_null_src (id, sk, note)
VALUES (1, NULL, 'null-excluded'),
       (2, 10, 'excluded'),
       (3, NULL, 'null-via-or'),
       (4, 20, 'excluded'),
       (5, 30, 'excluded'),
       (6, NULL, 'null-1'),
       (7, 40, 'dup-a'),
       (8, 40, 'dup-b'),
       (9, 50, 'mid-50'),
       (10, 100, 'max-100'),
       (11, 10, 'min-10'),
       (12, 60, 'mid-60'),
       (13, NULL, 'null-2'),
       (14, 70, 'dup-max-a'),
       (15, 70, 'dup-max-b'),
       (16, 35, 'odd-35'),
       (17, 25, 'mid-25');"
