# Verify PostgreSQL money reading under both US dot-decimal (en_US.utf8) and
# European comma-decimal (de_DE.utf8) lc_monetary locales, including NULLs,
# negative sub-unit values (-0,01 €), and large 64-bit amounts with multiple
# thousands separators.
#
# Official postgres:16 images only generate en_US.UTF-8 by default; generate
# de_DE.UTF-8 inside the container when missing so CI always exercises the
# comma-decimal path. Against an external PostgreSQL without de_DE.utf8, skip
# instead of failing the suite.
ensure_de_locale() {
    if db_exec postgres "SET lc_monetary = 'de_DE.utf8';" >/dev/null 2>&1; then
        return 0
    fi
    if [ -n "${E2E_RUNTIME:-}" ] && rt_is_running "$POSTGRES_CONTAINER"; then
        rt exec "$POSTGRES_CONTAINER" sh -c \
            'grep -qx "de_DE.UTF-8 UTF-8" /etc/locale.gen || echo "de_DE.UTF-8 UTF-8" >> /etc/locale.gen; locale-gen' \
            >/dev/null 2>&1 </dev/null || true
        if db_exec postgres "SET lc_monetary = 'de_DE.utf8';" >/dev/null 2>&1; then
            return 0
        fi
    fi
    return 1
}

if ! ensure_de_locale; then
    log "de_DE.utf8 locale is not available in postgres, skipping"
    exit 77
fi

db_exec postgres "
DROP TABLE IF EXISTS e2e_money_src;
CREATE TABLE e2e_money_src
(
    id    int PRIMARY KEY,
    label varchar(32) NOT NULL,
    amt1  money,
    amt2  money
);

INSERT INTO e2e_money_src (id, label, amt1, amt2)
VALUES (1, 'pos', 1234.56::numeric::money, (-1234.56)::numeric::money),
       (2, 'zero', 0.00::numeric::money, 0.00::numeric::money),
       (3, 'sub-neg', (-0.01)::numeric::money, 0.05::numeric::money),
       (4, 'large', 123456789012345.67::numeric::money, (-98765432109876.54)::numeric::money),
       (5, 'nulls', NULL::money, 42.10::numeric::money),
       (6, 'both-null', NULL::money, NULL::money);

DROP TABLE IF EXISTS e2e_money_dst_us;
CREATE TABLE e2e_money_dst_us
(
    id    int PRIMARY KEY,
    label varchar(32) NOT NULL,
    amt1  numeric(20, 2),
    amt2  numeric(20, 2)
);

DROP TABLE IF EXISTS e2e_money_dst_de;
CREATE TABLE e2e_money_dst_de
(
    id    int PRIMARY KEY,
    label varchar(32) NOT NULL,
    amt1  numeric(20, 2),
    amt2  numeric(20, 2)
);

-- Dedicated reader role with lc_monetary=de_DE.utf8 keeps the comma-decimal
-- session setting isolated from the default role and every other E2E case.
DO \$\$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'e2e_money_de') THEN
        CREATE ROLE e2e_money_de LOGIN PASSWORD '${POSTGRES_PASSWORD}';
    END IF;
END
\$\$;
ALTER ROLE e2e_money_de WITH LOGIN PASSWORD '${POSTGRES_PASSWORD}' SET lc_monetary = 'de_DE.utf8';
GRANT USAGE ON SCHEMA public TO e2e_money_de;
GRANT SELECT ON e2e_money_src TO e2e_money_de;"
