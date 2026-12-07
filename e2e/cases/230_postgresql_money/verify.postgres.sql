SELECT row_text
FROM (
    SELECT 1 AS ord,
           id,
           concat_ws('|',
                     'us',
                     id::text,
                     '[' || label || ']',
                     coalesce(amt1::text, '<null>'),
                     coalesce(amt2::text, '<null>')) AS row_text
    FROM e2e_money_dst_us
    UNION ALL
    SELECT 2 AS ord,
           id,
           concat_ws('|',
                     'de',
                     id::text,
                     '[' || label || ']',
                     coalesce(amt1::text, '<null>'),
                     coalesce(amt2::text, '<null>')) AS row_text
    FROM e2e_money_dst_de
) t
ORDER BY ord, id;
