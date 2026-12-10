WITH typed AS (
    SELECT NULLIF(trim(product_id), '')              AS product_id,
           NULLIF(trim(name), '')                    AS name,
           NULLIF(trim(category), '')                AS category,
           TRY_CAST(list_price AS DECIMAL(18, 2))    AS list_price,
           list_price                                AS list_price_raw,
           CAST(NULL AS TIMESTAMP)                          AS source_updated_at,
           'UPSERT'                                  AS op,
           source_row
    FROM bronze_products
    WHERE batch_id = :batch_id
)
SELECT *,
       CASE WHEN product_id IS NULL                   THEN 'MISSING_KEY'
            WHEN name IS NULL OR category IS NULL     THEN 'MISSING_FIELD'
            WHEN list_price IS NULL                   THEN 'INVALID_AMOUNT'
            WHEN list_price < 0                       THEN 'NEGATIVE_AMOUNT'
       END AS reason_code
FROM typed;
