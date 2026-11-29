WITH dates AS (

    SELECT CAST(d AS DATE) AS date
    FROM generate_series(
    DATE '1900-01-01',
    CURRENT_DATE,
    INTERVAL '1 day'
    ) AS t(d)

)

SELECT
    CAST(strftime(date, '%Y%m%d') AS INTEGER) AS date_id,
    date,
    CAST(year(date) AS INTEGER) AS year,
    CAST(quarter(date) AS INTEGER) AS quarter,
    CAST(month(date) AS INTEGER) AS month,
    dayname(date) AS day_of_week,
    CAST(NULL AS BOOLEAN) AS is_holiday
FROM dates