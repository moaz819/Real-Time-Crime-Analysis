-- 1. Total Number of Crimes
SELECT COUNT(*) AS total_crimes
FROM public.crimes;


-- 2. Top 10 Crime Types
SELECT
    primary_type,
    COUNT(*) AS total_crimes
FROM public.crimes
GROUP BY primary_type
ORDER BY total_crimes DESC
LIMIT 10;


-- 3. Crimes by District
SELECT *
FROM public.vw_crimes_by_district
LIMIT 10;


-- 4. Arrest Analysis
SELECT *
FROM public.vw_arrest_analysis;


-- 5. Domestic Crimes Analysis
SELECT *
FROM public.vw_domestic_analysis;


-- 6. Crimes by Hour
SELECT *
FROM public.vw_crimes_by_hour;


-- 7. Top 10 Domestic Crime Types
SELECT
    primary_type,
    COUNT(*) AS domestic_count
FROM public.crimes
WHERE domestic = TRUE
GROUP BY primary_type
ORDER BY domestic_count DESC
LIMIT 10;


-- 8. Crimes by Weekday
SELECT
    TO_CHAR(crime_time, 'Day') AS weekday,
    EXTRACT(DOW FROM crime_time) AS weekday_number,
    COUNT(*) AS total_crimes
FROM public.crimes
WHERE crime_time IS NOT NULL
GROUP BY weekday, weekday_number
ORDER BY weekday_number;


-- 9. Crimes by Month
SELECT
    TO_CHAR(crime_time, 'YYYY-MM') AS crime_month,
    COUNT(*) AS total_crimes
FROM public.crimes
WHERE crime_time IS NOT NULL
GROUP BY crime_month
ORDER BY crime_month;


-- 10. Top 10 Crime Types by Arrest Rate
SELECT
    primary_type,
    COUNT(*) AS total_crimes,
    COUNT(*) FILTER (WHERE arrest = TRUE) AS arrests,
    ROUND(
        COUNT(*) FILTER (WHERE arrest = TRUE)::NUMERIC * 100
        / NULLIF(COUNT(*), 0),
        2
    ) AS arrest_rate
FROM public.crimes
GROUP BY primary_type
HAVING COUNT(*) >= 1000
ORDER BY arrest_rate DESC
LIMIT 10;


-- 11. Real-Time Analytics Summary
SELECT
    SUM(total_crimes) AS total_crimes,
    SUM(arrests) AS total_arrests,
    SUM(domestic_crimes) AS domestic_crimes
FROM public.crime_streaming_analytics;


-- 12. Real-Time Analytics by Crime Type
SELECT
    primary_type,
    SUM(total_crimes) AS total_crimes,
    SUM(arrests) AS arrests,
    SUM(domestic_crimes) AS domestic_crimes
FROM public.crime_streaming_analytics
GROUP BY primary_type
ORDER BY total_crimes DESC;