CREATE OR REPLACE VIEW public.vw_arrest_analysis AS
SELECT
    COUNT(*) AS total_crimes,
    COUNT(*) FILTER (WHERE arrest = TRUE) AS arrests,
    COUNT(*) FILTER (WHERE arrest = FALSE) AS no_arrests,
    ROUND(
        (COUNT(*) FILTER (WHERE arrest = TRUE))::NUMERIC * 100.0
        / NULLIF(COUNT(*), 0)::NUMERIC,
        2
    ) AS arrest_rate_percentage
FROM public.crimes;


CREATE OR REPLACE VIEW public.vw_crimes_by_district AS
SELECT
    district,
    COUNT(*) AS total_crimes
FROM public.crimes
WHERE district IS NOT NULL
GROUP BY district
ORDER BY COUNT(*) DESC;


CREATE OR REPLACE VIEW public.vw_crimes_by_hour AS
SELECT
    EXTRACT(HOUR FROM crime_time)::INTEGER AS crime_hour,
    COUNT(*) AS total_crimes
FROM public.crimes
WHERE crime_time IS NOT NULL
GROUP BY EXTRACT(HOUR FROM crime_time)::INTEGER
ORDER BY EXTRACT(HOUR FROM crime_time)::INTEGER;


CREATE OR REPLACE VIEW public.vw_crimes_by_type AS
SELECT
    primary_type,
    COUNT(*) AS total_crimes
FROM public.crimes
GROUP BY primary_type
ORDER BY COUNT(*) DESC;


CREATE OR REPLACE VIEW public.vw_domestic_analysis AS
SELECT
    domestic,
    COUNT(*) AS total_crimes,
    ROUND(
        COUNT(*)::NUMERIC * 100.0
        / NULLIF(SUM(COUNT(*)) OVER (), 0::NUMERIC),
        2
    ) AS percentage
FROM public.crimes
GROUP BY domestic
ORDER BY COUNT(*) DESC;