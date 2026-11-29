CREATE TABLE IF NOT EXISTS public.crimes (
    id BIGINT,
    case_number VARCHAR(50),
    crime_time TIMESTAMP,
    primary_type VARCHAR(100),
    description TEXT,
    location_description VARCHAR(255),
    arrest BOOLEAN,
    domestic BOOLEAN,
    district VARCHAR(10),
    ward VARCHAR(10),
    community_area VARCHAR(10),
    latitude DOUBLE PRECISION,
    longitude DOUBLE PRECISION,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS public.crime_streaming_analytics (
    batch_id BIGINT,
    primary_type VARCHAR(100),
    total_crimes BIGINT,
    arrests BIGINT,
    domestic_crimes BIGINT,
    processed_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (batch_id, primary_type)
);

CREATE INDEX IF NOT EXISTS idx_crimes_case_number
ON public.crimes(case_number);

CREATE INDEX IF NOT EXISTS idx_crimes_primary_type
ON public.crimes(primary_type);

CREATE INDEX IF NOT EXISTS idx_crimes_district
ON public.crimes(district);

CREATE INDEX IF NOT EXISTS idx_crimes_crime_time
ON public.crimes(crime_time);