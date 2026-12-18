
CREATE SCHEMA IF NOT EXISTS staging;

CREATE TABLE IF NOT EXISTS staging.chicago_crimes_stg (
    id BIGINT PRIMARY KEY,
    case_number VARCHAR(20),
    crime_date TIMESTAMP,
    block VARCHAR(100),
    iucr VARCHAR(10),
    primary_type VARCHAR(100),
    description VARCHAR(255),
    location_description VARCHAR(255),
    arrest BOOLEAN,
    domestic BOOLEAN,
    beat VARCHAR(10),
    district VARCHAR(10),
    ward INTEGER,
    community_area INTEGER,
    fbi_code VARCHAR(10),
    x_coordinate INTEGER,
    y_coordinate INTEGER,
    crime_year SMALLINT,
    updated_on TIMESTAMP,
    latitude NUMERIC(12,9),
    longitude NUMERIC(12,9),
    location VARCHAR(100)
);


=====================================



-- DROP PROCEDURE staging.publish_chicago_crimes();

CREATE OR REPLACE PROCEDURE staging.publish_chicago_crimes()
 LANGUAGE plpgsql
AS $procedure$
BEGIN

    INSERT INTO public.chicago_crimes (
        id,
        case_number,
        crime_date,
        block,
        iucr,
        primary_type,
        description,
        location_description,
        arrest,
        domestic,
        beat,
        district,
        ward,
        community_area,
        fbi_code,
        x_coordinate,
        y_coordinate,
        crime_year,
        updated_on,
        latitude,
        longitude,
        location,
        synced_at,
        modified_at
    )
    SELECT
        id,
        case_number,
        crime_date,
        block,
        iucr,
        primary_type,
        description,
        location_description,
        arrest,
        domestic,
        beat,
        district,
        ward,
        community_area,
        fbi_code,
        x_coordinate,
        y_coordinate,
        crime_year,
        updated_on,
        latitude,
        longitude,
        location,
        CURRENT_TIMESTAMP,
        NULL
    FROM staging.chicago_crimes_stg

    ON CONFLICT (id)
    DO UPDATE SET
        case_number = EXCLUDED.case_number,
        crime_date = EXCLUDED.crime_date,
        block = EXCLUDED.block,
        iucr = EXCLUDED.iucr,
        primary_type = EXCLUDED.primary_type,
        description = EXCLUDED.description,
        location_description = EXCLUDED.location_description,
        arrest = EXCLUDED.arrest,
        domestic = EXCLUDED.domestic,
        beat = EXCLUDED.beat,
        district = EXCLUDED.district,
        ward = EXCLUDED.ward,
        community_area = EXCLUDED.community_area,
        fbi_code = EXCLUDED.fbi_code,
        x_coordinate = EXCLUDED.x_coordinate,
        y_coordinate = EXCLUDED.y_coordinate,
        crime_year = EXCLUDED.crime_year,
        updated_on = EXCLUDED.updated_on,
        latitude = EXCLUDED.latitude,
        longitude = EXCLUDED.longitude,
        location = EXCLUDED.location,
        modified_at = CURRENT_TIMESTAMP;

    UPDATE staging.watermarks
    SET
        last_id = GREATEST(
            last_id,
            COALESCE(
                (SELECT MAX(id) FROM staging.chicago_crimes_stg),
                last_id
            )
        ),
        updated_at = CURRENT_TIMESTAMP
    WHERE pipeline_name = 'chicago_crimes';

END;
$procedure$
;