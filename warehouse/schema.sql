CREATE TABLE IF NOT EXISTS dim_simulator (
    simulator_key SERIAL PRIMARY KEY,
    agent_id VARCHAR(100) UNIQUE NOT NULL,
    sim_id INTEGER,
    display_name VARCHAR(100),
    active BOOLEAN NOT NULL DEFAULT TRUE,
    created_at_utc TIMESTAMPTZ NOT NULL DEFAULT NOW()
);


CREATE TABLE IF NOT EXISTS dim_driver (
    driver_key SERIAL PRIMARY KEY,
    driver_external_id VARCHAR(200),
    driver_name VARCHAR(200),
    created_at_utc TIMESTAMPTZ NOT NULL DEFAULT NOW()
);


CREATE TABLE IF NOT EXISTS dim_track (
    track_key SERIAL PRIMARY KEY,
    track_external_id VARCHAR(200) UNIQUE,
    track_name VARCHAR(200),
    created_at_utc TIMESTAMPTZ NOT NULL DEFAULT NOW()
);


CREATE TABLE IF NOT EXISTS dim_car (
    car_key SERIAL PRIMARY KEY,
    car_external_id VARCHAR(200),
    car_name VARCHAR(200),
    created_at_utc TIMESTAMPTZ NOT NULL DEFAULT NOW()
);


CREATE TABLE IF NOT EXISTS fact_session (
    session_key VARCHAR(100) PRIMARY KEY,

    simulator_key INTEGER REFERENCES dim_simulator(simulator_key),

    source_system VARCHAR(50) NOT NULL,

    acc_session_type INTEGER,

    started_at_utc TIMESTAMPTZ,
    ended_at_utc TIMESTAMPTZ,

    end_reason VARCHAR(100),

    total_laps INTEGER DEFAULT 0,

    created_at_utc TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at_utc TIMESTAMPTZ NOT NULL DEFAULT NOW()
);


CREATE TABLE IF NOT EXISTS fact_lap (
    lap_key BIGSERIAL PRIMARY KEY,

    session_key VARCHAR(100)
        REFERENCES fact_session(session_key),

    lap_number INTEGER NOT NULL,

    lap_time_ms INTEGER,

    best_lap_time_ms INTEGER,

    position INTEGER,

    completed_at_utc TIMESTAMPTZ,

    UNIQUE(session_key, lap_number)
);


CREATE TABLE IF NOT EXISTS fact_data_quality (
    quality_key BIGSERIAL PRIMARY KEY,

    dataset_name VARCHAR(100) NOT NULL,

    run_id VARCHAR(100),

    checked_at_utc TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    total_records INTEGER NOT NULL,

    valid_records INTEGER NOT NULL,

    invalid_records INTEGER NOT NULL,

    quality_rate NUMERIC(6,3)
);


CREATE TABLE IF NOT EXISTS pipeline_run (
    pipeline_run_key BIGSERIAL PRIMARY KEY,

    run_id VARCHAR(100) UNIQUE NOT NULL,

    pipeline_name VARCHAR(100) NOT NULL,

    started_at_utc TIMESTAMPTZ NOT NULL,

    ended_at_utc TIMESTAMPTZ,

    status VARCHAR(30) NOT NULL,

    records_read INTEGER DEFAULT 0,

    records_written INTEGER DEFAULT 0,

    records_rejected INTEGER DEFAULT 0,

    error_message TEXT
);


ALTER TABLE dim_driver
ADD CONSTRAINT uq_dim_driver_external_id
UNIQUE (driver_external_id);

ALTER TABLE dim_car
ADD CONSTRAINT uq_dim_car_external_id
UNIQUE (car_external_id);

CREATE TABLE IF NOT EXISTS fact_result (
    result_key BIGSERIAL PRIMARY KEY,

    result_session_id VARCHAR(100) NOT NULL,

    driver_key INTEGER
        REFERENCES dim_driver(driver_key),

    track_key INTEGER
        REFERENCES dim_track(track_key),

    car_key INTEGER
        REFERENCES dim_car(car_key),

    telemetry_session_key VARCHAR(100)
        REFERENCES fact_session(session_key),

    finishing_position INTEGER,

    race_number INTEGER,

    lap_count INTEGER,

    best_lap_ms INTEGER,

    total_time_ms BIGINT,

    is_wet_session BOOLEAN,

    session_type VARCHAR(20),

    source_filename VARCHAR(255),

    created_at_utc TIMESTAMPTZ
        NOT NULL DEFAULT NOW(),

    UNIQUE(
        result_session_id,
        driver_key,
        car_key
    )
);

CREATE TABLE IF NOT EXISTS result_session (
    result_session_id VARCHAR(100) PRIMARY KEY,

    track_key INTEGER
        REFERENCES dim_track(track_key),

    session_type VARCHAR(20),

    session_index INTEGER,

    race_weekend_index INTEGER,

    server_name VARCHAR(200),

    best_lap_ms INTEGER,

    is_wet_session BOOLEAN,

    entry_count INTEGER,

    lap_count INTEGER,

    source_filename VARCHAR(255),

    captured_at_utc TIMESTAMPTZ,

    telemetry_session_key VARCHAR(100)
        REFERENCES fact_session(session_key),

    created_at_utc TIMESTAMPTZ
        NOT NULL DEFAULT NOW()
);
