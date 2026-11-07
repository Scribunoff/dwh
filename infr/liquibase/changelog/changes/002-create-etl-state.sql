--changeset admin:4
CREATE TABLE IF NOT EXISTS raw.etl_state (
    mart_name                  VARCHAR(255) PRIMARY KEY,
    last_successful_version_id BIGINT,
    updated_at                 TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);