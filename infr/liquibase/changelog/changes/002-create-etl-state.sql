--changeset admin:4
CREATE TABLE IF NOT EXISTS raw.etl_state (
    mart_name                  VARCHAR(255) PRIMARY KEY,
    version_id                 BIGINT,
    updated_at                 TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);