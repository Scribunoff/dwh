--liquibase formatted sql

--changeset nikita:1
CREATE TABLE IF NOT EXISTS raw.customers (
    customer_id BIGINT PRIMARY KEY,
    email VARCHAR(255),
    updated_at TIMESTAMP,
    version_id BIGINT NOT NULL,
    deleted_flg BOOLEAN DEFAULT FALSE
);

--changeset nikita:2
CREATE TABLE IF NOT EXISTS raw.transactions (
    transaction_id BIGINT PRIMARY KEY,
    customer_id BIGINT,
    amount DECIMAL(10,2),
    processed_dttm TIMESTAMP NOT NULL
);