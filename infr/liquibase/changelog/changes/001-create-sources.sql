CREATE SCHEMA IF NOT EXISTS raw;

--changeset admin:src-a
CREATE TABLE IF NOT EXISTS raw.a (
    pk          TEXT        NOT NULL,
    bk_fct      TEXT,
    bk_d        TEXT,
    bk_rest     TEXT,
    valid_from  TIMESTAMP   NOT NULL,
    valid_to    TIMESTAMP   NOT NULL,
    deleted_flg BOOLEAN     NOT NULL DEFAULT FALSE,
    version_id  BIGINT      NOT NULL
);

--changeset admin:src-003
CREATE TABLE IF NOT EXISTS raw.a_fact (
    pk          TEXT        NOT NULL,
    bk_rest     TEXT,
    processed_dttm    TIMESTAMP   NOT NULL,
    deleted_flg BOOLEAN     NOT NULL DEFAULT FALSE,
    version_id  BIGINT      NOT NULL
);

--changeset admin:src-b
CREATE TABLE IF NOT EXISTS raw.b (
    pk          TEXT        NOT NULL,
    bk_c        TEXT,
    bk_rest     TEXT,
    valid_from  TIMESTAMP   NOT NULL,
    valid_to    TIMESTAMP   NOT NULL,
    deleted_flg BOOLEAN     NOT NULL DEFAULT FALSE,
    version_id  BIGINT      NOT NULL
);

--changeset admin:src-c
CREATE TABLE IF NOT EXISTS raw.c (
    pk          TEXT        NOT NULL,
    bk_rest     TEXT,
    valid_from  TIMESTAMP   NOT NULL,
    valid_to    TIMESTAMP   NOT NULL,
    deleted_flg BOOLEAN     NOT NULL DEFAULT FALSE,
    version_id  BIGINT      NOT NULL
);

--changeset admin:src-d
CREATE TABLE IF NOT EXISTS raw.d (
    pk          TEXT        NOT NULL,
    bk_rest     TEXT,
    valid_from  TIMESTAMP   NOT NULL,
    valid_to    TIMESTAMP   NOT NULL,
    deleted_flg BOOLEAN     NOT NULL DEFAULT FALSE,
    version_id  BIGINT      NOT NULL
);
