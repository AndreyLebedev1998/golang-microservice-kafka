-- +goose Up
CREATE TABLE test_db (
    id SERIAL PRIMARY KEY,
    name text
);

-- +goose Down
DROP TABLE IF EXISTS test_db;
