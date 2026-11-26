-- Runs once, only when the data volume is first initialized.
-- Creates a separate database for integration tests so test runs never touch
-- development data. Keep the name in sync with TEST_DATABASE_URL.
CREATE DATABASE submission_api_test;
