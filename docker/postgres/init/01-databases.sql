-- One database per service, as in the target design, each owned by the app
-- user. Runs once, when the postgres-data volume is empty.
CREATE ROLE poc LOGIN PASSWORD 'poc';
CREATE DATABASE booking OWNER poc;
CREATE DATABASE notifications OWNER poc;
CREATE DATABASE reporting OWNER poc;
