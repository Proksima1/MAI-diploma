\set ON_ERROR_STOP on
\getenv openmetadata_password METADATA_DB_PASSWORD

CREATE ROLE openmetadata WITH LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE
    PASSWORD :'openmetadata_password';
CREATE DATABASE openmetadata OWNER openmetadata;
REVOKE CONNECT ON DATABASE openmetadata FROM PUBLIC;
