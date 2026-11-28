#!/usr/bin/env bash

initialize_discovery_registry() {
    if ! PGPASSWORD="$POSTGRES_PASSWORD" \
        PGOPTIONS="-c log_min_messages=panic -c log_min_error_statement=panic -c log_statement=none" \
        psql --no-psqlrc --no-password \
        --username="$POSTGRES_USER" --dbname=postgres --set=ON_ERROR_STOP=1 \
        >/dev/null 2>&1 <<'SQL'
\getenv discovery_password DISCOVERY_DB_PASSWORD
CREATE ROLE discovery WITH LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION
    PASSWORD :'discovery_password';
CREATE DATABASE discovery OWNER discovery;
REVOKE CONNECT ON DATABASE postgres, template0, template1, discovery FROM PUBLIC;
SQL
    then
        echo "Discovery PostgreSQL initialization failed while creating the role or database." >&2
        return 1
    fi
}

initialize_discovery_registry
