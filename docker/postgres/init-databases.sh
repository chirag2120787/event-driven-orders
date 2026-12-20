#!/bin/bash
# Database per service: one Postgres instance for local development, but each service gets its
# own database and role and can only see its own tables.
set -euo pipefail

create_service_database() {
    local name=$1 password=$2
    psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname postgres <<-SQL
        CREATE ROLE ${name} LOGIN PASSWORD '${password}';
        CREATE DATABASE ${name} OWNER ${name};
        REVOKE ALL ON DATABASE ${name} FROM PUBLIC;
SQL
}

create_service_database orders "${ORDERS_DB_PASSWORD}"
create_service_database payments "${PAYMENTS_DB_PASSWORD}"
