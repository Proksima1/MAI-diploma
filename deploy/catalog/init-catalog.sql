\getenv catalog_password CATALOG_DB_PASSWORD

CREATE ROLE catalog WITH LOGIN NOSUPERUSER PASSWORD :'catalog_password';
ALTER DATABASE catalog OWNER TO catalog;
