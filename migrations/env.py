"""Run registry migrations with the platform engine configuration."""

from alembic import context

from discovery.db import create_discovery_engine
from discovery.db.schema import metadata


def run_migrations() -> None:
    engine = create_discovery_engine()
    try:
        if context.is_offline_mode():
            context.configure(
                dialect_name=engine.dialect.name,
                target_metadata=metadata,
                literal_binds=True,
            )
            with context.begin_transaction():
                context.run_migrations()
        else:
            with engine.connect() as connection:
                context.configure(connection=connection, target_metadata=metadata)
                with context.begin_transaction():
                    context.run_migrations()
    finally:
        engine.dispose()


run_migrations()
