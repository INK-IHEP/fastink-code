"""Retain partial HTCondor observations across scheduler history refreshes."""

from sqlalchemy import inspect, text
from sqlalchemy.exc import DBAPIError

from fastink.database.sqla.session import get_engine


def migrate(engine):
    def columns():
        return {column["name"] for column in inspect(engine).get_columns("completed_job_usage")}

    existing = columns()
    for name, datatype in (("fallback_runtime", "DOUBLE"), ("allocated_cpus", "INT")):
        if name in existing:
            continue
        try:
            with engine.begin() as connection:
                connection.execute(text(f"ALTER TABLE completed_job_usage ADD COLUMN {name} {datatype} NULL"))
        except DBAPIError:
            # Another server may have performed the same migration at startup.
            if name not in columns():
                raise


if __name__ == "__main__":
    migrate(get_engine())
