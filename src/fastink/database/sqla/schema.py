"""Explicit additive migration and read-only runtime schema check."""
from sqlalchemy import inspect, text
from sqlalchemy.exc import OperationalError


def upgrade_api_key_template_columns(engine):
    if engine.dialect.name != "mysql" or not inspect(engine).has_table("api_keys"):
        return
    columns = {column["name"] for column in inspect(engine).get_columns("api_keys")}
    additions = (
        ("scope_template", "VARCHAR(64) NULL"),
        ("scope_template_version", "INT NULL"),
    )
    for name, definition in additions:
        if name in columns:
            continue
        try:
            with engine.begin() as connection:
                connection.execute(text(f"ALTER TABLE api_keys ADD COLUMN {name} {definition}"))
        except OperationalError:
            # Another admin process may have completed the same additive upgrade.
            if name not in {column["name"] for column in inspect(engine).get_columns("api_keys")}:
                raise


def validate_api_key_template_schema(engine):
    if engine.dialect.name != "mysql" or not inspect(engine).has_table("api_keys"):
        raise RuntimeError("API key schema is unavailable")
    columns = {column["name"] for column in inspect(engine).get_columns("api_keys")}
    required = {"scope_template", "scope_template_version"}
    if not required.issubset(columns):
        raise RuntimeError("API key template schema upgrade is required")


def upgrade_api_key_scope_audits_schema(engine):
    """Explicitly create only the additive scope-audit table."""
    if engine.dialect.name != "mysql":
        raise RuntimeError("API key scope audit schema requires MySQL")
    from fastink.database.sqla.models import ApiKeyScopeAudits
    ApiKeyScopeAudits.__table__.create(engine, checkfirst=True)


def validate_api_key_scope_audits_schema(engine):
    if engine.dialect.name != "mysql" or not inspect(engine).has_table("api_key_scope_audits"):
        raise RuntimeError("API key scope audit schema upgrade is required")
