"""Explicit old-schema upgrade tested only in authz_template_test."""
import hashlib
import uuid
from datetime import datetime, timedelta

import pytest
from sqlalchemy import create_engine, inspect
from sqlalchemy.orm import Session

from fastink.auth import common
from fastink.common.config import get_config
from fastink.database.sqla import models
from fastink.database.sqla.schema import validate_api_key_template_schema
from fastink.database.sqla import session as sqla_session
from tools import upgrade_api_key_template_schema
from tools.upgrade_api_key_template_schema import upgrade


def _template_test_engine():
    config = get_config("database")
    if config["dbname"] != "authz_template_test":
        pytest.skip("requires the isolated authz_template_test schema")
    return create_engine(
        f"mysql+pymysql://{config['user']}:{config['password']}"
        f"@{config['host']}:{config['port']}/{config['dbname']}"
    )


def test_template_upgrade_requires_confirmation(monkeypatch, capsys):
    monkeypatch.setattr("sys.argv", ["upgrade_api_key_template_schema.py"])
    monkeypatch.setattr(upgrade_api_key_template_schema, "upgrade",
                        lambda: pytest.fail("upgrade ran without confirmation"))
    with pytest.raises(SystemExit) as error:
        upgrade_api_key_template_schema.main()
    assert error.value.code == 2
    assert "--confirm is required" in capsys.readouterr().err


def test_explicit_upgrade_is_read_only_at_runtime_and_preserves_old_key_listing():
    engine = _template_test_engine()
    try:
        models.BASE.metadata.create_all(engine)
        username = f"old_schema_{uuid.uuid4().hex}"
        user_id = uuid.uuid4()
        token = "ink_user_" + uuid.uuid4().hex * 2
        expires = datetime.utcnow() + timedelta(days=5)
        with Session(engine) as session, session.begin():
            session.add(models.Users(id=user_id, username=username, uid=None))
            session.flush()
            session.add(models.ApiKeys(
                user_id=user_id,
                digest=hashlib.sha256(token.encode()).hexdigest(),
                name="legacy", scopes=["jobs:read"], expires_at=expires,
                scope_template=None, scope_template_version=None,
            ))
        with engine.begin() as connection:
            connection.exec_driver_sql(
                "ALTER TABLE api_keys DROP COLUMN scope_template, "
                "DROP COLUMN scope_template_version"
            )

        before = {column["name"] for column in inspect(engine).get_columns("api_keys")}
        with pytest.raises(RuntimeError, match="upgrade is required"):
            validate_api_key_template_schema(engine)
        assert before == {column["name"] for column in inspect(engine).get_columns("api_keys")}
        with pytest.raises(RuntimeError, match="upgrade is required"):
            sqla_session.get_engine()
        assert sqla_session._ENGINE is None and sqla_session._SESSION is None

        upgrade()
        upgrade()
        validate_api_key_template_schema(engine)
    finally:
        engine.dispose()

    # Normal engine initialization now validates only; existing keys remain usable/listable.
    sqla_session.get_engine()
    user = common.get_user(username=username)
    listed = common.list_user_api_keys(str(user["id"]))
    assert len(listed) == 1 and listed[0]["name"] == "legacy"
    looked_up = common.get_user_api_key_by_digest(hashlib.sha256(token.encode()).hexdigest())
    assert looked_up["scopes"] == ["jobs:read"]
    assert looked_up["expires_at"] == expires.replace(microsecond=0)
