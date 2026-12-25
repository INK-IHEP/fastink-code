"""Explicit administrative additive upgrade for API key template metadata."""
import argparse

from sqlalchemy import create_engine

from fastink.common.config import get_config
from fastink.database.sqla.schema import upgrade_api_key_template_columns


def upgrade():
    config = get_config("database")
    url = (
        f"mysql+pymysql://{config['user']}:{config['password']}"
        f"@{config['host']}:{config['port']}/{config['dbname']}"
    )
    engine = create_engine(url)
    try:
        upgrade_api_key_template_columns(engine)
    finally:
        engine.dispose()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--confirm", action="store_true",
        help="confirm adding API key template metadata to the configured database",
    )
    args = parser.parse_args()
    if not args.confirm:
        parser.error("--confirm is required")
    upgrade()


if __name__ == "__main__":
    main()
