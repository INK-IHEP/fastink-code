#!/usr/bin/env python3
"""Explicit additive schema upgrade for administrative key-scope auditing."""
import argparse

from fastink.database.sqla.schema import upgrade_api_key_scope_audits_schema
from fastink.database.sqla.session import get_engine


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--confirm", action="store_true",
        help="confirm creation of api_key_scope_audits in the configured database",
    )
    args = parser.parse_args()
    if not args.confirm:
        parser.error("--confirm is required")
    upgrade_api_key_scope_audits_schema(get_engine())
    print("api_key_scope_audits is ready")


if __name__ == "__main__":
    main()
