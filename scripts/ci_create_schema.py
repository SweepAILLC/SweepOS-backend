#!/usr/bin/env python3
"""
Build the schema on an empty Postgres database for the test suite (CI).

`alembic upgrade head` fails on an empty database at revision 046, so CI builds the schema from
the SQLAlchemy models instead, then runs the services' CREATE TABLE IF NOT EXISTS helpers for the
few tables that have no model. Uses DATABASE_URL. Never point this at a real database.
"""
import importlib
import os
import pkgutil
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import app.models as models_pkg  # noqa: E402

for mod in pkgutil.iter_modules(models_pkg.__path__):
    importlib.import_module(f"app.models.{mod.name}")

from app.db.session import Base, SessionLocal, engine  # noqa: E402

ENSURE_HELPERS = [
    ("app.services.resource_documents", "ensure_resource_documents_table"),
    ("app.services.resource_library", "ensure_resource_library_table"),
    ("app.services.sop_categories", "ensure_sop_categories_table"),
    ("app.services.org_sales_theme_service", "ensure_org_sales_content_themes_table"),
    ("app.services.funnel_simulator", "ensure_funnel_simulator_scenarios_table"),
]

# Production stores these columns as native Postgres enums (created by migrations); the models map
# them as strings, so create_all makes varchar. Match production so tests that cast to the enum
# (e.g. legacy lowercase lifecycle rows) behave the same. Labels as in production, legacy ones included.
NATIVE_ENUMS = [
    ("lifecyclestate", "clients", "lifecycle_state", [
        "COLD_LEAD", "WARM_LEAD", "ACTIVE", "OFFBOARDING", "DEAD", "nurturing", "qualified", "booked",
        "NURTURING", "QUALIFIED", "BOOKED", "cold_lead", "active", "offboarding", "dead", "engaged",
        "no_show", "ENGAGED", "NO_SHOW", "no_close", "NO_CLOSE",
    ]),
    ("userrole", "users", "role", ["OWNER", "ADMIN", "member"]),
    ("treasurytransactionstatus", "stripe_treasury_transactions", "status", ["open", "posted", "void"]),
]

# Native enums create_all does make, but with the Python member names (UPPERCASE) as labels;
# the migrations created them with the lowercase values, which production rows and queries use.
ENUM_VALUE_LABELS = [
    ("auditeventtype", "app.models.audit_log", "AuditEventType"),
]


def main() -> None:
    from sqlalchemy import text

    Base.metadata.create_all(engine)
    db = SessionLocal()
    try:
        for module, name in ENSURE_HELPERS:
            getattr(importlib.import_module(module), name)(db)
        for type_name, table, column, labels in NATIVE_ENUMS:
            exists = db.execute(text("SELECT 1 FROM pg_type WHERE typname = :t"), {"t": type_name}).first()
            if not exists:
                quoted = ", ".join("'" + label + "'" for label in labels)
                db.execute(text(f"CREATE TYPE {type_name} AS ENUM ({quoted})"))
                db.execute(text(f"ALTER TABLE {table} ALTER COLUMN {column} DROP DEFAULT"))
                db.execute(text(
                    f"ALTER TABLE {table} ALTER COLUMN {column} TYPE {type_name} USING {column}::{type_name}"
                ))
        for type_name, module, enum_name in ENUM_VALUE_LABELS:
            for member in getattr(importlib.import_module(module), enum_name):
                db.execute(text(f"ALTER TYPE {type_name} ADD VALUE IF NOT EXISTS '{member.value}'"))
        db.commit()
    finally:
        db.close()
    print(f"schema ready: {len(Base.metadata.tables)} model tables + {len(ENSURE_HELPERS)} helper tables")


if __name__ == "__main__":
    main()
