"""Minimal config shim. Set DB_URL to a SQLAlchemy URL (Postgres recommended)."""
import os
DB_URL = os.environ["DB_URL"]
