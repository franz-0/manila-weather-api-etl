from pathlib import Path
from sqlalchemy import text

from utils.logger import get_logger
from load_to_database import get_engine, create_tables

logger = get_logger(__name__)

# The gold layer is defined in plain SQL, in its own file. You can edit it and test it in
# psql / DBeaver without touching Python.
SQL_FILE = Path(__file__).resolve().parent / "data" / "gold" / "gold.sql"

# The views that expected to exist after the build (used for a quick sanity check).
GOLD_VIEWS = [
    "gold.daily_summary",
    "gold.ingestion_quality",
    "gold.value_changes",
    "gold.run_history",
]


def build_gold(engine):

    """Create (or re-create) the gold views from sql/gold.sql."""

    logger.info(f"Gold phase started: Running '{SQL_FILE.name}'.")
    gold_sql = SQL_FILE.read_text(encoding="utf-8")

    try:
        # One transaction: if any statement fails, the existing gold views stay as they were.
        with engine.begin() as conn:
            conn.execute(text(gold_sql))
    except Exception as e:
        logger.error(f"Error building the gold layer: {e}")
        raise

    # Sanity check: every view must exist and be readable. (Table names are our own constants.)
    with engine.connect() as conn:
        for view in GOLD_VIEWS:
            row_count = conn.execute(text(f"SELECT COUNT(*) FROM {view}")).scalar()
            logger.info(f"{view}: {row_count} row(s).")

    logger.info("Gold phase completed: Gold layer is ready.")


if __name__ == "__main__":
    # Rebuild the gold layer on its own, without extracting or loading anything.
    engine = get_engine()
    create_tables(engine)  # the gold views read weather_changes and load_runs, so they must exist
    build_gold(engine)