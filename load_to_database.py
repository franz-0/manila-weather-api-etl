import os
import pandas as pd
from dotenv import load_dotenv
from pathlib import Path

load_dotenv()

from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL
from utils.logger import get_logger

logger = get_logger(__name__)

# Define the directory where the parquet files are imported from
source_dir = Path(__file__).resolve().parent / "data" / "silver"

# The column(s) that identify a row. A new run can then find the "same" row and update it
# instead of inserting a duplicate.
DAILY_KEYS = ["day_datetime"]
HOURLY_KEYS = ["hour_ts"]

# Tables are created once (IF NOT EXISTS) with a PRIMARY KEY, instead of being
# dropped and re-created by pandas on every run.
#   daily_weather / hourly_weather : the data itself
#   weather_changes : one row for every numeric value the API revised (old value -> new value)
#   load_runs       : one row per table per load (how many rows were new / updated / unchanged)
CREATE_TABLES_SQL = """
CREATE TABLE IF NOT EXISTS daily_weather (
    day_datetime     date PRIMARY KEY,
    day_tempmax      double precision,
    day_tempmin      double precision,
    day_temp         double precision,
    day_precip       double precision,
    day_humidity     double precision,
    _batch_id        text,
    _transformed_at  timestamptz
);

CREATE TABLE IF NOT EXISTS hourly_weather (
    hour_ts            timestamp PRIMARY KEY,
    hour_day_datetime  date,
    hour_temp          double precision,
    hour_humidity      double precision,
    hour_precip        double precision,
    _batch_id          text,
    _transformed_at    timestamptz
);

CREATE TABLE IF NOT EXISTS weather_changes (
    changed_at   timestamptz      NOT NULL,
    batch_id     text             NOT NULL,
    table_name   text             NOT NULL,
    row_key      text             NOT NULL,
    column_name  text             NOT NULL,
    old_value    double precision,
    new_value    double precision
);

CREATE TABLE IF NOT EXISTS load_runs (
    run_at          timestamptz  NOT NULL,
    batch_id        text         NOT NULL,
    table_name      text         NOT NULL,
    rows_in_batch   integer      NOT NULL,
    rows_inserted   integer      NOT NULL,
    rows_updated    integer      NOT NULL,
    rows_unchanged  integer      NOT NULL
);
"""


def get_engine():
    """Create the database engine once; URL.create handles special characters in the password."""
    DB_URI = URL.create(
        drivername="postgresql+psycopg2",
        username=os.getenv("DB_USER"),
        password=os.getenv("DB_PASSWORD"),
        host=os.getenv("DB_HOST"),
        port=int(os.getenv("DB_PORT", "5432")),
        database=os.getenv("DB_NAME"),
    )
    return create_engine(DB_URI)


def create_tables(engine):
    """Create the tables if they don't exist yet."""
    with engine.begin() as conn:
        conn.execute(text(CREATE_TABLES_SQL))


def get_last_loaded_date(engine, table_name, date_column):
    """Return the latest date already in the table (None if the table is empty)."""
    with engine.connect() as conn:
        return conn.execute(text(f"SELECT MAX({date_column}) FROM {table_name}")).scalar()


def build_tracking_sql(table_name, staging_table, key_columns, tracked_columns):
    """Build the SQL that records what is about to change. It must run BEFORE the upsert,
    because afterwards the table already holds the new values.

    Returns (count_new_sql, change_sqls):
      count_new_sql - counts the staged rows that do not exist in the table yet
      change_sqls   - one INSERT per tracked column, writing old vs new value into weather_changes
    """
    join = " AND ".join(f"t.{k} = s.{k}" for k in key_columns)
    row_key = " || '|' || ".join(f"CAST(t.{k} AS text)" for k in key_columns)

    count_new_sql = (
        f"SELECT COUNT(*) FROM {staging_table} s "
        f"LEFT JOIN {table_name} t ON {join} "
        f"WHERE t.{key_columns[0]} IS NULL"
    )

    change_sqls = [
        f"""
        INSERT INTO weather_changes
            (changed_at, batch_id, table_name, row_key, column_name, old_value, new_value)
        SELECT s._transformed_at, s._batch_id, '{table_name}', {row_key}, '{column}', t.{column}, s.{column}
        FROM {staging_table} s
        JOIN {table_name} t ON {join}
        WHERE t.{column} IS DISTINCT FROM s.{column}
        """
        for column in tracked_columns
    ]
    return count_new_sql, change_sqls


def load_data(engine, dataframe, table_name, key_columns):
    """Upsert the DataFrame into the table.

    New rows are inserted, rows whose values changed are updated, unchanged rows are skipped.
    Every revised numeric value is also written to weather_changes, and the run is summarized
    in load_runs. (table_name and column names come from our own code, never from user input.)
    """
    if dataframe is None or dataframe.empty:
        logger.warning(f"No rows to load into '{table_name}'.")
        return 0

    logger.info(f"Load phase started: Loading data into the '{table_name}' table in the database.")
    logger.info(f"Rows to load: {len(dataframe)}")

    # Two rows with the same key in one batch would make the upsert fail, so keep the last one.
    duplicates = dataframe.duplicated(subset=key_columns).sum()
    if duplicates:
        logger.warning(f"{duplicates} duplicate key(s) in the batch for '{table_name}'; keeping the last one.")
        dataframe = dataframe.drop_duplicates(subset=key_columns, keep="last")

    columns = list(dataframe.columns)
    # Columns compared to decide if a row changed: not the keys and not the _metadata columns.
    value_columns = [c for c in columns if c not in key_columns and not c.startswith("_")]
    update_columns = [c for c in columns if c not in key_columns]
    # Only numeric values are tracked in weather_changes (dates are derived from the key).
    tracked_columns = [c for c in value_columns if pd.api.types.is_numeric_dtype(dataframe[c])]

    staging_table = f"staging_{table_name}"
    col_list = ", ".join(columns)
    key_list = ", ".join(key_columns)
    set_clause = ", ".join(f"{c} = EXCLUDED.{c}" for c in update_columns)
    old_values = ", ".join(f"{table_name}.{c}" for c in value_columns)
    new_values = ", ".join(f"EXCLUDED.{c}" for c in value_columns)

    # EXCLUDED = the new row it tried to insert. The WHERE makes the update happen only
    # when at least one value is different, so unchanged rows keep their old _batch_id.
    upsert_sql = f"""
        INSERT INTO {table_name} ({col_list})
        SELECT {col_list} FROM {staging_table}
        ON CONFLICT ({key_list}) DO UPDATE SET {set_clause}
        WHERE ({old_values}) IS DISTINCT FROM ({new_values})
    """

    count_new_sql, change_sqls = build_tracking_sql(table_name, staging_table, key_columns, tracked_columns)

    run_sql = """
        INSERT INTO load_runs
            (run_at, batch_id, table_name, rows_in_batch, rows_inserted, rows_updated, rows_unchanged)
        VALUES (:run_at, :batch_id, :table_name, :rows_in_batch, :rows_inserted, :rows_updated, :rows_unchanged)
    """

    try:
        # One transaction: if anything fails, nothing is changed in the real tables.
        with engine.begin() as conn:
            # 1. Copy the new window into a temporary staging table.
            dataframe.to_sql(name=staging_table, con=conn, if_exists="replace", index=False)
            # 2. Record what is new and what is about to be revised (the table still has the old values).
            inserted = conn.execute(text(count_new_sql)).scalar()
            for change_sql in change_sqls:
                conn.execute(text(change_sql))
            # 3. Merge staging into the real table.
            changed = conn.execute(text(upsert_sql)).rowcount  # inserted + updated rows
            updated = changed - inserted
            unchanged = len(dataframe) - changed
            # 4. Log this load, then clean up.
            conn.execute(text(run_sql), {
                "run_at": dataframe["_transformed_at"].iloc[0].to_pydatetime(),
                "batch_id": str(dataframe["_batch_id"].iloc[0]),
                "table_name": table_name,
                "rows_in_batch": len(dataframe),
                "rows_inserted": int(inserted),
                "rows_updated": int(updated),
                "rows_unchanged": int(unchanged),
            })
            conn.execute(text(f"DROP TABLE {staging_table}"))
    except Exception as e:
        # Log any exceptions that occur during the loading process, then re-raise the original error.
        logger.error(f"Error loading data into {table_name}: {e}")
        raise

    logger.info(f"{table_name}: {inserted} inserted, {updated} updated, {unchanged} unchanged.")
    logger.info("Load phase completed: Data loading successful.")
    return changed


if __name__ == "__main__":
    # Re-load the latest silver files without calling the API again.
    engine = get_engine()
    create_tables(engine)
    load_data(engine, pd.read_parquet(source_dir / "transformed_daily.parquet"), "daily_weather", DAILY_KEYS)
    load_data(engine, pd.read_parquet(source_dir / "transformed_hours.parquet"), "hourly_weather", HOURLY_KEYS)