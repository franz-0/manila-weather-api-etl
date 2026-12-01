import pandas as pd
from datetime import datetime, timezone
import uuid
from pathlib import Path

from utils.logger import get_logger

logger = get_logger(__name__)

# Define the directory where the parquet files will be saved
output_dir = Path("__file__").resolve().parent / "data"/ "silver"

# Create the directory if it doesn't exist
if not output_dir.exists():
    output_dir.mkdir(parents=True, exist_ok=True)

# Define the columns you really need in the database.
# To keep another field from the API: add it to the list here and to the table in load_to_database.py.
DAILY_COLUMNS = ["datetime", "tempmax", "tempmin", "temp", "precip", "humidity"]
HOURLY_COLUMNS = ["datetime", "temp", "humidity", "precip"]

def transform_weather_data(data):

    """Transform the weather data into structured DataFrames for daily and hourly data."""

    logger.info("Transform phase started: Transforming weather data.")
    # Check if data if there is data before proceeding (covers both None and an empty list).
    if not data:
        logger.warning("No data to transform.")
        return None, None

    # Daily data: keep only the importantcolumns ('hours' and the rest are left out).
    df_daily = pd.DataFrame(data)[DAILY_COLUMNS]

    # Hourly data: flattens the hours of all days (not only the first one) 
    # and include each day's 'datetime' as metadata.
    df_hours = pd.json_normalize(
        data,
        record_path=["hours"],
        meta=["datetime"],
        meta_prefix="day_",
    )
    # Keep only the important columns. 'datetime' is the time of day, e.g. "13:00:00".
    df_hours = df_hours[["day_datetime"] + HOURLY_COLUMNS]
    
    # Standardize column names to lowercase  and add prefix for consistency.
    df_daily = df_daily.rename(columns=str.lower).add_prefix("day_")
    df_hours = df_hours.rename(columns=str.lower).add_prefix("hour_")

    # Temporal casting: Convert 'datetime' columns to datetime objects for easier manipulation.
    # hour_ts = date + time of the day (e.g 2026-11-30 13:00:00). 
    # It is the unique key of the hourly table.
    print(df_hours.columns.tolist())
    df_hours["hour_ts"] = pd.to_datetime(df_hours["hour_day_datetime"] + " " + df_hours["hour_datetime"])
    df_hours["hour_day_datetime"] = pd.to_datetime(df_hours["hour_day_datetime"])
    df_hours = df_hours.drop(columns=["hour_datetime"]) # hour_ts already contains the time
    df_daily["day_datetime"] = pd.to_datetime(df_daily["day_datetime"])

    # Numerical casting: Ensure numerical columns are of appropriate types for calculations.
    numerical_columns_daily = ["day_tempmax", "day_tempmin", "day_precip", "day_temp", "day_humidity"]
    numerical_columns_hours = ["hour_temp", "hour_humidity", "hour_precip"]

    for col in numerical_columns_daily:
        df_daily[col] = pd.to_numeric(df_daily[col], errors="coerce")

    for col in numerical_columns_hours:
        df_hours[col] = pd.to_numeric(df_hours[col], errors="coerce")

    # Values that could not be converted became NaN: log them so they don't go unnoticed.
    for value_name, df, cols in [("daily", df_daily, numerical_columns_daily), ("hourly", df_hours, numerical_columns_hours)]:
        nulls = df[cols].isna().sum()
        if nulls.any():
            logger.warning("Null values in {value_name} data: {nulls[nulls > 0].to_dict()}")

    # Add one identifier per run, shared by both DataFrames, to know which run touched a row.
    # Columns starting with "_" are metadata: the loader ignores them when checking if a row changed.
    batch_id = str(uuid.uuid4())
    df_daily["_batch_id"] = batch_id
    df_hours["_batch_id"] = batch_id

    # Capture the current timestamp to record when the transformation occurred.
    current_timestamp = datetime.now(timezone.utc)
    df_daily["_transformed_at"] = current_timestamp
    df_hours["_transformed_at"] = current_timestamp

    # Save the transformed DataFrames to parquet files for efficient storage and retrieval.
    # These files hold the latest extract window only (they are overwritten on each run)
    try:
        df_daily.to_parquet(output_dir / "transformed_daily.parquet", index=False)
        logger.info("Transformed daily data saved to 'transformed_daily.parquet'.")
    except Exception as e:
        logger.error(f"Error saving transformed daily data: {e}")
        raise #ValueError(f"Error saving transformed daily data: {e}")

    try:
        df_hours.to_parquet(output_dir / "transformed_hours.parquet", index=False)
        logger.info("Transformed hourly data saved to 'transformed_hours.parquet'.")
    except Exception as e:
        logger.error(f"Error saving transformed hourly data: {e}")
        raise #ValueError(f"Error saving transformed hourly data: {e}")

    logger.info(f"Transformed daily data shape: {df_daily.shape}")
    logger.info(f"Transformed hourly data shape: {df_hours.shape}")
    logger.info("Transform phase completed: Weather data transformation successful.")
    return df_daily, df_hours

#transformed_daily, transformed_hours = transform_weather_data()

