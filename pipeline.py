from datetime import date, timedelta

from utils.logger import get_logger
from extract_json import fetch_weather_data, URL, PARAMS
from transform_data import transform_weather_data
from load_to_database import (
    get_engine, create_tables, get_last_loaded_date, load_data, DAILY_KEYS, HOURLY_KEYS
)
from build_gold import build_gold

logger = get_logger(__name__)

# Recent days get revised by the API, so each run rereads the last few days it already loaded.
# Every reread day costs API records, so keep it small for free plan.
LOOKBACK_DAYS = 7
# Used only on the very first run, when the tablea are empty.
INITIAL_BACKFILL_DAYS = 30

def get_start_date(engine):
    """Work out wherethe next extract should start (the 'watremark' minus lookback). """
    last_loaded = get_last_loaded_date(engine, "daily_weather", "day_datetime")
    today = date.today()
    if last_loaded is None:
        return today - timedelta(days=INITIAL_BACKFILL_DAYS)

    # min() with today keeps the window sane f future (forecast) days are ever stored.
    return min(last_loaded, today) - timedelta(days=LOOKBACK_DAYS)

def run_etl():
    
    """Run the complete ETL process: Extract, Transform, Load.""" 

    logger.info("Starting the weather data ETL process.")

    #0. Prepare: connect, make sure the table exist, decide which days to fetch.
    engine = get_engine()
    create_tables(engine)
    start_date = get_start_date(engine)
    end_date = date.today() #use date.today() + timedelta(days=N) if you also want forecast days

    #1. Extract phase: Fetch weather data from the API
    json_data = fetch_weather_data(URL,PARAMS, start_date, end_date)
    if not json_data:
        # Raise instead of returning so a scheduler sees the run as failed.
        raise RuntimeError("Extract returned no data; stopping before the transform and load phase.")

    #2. Transform phase: Transform the fetched weather data
    daily_data, hourly_data = transform_weather_data(json_data)

    #3. Load phase: Load the transformed data into the database
    load_data(engine, daily_data, "daily_weather", DAILY_KEYS)
    load_data(engine, hourly_data, "hourly_weather", HOURLY_KEYS)

    #4. Gold Phase: Upsert the transformed data into the database
    build_gold(engine)

    logger.info("ETL process completed successfully.")

if __name__ == "__main__":
    run_etl()