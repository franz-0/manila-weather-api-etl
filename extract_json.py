import os
import re
import json
import requests
from datetime import datetime, timezone, timedelta
from dotenv import load_dotenv
from pathlib import Path

from utils.logger import get_logger

logger = get_logger(__name__)

# Anchor every path to this file so the pipeline works no matter where to run it from.
BASE_DIR = Path(__file__).resolve().parent

# Define the path to the .env file and load environment variables
load_dotenv(dotenv_path=BASE_DIR / ".env")

URL = os.getenv("URL")          # location id Manila, Philippines
PARAMS = os.getenv("PARAMS")

# Define the directory where the JSON file will be saved
output_dir = Path(".") / "data"/ "bronze"

# Create the directory if it doesn't exist
if not output_dir.exists():
    output_dir.mkdir(parents=True, exist_ok=True)

CHUNK_DAYS = 1

def split_date_chunks(start_date, end_date, chunk_days=CHUNK_DAYS):
    """Generate date chunks between start_date and end_date."""
    chunk_start = start_date
    while chunk_start <= end_date:
        chunk_end = min(chunk_start + timedelta(days=chunk_days - 1), end_date)
        yield chunk_start, chunk_end
        chunk_start = chunk_end + timedelta(days=1)

def request_weather_data(url, params):
    """Make one API request and return the JSON response, or None if the request fails."""
    try:
        response = requests.get(url, params=params, timeout=20)
        response.raise_for_status()
        return response.json()
    except requests.RequestException as e:
        status = e.response.status_code if e.response is not None else "No response."
        body = re.sub(r"key=[^&\s]+", "key=***", e.response.text[:300]) if e.response is not None else ""
        logger.error(f"Error fetching weather data: {type(e).__name__} (status: {status}) {body}")
        return None

def fetch_weather_data(url, params, start_date=None, end_date=None):

    """Fetch weather data from the API and save it to a JSON file."""

    logger.info("Extract phase started: Fetching weather data from the API.")

    # Incremental extract: ask the API only for the days you need...
    if start_date and end_date:
        window_days = list(split_date_chunks(start_date, end_date, CHUNK_DAYS))
        logger.info(f"Requesting data in {len(window_days)} chunk(s) from {start_date} to {end_date}.")
        urls = [f"{url.rstrip('/')}/{chunk_start}/{chunk_end}" for chunk_start, chunk_end in window_days]
    else:
        urls = [url]

    days_data = []
    weather = None
    for request_url in urls:
        response_data = request_weather_data(request_url, params)
        if response_data is None:
            logger.error(f"Failed to fetch data for URL: {request_url}. Stopping the extraction process.")
            return None
        weather = response_data
        days_data.extend(response_data.get("days", []))

    if weather is None or not days_data:
        logger.error("No weather data was fetched. Stopping the extraction process.")
        return None
    
    # Save the entire response for reference. One file per run, so it can be re-transform
    # an old extract later without calling the API again.
    weather["days"] = days_data  # Replace the days with the combined data
    timestamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    file_path = output_dir / f"weather_data_{timestamp}.json" 
    with open(file_path, "w") as f:
        json.dump(weather, f, indent=4)

    logger.info(f"Weather data fetched ({len(days_data)} day(s)) and saved to '{file_path}'.")
    logger.info("Extract phase completed: Weather data extraction successful.")
    return days_data

fetch_weather_data(URL, PARAMS)
