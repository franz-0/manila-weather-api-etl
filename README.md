# Weather API ETL

An incremental ETL pipeline in pure Python. It pulls daily and hourly weather data from the Visual Crossing API(location: Manila, Philippines), cleans it, loads it into PostgreSQL, and builds dashboard-ready views on top. A Streamlit dashboard shows what each run loaded and **which already-loaded values the API later revised**.

Each run asks the API only for the days it still needs, and only inserts or updates rows whose values actually changed.

## How it works

```
Weather API ─► Bronze ─────────► Silver ───────────► PostgreSQL ────────────► Gold views ─► Dashboard
               raw JSON          parquet             daily_weather            gold.*        Streamlit
                                                     hourly_weather
                                                     weather_changes
                                                     load_runs

               extract_json.py   transform_data.py   load_to_database.py      build_gold.py  dashboard.py
               (orchestrated by pipeline.py)
```

| Layer | Where | What it holds |
|-------|-------|---------------|
| Bronze | `data/bronze/weather_data_<timestamp>.json` | The untouched API response, one file per run |
| Silver | `data/silver/*.parquet` | Cleaned, typed data for the latest extract window (overwritten each run) |
| Tables | PostgreSQL | Full history of days and hours, plus the change log and run log |
| Gold | PostgreSQL schema `gold` | Business-ready views (see [Database objects](#database-objects)) |

### Incremental loading

1. **Find the watermark:** read the latest `day_datetime` already in `daily_weather`.
2. **Extract a window:** fetch from `watermark - LOOKBACK_DAYS` up to today. Recent days are re-fetched on purpose, because the API revises them. On the very first run, the last `INITIAL_BACKFILL_DAYS` days are fetched.
3. **One request per day:** the account limits each query to 48 records, and a past day with hourly data costs about 24, so the window is requested one day at a time (`CHUNK_DAYS`).
4. **Stage and upsert:** the window is copied into a staging table, then merged with `INSERT ... ON CONFLICT DO UPDATE`. New rows are inserted, rows with different values are updated, and unchanged rows are left alone.
5. **Idempotent:** running the pipeline twice in a row changes nothing the second time.

### Change tracking

Before each upsert, the loader compares the staged rows with what is already in the table and records the difference, all in the same transaction:

- `weather_changes`: one row for every numeric value that was revised (`old_value` → `new_value`, with the table, row key, column, batch and time).
- `load_runs`: one row per table per load, with how many rows were new, updated and unchanged.

A "revision" means the API returned a different number for a day or hour that was already loaded. Today's hourly values are partly forecast, so they often change between runs; that is normal. History starts with the first run of this version; earlier runs were not recorded.

## Project structure

```
manila-weather-api-etl/           # repository root
  ├── pipeline.py                 # Orchestrates: extract -> transform -> load -> gold
  ├── extract_json.py             # Calls the API (one request per day), saves raw JSON (bronze)
  ├── transform_data.py           # Cleans and reshapes the data, writes parquet (silver)
  ├── load_to_database.py         # Creates tables, upserts data, records changes and runs
  ├── build_gold.py               # Builds the gold views from sql/gold.sql
  ├── dashboard.py                # Streamlit monitoring dashboard
  ├── utils/
  │   └── logger.py               # Shared logger (console + logs/etl_audit.log)
  ├── .streamlit/
  │   ├── secrets.toml            # Your real settings and secret for Streamlit
  |   └── secrets_example.toml    # Template for setting streamlit
  ├── .env.example                # Template for your settings (committed)
  ├── .env                        # Your real settings and secrets (not committed)
  ├── data/                       # Created automatically (not committed)
  │   ├── bronze/
  |   |   └── *.json              # Bronze layer definition (saved raw JSON files)
  │   ├── silver/
  |   |   └── *.parquet           # Silver layer definition (saved transformed parquet files)
  |   └── gold/
  │       └── gold.sql            # Gold layer definition (views in the `gold` schema)
  ├── logs/                       # Created automatically (not committed)
  ├── README.md
  ├── requirements.txt
  ├── .gitignore
  └── .venv/                      # local virtual environment (not committed)
```

## Requirements

- Python 3.9+
- PostgreSQL 9.6+, and a database your user can connect to. The tables and views are created for you, but the user needs the `CREATE` privilege on the database (for the `gold` schema).
- A Visual Crossing account. The code expects the Timeline API response shape: a top-level `days` list, each day with an `hours` list.

## Setup

```bash
git clone <your-repo-url>
cd manila-weather-api-etl

python -m venv .venv
.venv\Scripts\activate            # Windows. On Linux/macOS: source .venv/bin/activate
pip install -r requirements.txt

copy .env.example .env            # Linux/macOS: cp .env.example .env
```

Then edit `.env`:

| Variable | Meaning |
|----------|---------|
| `URL` | Timeline API URL ending at the location, with **no dates**. The pipeline appends `/<start>/<end>` itself. |
| `PARAMS` | Query string, including `include=days,hours` and your API key |
| `DB_USER`, `DB_PASSWORD`, `DB_HOST`, `DB_PORT`, `DB_NAME` | PostgreSQL connection |

If the database user cannot create the `gold` schema, run this once as a superuser or the database owner:

```sql
GRANT CREATE ON DATABASE <your_database> TO <your_user>;
```

The `requirements.txt` lists packages without versions. Once everything works for you, `pip freeze > requirements.txt` pins the exact versions you tested.

## Running

Run everything from the `manila-weather-api-etl` folder, so the `.env` file is found.

```bash
python pipeline.py              # full run: extract, transform, load, gold
streamlit run dashboard.py      # open the monitoring dashboard
```

Each stage can also be run on its own:

```bash
python load_to_database.py      # re-load the latest silver parquet files, no API call
python build_gold.py            # rebuild the gold views, no extract or load
```

To schedule the pipeline, run `python pipeline.py` from cron (Linux/macOS) or Task Scheduler (Windows), once a day is plenty. Point Task Scheduler at `.venv\Scripts\python.exe` so it uses the project's packages. The run exits with an error if the API returns nothing, so a scheduler can tell it failed.

## Settings

| Setting | File | Default | Meaning |
|---------|------|---------|---------|
| `LOOKBACK_DAYS` | `pipeline.py` | `7` | How many already-loaded days to re-fetch each run |
| `INITIAL_BACKFILL_DAYS` | `pipeline.py` | `30` | How far back the first run goes |
| `CHUNK_DAYS` | `extract_json.py` | `1` | Days per API request (see the 48-record limit above) |
| `DAILY_COLUMNS` / `HOURLY_COLUMNS` | `transform_data.py` | temp, tempmax, tempmin, precip, humidity | The only API fields that are kept |
| `TIMEZONE` | `dashboard.py` | `Asia/Manila` | Time zone used to display timestamps |

**API cost:** a past day with hourly data costs about 24 records, so each run costs roughly `24 × LOOKBACK_DAYS + 1`. Check your daily allowance on your Visual Crossing account page, and lower `LOOKBACK_DAYS` (3 is usually enough) or raise `INITIAL_BACKFILL_DAYS` gradually if you hit limits.

**To keep another API field:** add it to the list in `transform_data.py` and add the column to the table definition in `load_to_database.py`. Fields you don't list stay in the bronze JSON, so you can add them later without calling the API again.

## Database objects

| Object | What it is |
|--------|------------|
| `daily_weather` | One row per day (key: `day_datetime`) |
| `hourly_weather` | One row per hour (key: `hour_ts`) |
| `weather_changes` | Change log: every revised numeric value, old and new |
| `load_runs` | Run log: new / updated / unchanged rows per table per load |
| `gold.daily_summary` | One row per day: temperature range, `is_rainy`, 7-day average, hottest/coolest hour, rainy hours |
| `gold.ingestion_quality` | One row per day: hourly rows, `missing_hours`, null counts, when the day last changed |
| `gold.value_changes` | The change log with a `change` column (new minus old) |
| `gold.run_history` | The run log |

`daily_weather` and `hourly_weather` also have two metadata columns: `_batch_id` (the run that last inserted or changed the row) and `_transformed_at` (when that happened).

## Dashboard

`streamlit run dashboard.py` reads only the gold views and has four tabs:

- **What changed:** the revised values, filterable by lookback period, table and column
- **Runs:** what each run did, and how many rows each one updated
- **Data quality:** completeness of each day, with a filter for days that have missing hours or nulls
- **Weather:** daily temperature, 7-day average and rain

The top of the page shows the last run time, new rows in the last run, values revised in the last 7 days, and the number of days that need a look. Use the sidebar button to refresh; data is otherwise cached for 5 minutes.

## Logging

Logs go to the console and to `logs/etl_audit.log`. Error messages from the API call deliberately leave out the request URL, because it contains your API key.

## Troubleshooting

| Error | Cause and fix |
|-------|---------------|
| `HTTPError (status: 401)` with "exceeds the maximum query cost" | A single request cost more than your account allows. Keep `CHUNK_DAYS = 1`. |
| `HTTPError (status: 429)` | Daily record allowance used up. Wait, or lower `LOOKBACK_DAYS` / `INITIAL_BACKFILL_DAYS`. |
| `permission denied for database` | The database user cannot create the `gold` schema. Run the `GRANT CREATE ON DATABASE` statement from [Setup](#setup). |
| `there is no unique or exclusion constraint matching the ON CONFLICT specification`, or `column ... does not exist` | A table was created by an older version of the code. Run `DROP TABLE IF EXISTS daily_weather, hourly_weather;` and rerun. The change log and run log are not affected. |
| `ON CONFLICT DO UPDATE command cannot affect row a second time` | Duplicate keys in a batch, or the table's key column is coarser than the data. `hour_ts` must be of type `timestamp`. |

## Limitations

- One location only (the one in `URL`). For more, add a `location` column and include it in the keys.
- Only numeric values are tracked in the change log.
- `missing_hours` assumes 24 hours per day, so daylight-saving days would be flagged.

## Ideas for next steps

- Store the watermark in a small state table instead of using `MAX(day_datetime)`.
- Add tests for the transform step using a saved bronze JSON file.
- Add a read-only database role for the dashboard.
- Add an alert (email or chat message) when a run revises many values.

## 👨‍💻 Author

Francis Benitez

GitHub: https://github.com/franz-0

---------------------------------------------------------------------

⭐ If you found this project helpful, consider giving it a star!
