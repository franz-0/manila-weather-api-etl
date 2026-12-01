"""Streamlit monitor for the weather ETL.

Run it from this folder (so the .env file is found):
    streamlit run dashboard.py
"""
import pandas as pd
import streamlit as st

from load_to_database import get_engine

# Timestamps are stored in UTC; they are shown in this time zone.
TIMEZONE = "Asia/Manila"

st.set_page_config(page_title="Weather ETL monitor", layout="wide")


@st.cache_resource
def get_db():
    return get_engine()


@st.cache_data(ttl=300)  # re-query the database at most every 5 minutes
def load_view(view, order_by):
    """Read one gold view. (view and order_by are our own constants, never user input.)"""
    return pd.read_sql(f"SELECT * FROM {view} ORDER BY {order_by}", get_db())


def to_local(df, column):
    """Convert a timestamp column to the display time zone."""
    df[column] = pd.to_datetime(df[column], utc=True).dt.tz_convert(TIMEZONE)
    return df


st.title("Weather ETL monitor")
st.caption("What the pipeline loaded, what the API revised, and whether the data looks complete.")

if st.sidebar.button("Refresh data"):
    st.cache_data.clear()

# --- Load the gold views -----------------------------------------------------------------
changes = to_local(load_view("gold.value_changes", "changed_at DESC"), "changed_at")
runs = to_local(load_view("gold.run_history", "run_at DESC"), "run_at")
quality = load_view("gold.ingestion_quality", "day_datetime DESC")
quality = to_local(to_local(quality, "daily_last_changed_at"), "hourly_last_changed_at")
daily = load_view("gold.daily_summary", "day_datetime")

# A day "needs a look" if hours are missing or any value is null.
quality["issues"] = (
    (quality["missing_hours"] > 0)
    | (quality["daily_null_values"] > 0)
    | (quality["hourly_null_values"] > 0)
)

# --- Headline numbers --------------------------------------------------------------------
week_ago = pd.Timestamp.now(tz=TIMEZONE) - pd.Timedelta(days=7)
last_batch = runs[runs["batch_id"] == runs.iloc[0]["batch_id"]] if not runs.empty else runs

col1, col2, col3, col4 = st.columns(4)
col1.metric("Last run", runs["run_at"].max().strftime("%Y-%m-%d %H:%M") if not runs.empty else "n/a")
col2.metric("New rows (last run)", int(last_batch["rows_inserted"].sum()))
col3.metric("Values revised (last 7 days)", int((changes["changed_at"] >= week_ago).sum()))
col4.metric("Days needing a look", int(quality["issues"].sum()))

tab_changes, tab_runs, tab_quality, tab_weather = st.tabs(
    ["What changed", "Runs", "Data quality", "Weather"]
)

# --- What changed ------------------------------------------------------------------------
with tab_changes:
    st.subheader("Values the API revised after they were first loaded")
    if changes.empty:
        st.info("No revised values recorded yet. They appear when a re-fetched day or hour "
                "comes back from the API with different numbers.")
    else:
        left, middle, right = st.columns(3)
        days_back = left.number_input("Look back (days)", min_value=1, max_value=365, value=7)
        table_options = sorted(changes["table_name"].unique())
        column_options = sorted(changes["column_name"].unique())
        tables = middle.multiselect("Table", table_options, default=table_options)
        columns = right.multiselect("Column", column_options, default=column_options)

        cutoff = pd.Timestamp.now(tz=TIMEZONE) - pd.Timedelta(days=int(days_back))
        shown = changes[
            (changes["changed_at"] >= cutoff)
            & changes["table_name"].isin(tables)
            & changes["column_name"].isin(columns)
        ]
        st.write(f"{len(shown)} revised value(s). Click a column header to sort, for example by change.")
        st.dataframe(
            shown[["changed_at", "table_name", "row_key", "column_name", "old_value", "new_value", "change"]],
            hide_index=True,
        )
        if not shown.empty:
            st.caption("Revisions by column")
            st.bar_chart(shown.groupby("column_name").size())

# --- Runs --------------------------------------------------------------------------------
with tab_runs:
    st.subheader("What each run did")
    if runs.empty:
        st.info("No runs recorded yet. Run pipeline.py first.")
    else:
        st.dataframe(
            runs[["run_at", "table_name", "rows_in_batch", "rows_inserted", "rows_updated", "rows_unchanged"]],
            hide_index=True,
        )
        updated = runs.pivot_table(index="run_at", columns="table_name", values="rows_updated", aggfunc="sum")
        updated.index = updated.index.strftime("%m-%d %H:%M")
        st.caption("Rows updated per run")
        st.bar_chart(updated)

# --- Data quality ------------------------------------------------------------------------
with tab_quality:
    st.subheader("Completeness of each loaded day")
    only_issues = st.checkbox("Show only days with issues", value=False)
    quality_view = quality[quality["issues"]] if only_issues else quality
    st.dataframe(quality_view.drop(columns=["issues"]), hide_index=True)
    if not quality["issues"].any():
        st.success("Every loaded day has all 24 hours and no missing values.")

# --- Weather -----------------------------------------------------------------------------
with tab_weather:
    if daily.empty:
        st.info("No weather data loaded yet.")
    else:
        daily = daily.set_index("day_datetime")
        st.subheader("Daily temperature and 7-day average")
        st.line_chart(daily[["day_temp", "temp_7d_avg"]])
        st.subheader("Daily rain")
        st.bar_chart(daily["day_precip"])
