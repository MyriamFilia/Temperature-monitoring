"""Dashboard: reads the one-minute averages from MongoDB."""
import os
from datetime import datetime, timedelta, timezone

import streamlit as st
from pymongo import MongoClient

HISTORY = timedelta(minutes=15)
THRESHOLD_C = 30  # only for the text: Spark decides the alert

@st.cache_resource
def get_collection():
    client = MongoClient(os.environ["MONGO_URI"], tz_aware=True)
    return client.monitoring.window_averages


def load_averages():
    since = datetime.now(timezone.utc) - HISTORY
    query = {"window_start": {"$gte": since}}
    return list(get_collection().find(query).sort("window_start", -1))

def latest_by_sensor(averages):
    latest = {}
    for average in averages:  # newest first, so keep the first one seen
        latest.setdefault(average["sensor_id"], average)
    return [latest[sensor_id] for sensor_id in sorted(latest)]

def show_current_state(averages):
    latest = latest_by_sensor(averages)
    alerts = [average for average in latest if average["alert"]]
    for average in alerts:
        st.error(
            f"ALERT: {average['sensor_id']} is at "
            f"{average['avg_temperature_c']:.1f} °C, above {THRESHOLD_C} °C. "
            "Check the air conditioning."
        )
    if not alerts:
        st.success(f"No alert: all sensors are at {THRESHOLD_C} °C or below.")

    minute_ago = datetime.now(timezone.utc) - timedelta(minutes=1)
    for column, average in zip(st.columns(len(latest)), latest):
        with column.container(border=True):
            st.metric(average["sensor_id"], f"{average['avg_temperature_c']:.1f} °C")
            st.markdown(":red[**ALERT**]" if average["alert"] else ":green[Normal]")
            provisional = average["window_start"] > minute_ago
            st.caption(
                f"Minute {average['window_start']:%H:%M} UTC, "
                f"{average['reading_count']} readings"
                + (" (provisional)" if provisional else "")
            )


st.set_page_config(page_title="Server room temperature", layout="wide")
st.title("Server room temperature")


@st.fragment(run_every="5s")
def show_dashboard():
    averages = load_averages()
    st.caption(f"Last refresh: {datetime.now(timezone.utc):%H:%M:%S} UTC")
    if not averages:
        st.info("No average in the last 15 minutes.")
        return
    st.subheader("Current state")
    show_current_state(averages)


show_dashboard()