"""Dashboard: reads the one-minute averages from MongoDB."""
import os
from datetime import datetime, timedelta, timezone
import altair as alt
import pandas as pd
import streamlit as st
from pymongo import MongoClient
from pymongo.errors import PyMongoError

HISTORY = timedelta(minutes=15)
MAX_AGE_S = 30
SENSORS = ["srv-01", "srv-02", "srv-03"]  # sensors that must always send data
THRESHOLD_C = 30  # only for the text: Spark decides the alert
SENSOR_COLORS = ["#338ced", "#e76624", "#00a888", "#d28e05"]

@st.cache_resource
def get_collection():
    client = MongoClient(
        os.environ["MONGO_URI"], tz_aware=True, serverSelectionTimeoutMS=3000
    )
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

def is_silent(average):
    age = datetime.now(timezone.utc) - average["updated_at"]
    return age > timedelta(seconds=MAX_AGE_S)

def show_current_state(averages):
    latest = latest_by_sensor(averages)
    live = [average["sensor_id"] for average in latest if not is_silent(average)]
    silent = [sensor_id for sensor_id in SENSORS if sensor_id not in live]
    alerts = [average for average in latest if average["alert"]]
    for average in alerts:
        st.error(
            f"ALERT: {average['sensor_id']} is at "
            f"{average['avg_temperature_c']:.1f} °C, above {THRESHOLD_C} °C. "
            "Check the air conditioning."
        )
    if silent and live:  # if every sensor is silent, "OLD DATA" already says it
        st.warning(
            f"NO DATA from {', '.join(silent)} for more than {MAX_AGE_S} s. "
            "Check the sensor."
        )
    if not alerts and not silent:
        st.success(f"No alert: all sensors are at {THRESHOLD_C} °C or below.")

    minute_ago = datetime.now(timezone.utc) - timedelta(minutes=1)
    for column, average in zip(st.columns(len(latest)), latest):
        with column.container(border=True):
            st.metric(average["sensor_id"], f"{average['avg_temperature_c']:.1f} °C")
            if average["alert"]:
                st.markdown(":red[**ALERT**]")
            elif is_silent(average):
                st.markdown(":orange[**No data**]")
            else:
                st.markdown(":green[Normal]")
            provisional = average["window_start"] > minute_ago
            st.caption(
                f"Minute {average['window_start']:%H:%M} UTC, "
                f"{average['reading_count']} readings"
                + (" (provisional)" if provisional else "")
            )

def show_history(averages):
    data = pd.DataFrame(averages)
    data["minute"] = data["window_start"].dt.strftime("%H:%M UTC")

    lines = alt.Chart(data).mark_line(point=True).encode(
        x=alt.X("window_start:T", title="Time (UTC)",
                 scale=alt.Scale(type="utc"),axis=alt.Axis(format="%H:%M", tickMinStep=60_000)),
        y=alt.Y("avg_temperature_c:Q", title="Average (°C)",
                scale=alt.Scale(zero=False)),
        color=alt.Color("sensor_id:N", title="Sensor",
                        scale=alt.Scale(range=SENSOR_COLORS)),
        tooltip=[
            alt.Tooltip("sensor_id:N", title="Sensor"),
            alt.Tooltip("minute:N", title="Minute"),
            alt.Tooltip("avg_temperature_c:Q", title="Average (°C)", format=".1f"),
            alt.Tooltip("reading_count:Q", title="Readings"),
        ],
    )

    limit = alt.Chart(pd.DataFrame({"limit": [THRESHOLD_C]}))
    rule = limit.mark_rule(color="#eb6263", strokeDash=[6, 4]).encode(y="limit:Q")
    label = limit.mark_text(
        text=f"Alert above {THRESHOLD_C} °C", color="#eb6263",
        align="left", dx=5, dy=-8,
    ).encode(y="limit:Q", x=alt.value(0))

    st.altair_chart(lines + rule + label, width="stretch")
    
    
def show_alerts(averages):
    alerts = [
        {
            "Sensor": average["sensor_id"],
            "Minute (UTC)": f"{average['window_start']:%H:%M}",
            "Average (°C)": round(average["avg_temperature_c"], 2),
            "Readings": average["reading_count"],
        }
        for average in averages
        if average["alert"]
    ]
    if not alerts:
        st.write("No alert in the last 15 minutes.")
        return
    st.dataframe(alerts, hide_index=True, width="stretch")

def show_freshness():
    last = get_collection().find_one(sort=[("updated_at", -1)])
    if last is None:
        st.info("Waiting for the first average.")
        return
    age = datetime.now(timezone.utc) - last["updated_at"]
    seconds = int(age.total_seconds())
    if seconds > MAX_AGE_S:
        st.warning(
            f"OLD DATA: last update {timedelta(seconds=seconds)} ago (h:mm:ss). "
            "Check that Spark and the sensors are running."
        )
    else:
        st.caption(f"Data updated {seconds} s ago")




st.set_page_config(page_title="Server room temperature", layout="wide")
st.title("Server room temperature")


@st.fragment(run_every="5s")
def show_dashboard():
    st.caption(f"Last refresh: {datetime.now(timezone.utc):%H:%M:%S} UTC")
    try:
        averages = load_averages()
        show_freshness()
    except PyMongoError:
        st.error("Cannot read MongoDB. The temperatures are unknown.")
        return
    if not averages:
        st.info("No average in the last 15 minutes.")
        return
    st.subheader("Current state")
    show_current_state(averages)
    st.subheader("Last 15 minutes")
    show_history(averages)
    st.subheader("Alerts")
    show_alerts(averages)


show_dashboard()
