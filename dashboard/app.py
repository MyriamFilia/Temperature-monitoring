"""Dashboard: reads the one-minute averages from MongoDB."""
import os
from datetime import datetime, timedelta, timezone

import streamlit as st
from pymongo import MongoClient

HISTORY = timedelta(minutes=15)


@st.cache_resource
def get_collection():
    client = MongoClient(os.environ["MONGO_URI"], tz_aware=True)
    return client.monitoring.window_averages


def load_averages():
    since = datetime.now(timezone.utc) - HISTORY
    query = {"window_start": {"$gte": since}}
    return list(get_collection().find(query).sort("window_start", -1))


st.set_page_config(page_title="Server room temperature", layout="wide")
st.title("Server room temperature")


@st.fragment(run_every="5s")
def show_dashboard():
    averages = load_averages()
    st.caption(f"Last refresh: {datetime.now(timezone.utc):%H:%M:%S} UTC")
    if not averages:
        st.info("No average in the last 15 minutes.")
        return
    st.dataframe(averages)


show_dashboard()