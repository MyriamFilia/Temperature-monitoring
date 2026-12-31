"""Check the messages of the dashboard on known averages, without MongoDB."""
import os
from datetime import datetime, timedelta, timezone
from unittest.mock import MagicMock, patch

import streamlit as st
from streamlit.testing.v1 import AppTest

os.environ["MONGO_URI"] = "mongodb://not-used"


def screen(sensors):
    """Run the page. sensors: {sensor_id: (temperature, seconds since update)}"""
    now = datetime.now(timezone.utc)
    averages = [
        {
            "sensor_id": sensor_id,
            "window_start": now.replace(second=0, microsecond=0),
            "avg_temperature_c": temperature,
            "reading_count": 10,
            "alert": temperature > 30,
            "updated_at": now - timedelta(seconds=age),
        }
        for sensor_id, (temperature, age) in sensors.items()
    ]
    client = MagicMock()
    collection = client.return_value.monitoring.window_averages
    collection.find.return_value.sort.return_value = averages
    collection.find_one.return_value = max(averages, key=lambda a: a["updated_at"])
    st.cache_resource.clear()  # or the page keeps the previous averages
    with patch("pymongo.MongoClient", client):
        app = AppTest.from_file("app.py").run(timeout=30)
    assert not app.exception, app.exception
    return " ".join(e.value for e in [*app.error, *app.warning, *app.success])


def check(text, expected, forbidden):
    for word in expected:
        assert word in text, (word, text)
    for word in forbidden:
        assert word not in text, (word, text)


# Everything is normal
text = screen({"srv-01": (24, 5), "srv-02": (24, 5), "srv-03": (24, 5)})
check(text, ["No alert"], ["NO DATA", "OLD DATA"])

# One sensor stopped
text = screen({"srv-01": (24, 5), "srv-02": (24, 60), "srv-03": (24, 5)})
check(text, ["NO DATA from srv-02 "], ["No alert", "OLD DATA"])

# One sensor has no average at all
text = screen({"srv-01": (24, 5), "srv-03": (24, 5)})
check(text, ["NO DATA from srv-02 "], ["No alert"])

# A hot sensor stopped: the alert must stay
text = screen({"srv-01": (24, 5), "srv-02": (35, 60), "srv-03": (24, 5)})
check(text, ["ALERT: srv-02", "NO DATA from srv-02 "], ["No alert"])

# Spark stopped: every sensor is old
text = screen({"srv-01": (24, 60), "srv-02": (24, 60), "srv-03": (24, 60)})
check(text, ["OLD DATA"], ["No alert", "NO DATA"])

# A test sensor that stops is not a problem
text = screen(
    {"srv-01": (24, 5), "srv-02": (24, 5), "srv-03": (24, 5), "srv-test": (25, 60)}
)
check(text, ["No alert"], ["NO DATA"])

print("OK: normal, silent, missing, hot and silent, Spark stopped, test sensor")
