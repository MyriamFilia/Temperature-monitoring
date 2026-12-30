"""Check the averages on known values, without Kafka or MongoDB."""
import json
from datetime import datetime

from averages import compute_averages, create_session, to_document

SENT_AT = datetime(2027, 1, 8, 10, 1, 30)


def reading(sensor_id, time, temperature_c):
    return json.dumps(
        {
            "sensor_id": sensor_id,
            "event_time": f"2027-01-08T{time}Z",
            "temperature_c": temperature_c,
        }
    )


VALUES = [
    reading("srv-01", "10:00:00", 24.0),
    reading("srv-01", "10:00:59", 26.0),
    reading("srv-01", "10:00:59", 26.0),  # duplicate: counted once
    reading("srv-01", "10:01:00", 28.0),  # next minute
    reading("srv-02", "10:00:10", 29.0),
    reading("srv-02", "10:00:20", 31.0),  # average is exactly 30: no alert
    reading("srv-03", "10:00:10", 30.0),
    reading("srv-03", "10:00:20", 30.5),  # just above 30: alert
    # All of these must be ignored:
    reading("srv-01", "10:00:30", 200.0),
    reading("srv-01", "10:00:31", None),
    reading("srv-01", "11:00:00", 24.0),  # in the future
    reading("srv-01", "09:51:30", 79.0),  # 10 minutes late
    reading(None, "10:00:32", 24.0),
    '{"sensor_id": "srv-01", "event_time": "yesterday", "temperature_c": 24.0}',
    "not json",
]

EXPECTED = {
    "srv-01|2027-01-08T10:00:00Z": (25.0, 2, False),
    "srv-01|2027-01-08T10:01:00Z": (28.0, 1, False),
    "srv-02|2027-01-08T10:00:00Z": (30.0, 2, False),
    "srv-03|2027-01-08T10:00:00Z": (30.25, 2, True),
}

messages = create_session().createDataFrame(
    [(value, SENT_AT) for value in VALUES], "value STRING, timestamp TIMESTAMP"
)
documents = [to_document(row) for row in compute_averages(messages).collect()]
actual = {
    d["_id"]: (d["avg_temperature_c"], d["reading_count"], d["alert"])
    for d in documents
}
assert actual == EXPECTED, actual
print("OK: averages, duplicate, threshold and invalid readings")
