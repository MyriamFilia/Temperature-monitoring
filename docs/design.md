# Real-Time Temperature Monitoring: design document

Streaming Data Processing, Université Paris Cité. Topic 2, IoT sensors.

Filia DA SILVA GRIMAUD, Sandrine ANGAYE, Fatoumata SOW

## 1. Use case

**Who uses it.** The IT team that looks after the server room.

**Which decision.** When the one-minute average of a sensor goes above 30 °C, the team checks the air conditioning before the servers overheat. The dashboard shows which sensor is hot, since when, and whether the temperature is back to normal.

**Which data.** Three simulated sensors, `srv-01` to `srv-03`, each send one reading per second. We use an average and not a single reading, so that one wrong value has little effect on a complete minute. In the first seconds of a minute, the average is provisional and more sensitive to a wrong value.

**How success is measured.** By the alert delay: the time between the start of a lasting rise above 30 °C and the alert on the screen. Our target is under 90 seconds. The worst case is one full minute to fill the window, then about 10 seconds for the next Spark batch and 5 seconds for the dashboard refresh.

## 2. Architecture

```mermaid
flowchart LR
    S["Simulator<br/>Python"] -->|"JSON readings<br/>1 per second and sensor"| K["Kafka<br/>temperature-readings<br/>system of record"]
    K -->|"micro-batch<br/>every 10 s"| P["Spark Structured Streaming<br/>one-minute averages"]
    P -->|"upsert by _id"| M["MongoDB<br/>window_averages<br/>derived data"]
    M -->|"query every 5 s"| D["Streamlit dashboard"]
    P <-->|"offsets and state"| C[("Checkpoint")]
```

| Blueprint tier | Our component | Data kept in |
| --- | --- | --- |
| Collection | Simulator | Nothing |
| Message queuing | Kafka, one broker | Volume `kafka-data`, 7 days |
| Analysis | Spark, local mode with 2 cores | Volume `spark-checkpoints` |
| Storage | MongoDB | Volume `mongo-data` |
| Data access | Streamlit | Nothing |

Each component is a Docker container, and all of them run on one machine with Docker Compose. Only the dashboard port is open, and only to this machine. With a single broker, Kafka survives a restart but not the loss of the disk.

Kafka is the system of record. The averages in MongoDB are derived data: we can delete them and compute them again from Kafka.

## 3. Technology choices

| Need | Choice | Why | Rejected alternative |
| --- | --- | --- | --- |
| Messaging | Kafka | It keeps the readings after they are read. Spark can restart where it stopped, or read everything again. | RabbitMQ: a classic queue deletes a message once it is processed, so there is nothing to replay. |
| Processing | Spark Structured Streaming | Event-time windows, watermark, deduplication and checkpoint are built in. | Flink: it reacts faster, but a one-minute average does not need an answer in milliseconds. |
| Storage | MongoDB | One document per sensor and minute, replaced by its `_id`. | Cassandra: made for a large cluster, too heavy for a few averages per minute. |
| Dashboard | Streamlit | Written in Python, like the rest of the project. | Grafana: its MongoDB data source is not in the free version. |
| Deployment | Docker Compose | One command starts the same versions on every computer. | Kubernetes: useful for several machines, we have one. |

## 4. Data model

### Kafka topic `temperature-readings`

Key: `srv-01`. Value:

```json
{"sensor_id": "srv-01", "event_time": "2027-01-08T10:00:05Z", "temperature_c": 24.3}
```

| Field | Type | Meaning |
| --- | --- | --- |
| `sensor_id` | string | Sensor name, also used as the message key |
| `event_time` | UTC date, ISO 8601 | When the temperature was measured |
| `temperature_c` | number | Temperature in degrees Celsius |

- **Identity of a reading:** `sensor_id` + `event_time`. Two messages with the same pair are duplicates.
- **Partitions:** 3, so that up to three tasks can read in parallel. The key sends all the readings of a sensor to the same partition, in order. An average does not depend on the order, but a later rule such as "three readings rising in a row" would. The key does not guarantee an even spread: in our tests, two of the three sensors shared a partition.
- **Retention:** 7 days.

### MongoDB collection `window_averages`

```json
{
  "_id": "srv-01|2027-01-08T10:00:00Z",
  "sensor_id": "srv-01",
  "window_start": "2027-01-08T10:00:00Z",
  "avg_temperature_c": 24.3,
  "reading_count": 60,
  "alert": false,
  "updated_at": "2027-01-08T10:01:10Z"
}
```

`window_start` and `updated_at` are stored as dates, `reading_count` as an integer. A complete minute has 60 readings per sensor, so `reading_count` shows whether data is missing.

## 5. Processing logic

There is one streaming query, in [`spark/averages.py`](../spark/averages.py).

| Step | Operation |
| --- | --- |
| Input | Topic `temperature-readings`, from the earliest offset on the first start |
| Filter | Keep a reading if it has a sensor, a temperature between -20 and 80 °C, and an `event_time` from 2 minutes before to 1 minute after the time stored by Kafka |
| Deduplicate | One reading per `sensor_id` and `event_time`, with a watermark of 2 minutes |
| Aggregate | Average and count per sensor, in tumbling windows of 1 minute |
| Alert | True if the average is strictly above 30 °C |
| Output | Update mode, every 10 seconds, upsert into MongoDB |

```python
readings
    .filter("valid")
    .withWatermark("event_time", "2 minutes")
    .dropDuplicates(["sensor_id", "event_time"])
    .groupBy(window("event_time", "1 minute"), "sensor_id")
    .agg(round(avg("temperature_c"), 6), count("*"))
```

Three choices need an explanation:

- **Update mode.** The average is visible during the minute and is corrected as readings arrive. Append mode would wait until the window is closed, more than 2 minutes after the end of the minute. That is too slow for an alert. The cost is that the average of the current minute is provisional.
- **Readings dated in the future are ignored.** One sensor with a wrong clock would move the watermark forward, and Spark would then drop the correct readings of all the sensors.
- **Late readings are filtered with the time stored by Kafka, not only with the watermark.** We found this problem in a test. A reading 10 minutes late was dropped live, but counted when we replayed the topic, because the replay was a single batch and the watermark had not moved yet. It created a false alert at 79 °C. The time stored in Kafka never changes, so the filter now gives the same result live and in a replay.

## 6. Storage and serving

**Why MongoDB.** The dashboard always asks the same question: the averages of the last 15 minutes. One document holds one sensor and one minute, so nothing has to be joined or computed when reading. Spark replaces a document by its `_id`, so a corrected average never creates a second document.

**How the dashboard reads it.** It runs two queries every 5 seconds, and it never writes:

| Query | Use |
| --- | --- |
| Documents with `window_start` in the last 15 minutes, newest first | Current state, chart and list of alerts |
| The document with the latest `updated_at` | Age of the data, with a warning after 30 seconds |

The first query returns about 45 documents: 3 sensors for 15 minutes. We did not add an index on `window_start`, because the collection grows by only 4,320 small documents per day. A real system would need one.

**The alert rule exists only in Spark.** The dashboard shows the `alert` field and does not compute it again, so the screen and the database cannot disagree.

**A silent sensor is not a normal sensor.** If one sensor stops sending, its last average stays in MongoDB and could look normal. After 30 seconds without an update, the dashboard shows `NO DATA` for this sensor. If its last average was an alert, the alert stays on the screen, because overheating may be what stopped the sensor.

**Why not a push (SSE).** Spark writes every 10 seconds, so reading every 5 seconds adds at most 5 seconds to the alert. A push would be faster, but it needs an extra server and a web page to maintain. It would be useful with many users or an alert expected within one second.

**Rebuilding the averages.** We set the collection aside, delete the checkpoint and start Spark again. It reads the topic from the beginning. In our test, the 32 averages were identical to the originals, twice in a row. This only works for the readings that Kafka still has, so the last 7 days. The commands are in the [README](../README.md#rebuild-the-averages-from-kafka).

## 7. The three questions

### When is it final?

The event time is `event_time`, set by the sensor. The watermark is the latest event time received minus 2 minutes. A minute is final when the watermark passes its end.

A straggler up to 2 minutes late **corrects** the average already written. After 2 minutes it is **ignored**, and counted in the Spark logs (`ignored`).

Our simulator sends each reading immediately, so normal lateness is close to zero. The 2 minutes are a safety margin for a short network problem. With real sensors, we would measure the lateness first and then choose the delay.

### How big is it?

| | Value |
| --- | --- |
| Rate | 3 readings per second, about 260,000 per day |
| Topic | About 1.8 million readings for 7 days |
| Spark state | About 390 readings to detect duplicates and 9 to 13 open windows (measured in the checkpoint) |
| MongoDB | 3 documents per minute, 4,320 per day |
| Batch duration | About 1 second, 4 to 8 seconds for the first batch after a restart |
| Latency target | p95 under 20 seconds, from the reading to MongoDB |
| Latency measured | _To be completed: p50, p95 and p99 of the acceptance run_ |

The watermark bounds the state: Spark forgets a reading and a window once the watermark has passed them. The state depends on the number of sensors, not on how long the job has been running.

The peak comes after a stop, when Spark catches up. After 42 seconds of interruption, it processed 174 readings in one batch of 4 seconds.

### What if it runs twice?

- **Duplicate message.** Spark keeps one reading per `sensor_id` and `event_time`. A copy sent more than 2 minutes later is ignored because it is late.
- **Crash and restart.** Spark reads its position and its state from the checkpoint. A batch that was not finished is **replayed**. The `_id` is always the same for a sensor and a minute, so the replay replaces the documents instead of adding new ones.

We killed Spark during a batch. The checkpoint contained the start of batch 8 but not its end, and Spark ran batch 8 again after the restart. All the 1,998 valid readings sent since the start of our tests were counted exactly once.

### For each box

| Box | When is it final? | How big is it? | What if it runs twice? |
| --- | --- | --- | --- |
| Simulator | Once Kafka confirms the message | 3 messages per second, nothing stored | A message sent again is a duplicate, removed by Spark |
| Kafka | A message never changes | 7 days of readings | It keeps both copies |
| Spark | When the watermark passes the end of the minute | Bounded by the 2-minute watermark | It replays the unfinished batch |
| MongoDB | When Spark no longer updates the minute | 4,320 documents per day | The upsert replaces the same document |
| Dashboard | The current minute is provisional | The last 15 minutes | It only reads, so nothing changes |

### Known limits

- If MongoDB stops, the Spark job stops too, after about 40 seconds in our test. Kafka keeps the readings, and Spark catches up when we start both again.
- MongoDB has no automatic deletion. At 4,320 small documents per day this is not a problem for the project. A real system would remove the old ones.

## 8. Run and test

### Running the system

The application runs using Docker Compose. The startup instructions
are available in the [README](../README.md).

The simulator generates temperature readings for three sensors
(srv-01, srv-02 and srv-03), with one reading per second per sensor.

Each reading contains a sensor identifier, a UTC timestamp and a
temperature in degrees Celsius. Messages are published to the
Kafka topic `temperature-readings` in JSON format.

### Test scenarios

The simulator supports two configurable scenarios through the
`SCENARIO` environment variable.

| Scenario | Expected behaviour |
| --- | --- |
| Normal | All sensors generate temperatures between 22 and 26 °C. No alert is expected. |
| Overheating | srv-01 generates temperatures between 34 and 36 °C. Only srv-01 should trigger an alert. |
| Recovery | Switching back to normal mode should clear the alert once the average falls below the threshold. |

### Test results

The normal and overheating scenarios were tested using the
complete pipeline from the simulator to MongoDB.

| Sensor | Normal average (°C) | Overheating average (°C) | Alert during overheating |
| --- | ---: | ---: | --- |
| srv-01 | 24.145 | 34.995 | true |
| srv-02 | 24.123 | 24.403 | false |
| srv-03 | 24.047 | 24.088 | false |

After switching back to normal mode, all three sensors returned
to normal temperatures and their alert flags became false.

### Data reconciliation

Each sensor produces one reading per second. During a complete
minute, the expected number of readings is:

- 60 readings per sensor.
- 180 readings across the three sensors.
- 3 aggregated documents in MongoDB.

During the observed complete test windows, MongoDB recorded
60 readings per sensor, matching the expected count.
No readings were ignored in the observed Spark batches.

### Monitoring

The following indicators are monitored to verify the pipeline:

- Kafka message delivery confirmations.
- Number of input readings processed by Spark.
- Number of ignored readings and readings dropped by the watermark.
- Spark micro-batch processing duration.
- Reading count and average temperature per sensor.
- Alert status when the average exceeds 30 °C.

The system should display an alert within 90 seconds of a
sustained temperature increase above the threshold.

## 9. Privacy

The pipeline contains **no personal data**. A reading has a sensor name, a time and a temperature. A sensor name such as `srv-01` identifies a place in the server room, not a person.

| Copy | Content | Kept for |
| --- | --- | --- |
| Kafka | Readings | 7 days |
| Spark checkpoint | Recent readings and open windows | A few minutes, limited by the watermark |
| MongoDB | Averages per sensor and minute | No automatic deletion |
| Dashboard | Averages of the last 15 minutes | Not stored |

There is no deletion request to pass on from one copy to the next. If we added personal data later, such as the name of the technician on duty, we would have to delete it in every copy.

Only the dashboard port is open, and only on the local machine. Kafka and MongoDB can only be reached from inside Docker.
