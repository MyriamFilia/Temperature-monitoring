# Working on the project

## Addresses

Everything runs inside Docker Compose. Your code reads these two variables:

| Variable | Value |
| --- | --- |
| `KAFKA_BOOTSTRAP` | `kafka:9092` |
| `MONGO_URI` | `mongodb://mongo:27017` |

These names only exist inside Docker. `localhost:9092` does not work, so run your code as a Compose service.

## Add your service

Put your code and its `Dockerfile` in your folder (`producer/` or `dashboard/`), then add a block under `services:` in `compose.yaml`. Example for the producer:

```yaml
  producer:
    build: ./producer
    environment:
      KAFKA_BOOTSTRAP: kafka:9092
    depends_on:
      kafka-init:
        condition: service_completed_successfully
```

The dashboard depends on `mongo` with `condition: service_healthy`, and publishes its port with `"127.0.0.1:8501:8501"`.

## Data contract

Kafka topic `temperature-readings`, message key = `sensor_id`:

```json
{"sensor_id": "srv-01", "event_time": "2027-01-08T10:00:05Z", "temperature_c": 24.3}
```

`event_time` is the current time in UTC. Spark compares it with the time stored by Kafka and ignores a reading more than 2 minutes late or more than one minute in the future, so do not copy the date above in your tests. The `ignored` number in the Spark logs counts these readings, and the invalid ones.

MongoDB database `monitoring`, collection `window_averages`. The dates are real dates, not text, and `alert` is true only above 30 °C:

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

## Git

Never commit directly to `main`. One branch per task (`producer`, `dashboard`...), then a pull request.
