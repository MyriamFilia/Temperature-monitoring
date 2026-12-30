# Temperature-monitoring

Real-time server room temperature monitoring with Kafka, Spark, MongoDB and Streamlit.

An alert is raised when the one-minute average of a sensor goes above 30 °C.

> Work in progress: Kafka, MongoDB and the Spark job are ready. The sensor simulator and the dashboard are coming next.

## Run it

You need Docker Desktop, started. From this folder:

```
docker compose up -d --build
```

The first start downloads the images and builds the Spark one. It needs a network connection and several minutes. Then check the services:

```
docker compose ps -a
```

`kafka` and `mongo` must be `healthy`, and `spark` must be `Up`. `kafka-init` must be `Exited (0)`: it creates the topic, then stops.

## Look at the data

Use PowerShell on Windows (Git Bash rewrites the `/opt/...` paths).

Follow the messages in Kafka (Ctrl+C to stop):

```
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic temperature-readings --from-beginning --formatter-property print.key=true
```

Follow the Spark job, one line per batch:

```
docker compose logs -f spark
```

Show the latest averages in MongoDB:

```
docker compose exec mongo mongosh --quiet monitoring --eval "db.window_averages.find().sort({window_start: -1}).limit(5)"
```

## Test the calculation

This checks the averages, the duplicates, the 30 °C threshold and the invalid readings on known values:

```
docker compose run --rm --no-deps spark /opt/spark/bin/spark-submit test_averages.py
```

## Rebuild the averages from Kafka

Kafka keeps the readings for 7 days, so Spark can compute the averages again. Stop sending readings first and wait 30 seconds.

1. Set the current averages aside and delete the Spark checkpoint:

```
docker compose rm -sf spark
docker compose exec mongo mongosh --quiet monitoring --eval "db.window_averages.renameCollection('window_averages_before', true)"
docker volume rm temperature-monitoring_spark-checkpoints
```

2. Start Spark again. It reads the topic from the beginning:

```
docker compose up -d spark
```

3. After about 30 seconds, compare. The result must be two equal numbers and `true`:

```
docker compose exec mongo mongosh --quiet monitoring --eval "const read = name => db[name].find({}, {updated_at: 0}).sort({_id: 1}).toArray(); const before = read('window_averages_before'), after = read('window_averages'); print(before.length, after.length, JSON.stringify(before) === JSON.stringify(after))"
```

If Kafka has already deleted old readings, their averages will be missing from the new collection.

## Stop it

Keep the data:

```
docker compose down
```

Delete all the data and start again from zero:

```
docker compose down -v
```

## Contribute

See [docs/development.md](docs/development.md).
