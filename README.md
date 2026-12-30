# Temperature-monitoring

Real-time server room temperature monitoring with Kafka, Spark, MongoDB and Streamlit.

An alert is raised when the one-minute average of a sensor goes above 30 °C.

> Work in progress: Kafka and MongoDB are ready. The sensor simulator, the Spark job and the dashboard are coming next.

## Run it

You need Docker Desktop, started. From this folder:

```
docker compose up -d
```

The first start downloads the images (about 2 GB on disk). Then check the services:

```
docker compose ps -a
```

`kafka` and `mongo` must be `healthy`. `kafka-init` must be `Exited (0)`: it creates the topic, then stops.

## Look at the data

Use PowerShell on Windows (Git Bash rewrites the `/opt/...` paths).

Follow the messages in Kafka (Ctrl+C to stop):

```
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic temperature-readings --from-beginning --formatter-property print.key=true
```

Open MongoDB:

```
docker compose exec mongo mongosh monitoring
```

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
