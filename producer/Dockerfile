FROM python:3.12-slim

WORKDIR /app

RUN pip install --no-cache-dir confluent-kafka==2.12.2

COPY simulator.py .

CMD ["python", "-u", "simulator.py"]
