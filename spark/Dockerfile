FROM apache/spark:4.3.0

USER root
RUN pip3 install --no-cache-dir pymongo==4.15.5 \
    && mkdir /checkpoints && chown spark:spark /checkpoints

# Put the Kafka connector in the image, so starting Spark needs no network.
RUN touch /tmp/empty.py \
    && /opt/spark/bin/spark-submit --conf spark.jars.ivy=/tmp/ivy \
       --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.3.0 /tmp/empty.py \
    && cp /tmp/ivy/jars/*.jar /opt/spark/jars/ \
    && rm -rf /tmp/ivy /tmp/empty.py

USER spark
WORKDIR /app
COPY *.py ./
CMD ["/opt/spark/bin/spark-submit", "--master", "local[2]", "averages.py"]
