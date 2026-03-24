# Use Flink 2.0.0 base image with Python
FROM flink:2.0.0

# Install Python, pip
RUN apt-get update -y && \
    apt-get install -y python3 python3-pip && \
    rm -rf /var/lib/apt/lists/*

RUN ln -s /usr/bin/python3 /usr/bin/python

# Install PyFlink
RUN pip3 install apache-flink==2.0.0 requests confluent-kafka

# Copy connector and Avro JARs into Flink lib
COPY flink-connector-kafka-4.0.1-2.0.jar /opt/flink/lib/
COPY kafka-clients-4.1.0.jar /opt/flink/lib/
COPY flink-avro-2.0.0.jar /opt/flink/lib/
COPY flink-avro-confluent-registry-2.0.0.jar /opt/flink/lib/

WORKDIR /app

# Copy PyFlink job
COPY pyflink_job.py .

# Run job
CMD ["python3", "pyflink_job.py"]