# Use OpenJDK base image that also includes Python installation
FROM flink:2.0.0

RUN apt-get update -y && \
    apt-get install -y \
      default-jdk \
      python3 \
      python3-dev \
      python3-pip \
      && \
    rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/default-java

RUN ln -s /usr/bin/python3 /usr/bin/python

# Install PyFlink
RUN pip3 install apache-flink==2.0.0
# Install Python packages (apache-flink and kafka-python)
RUN pip3 install kafka-python
# Download Kafka connector JAR using curl (from Maven repo)
COPY flink-connector-kafka-4.0.1-2.0.jar /app/libs/
COPY kafka-clients-4.1.0.jar /app/libs/

ENV FLINK_CLASSPATH=/app/libs/flink-connector-kafka-4.0.1-2.0.jar:/app/libs/kafka-clients-4.1.0.jar

WORKDIR /app

# Copy the Flink job into the container
COPY pyflink_job.py .
# Set the command to run the PyFlink job using python3
CMD ["python3", "pyflink_job.py"]

# COPY pyflink_job.py /opt/flink/usrlib/pyflink_job.py

# ENTRYPOINT ["/opt/flink/bin/flink", "run", "-py", "/opt/flink/usrlib/your_pyflink_job.py"]