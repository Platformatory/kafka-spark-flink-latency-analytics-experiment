FROM openjdk:17.0.1-jdk-slim
# Updated Version
# Install Python 3.10 and pip
RUN apt-get update && apt-get install -y \
    python3 python3-pip procps curl openjdk-17-jdk && \
    ln -sf /usr/bin/python3 /usr/bin/python && \
    rm -rf /var/lib/apt/lists/*

# Verify Java installation
RUN java -version
RUN ls -l /usr/lib/jvm/java-17-openjdk-amd64/bin/java

ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
ENV PATH=$JAVA_HOME/bin:$PATH

# Install pyspark and kafka-python
RUN pip3 install pyspark==3.3.0 kafka-python requests

COPY spark-sql-kafka-0-10_2.12-3.3.0.jar /app/jars/
COPY kafka-clients-3.7.0.jar /app/jars/
COPY spark-streaming-kafka-0-10-assembly_2.12-3.3.0.jar /app/jars/
COPY commons-pool2-2.12.0.jar /app/jars/
COPY spark-token-provider-kafka-0-10_2.12-3.3.0.jar /app/jars/
COPY spark-avro_2.12-3.3.0.jar /app/jars/

WORKDIR /app

COPY pyspark_job.py /app/pyspark_job.py

#CMD ["sh", "-c", "spark-submit --master spark://spark-master:7077 --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.1 /app/pyspark_job.py"]
CMD ["sh", "-c", "spark-submit --master spark://spark-master:7077 --jars /app/jars/spark-sql-kafka-0-10_2.12-3.3.0.jar,/app/jars/kafka-clients-3.7.0.jar,/app/jars/spark-streaming-kafka-0-10-assembly_2.12-3.3.0.jar,/app/jars/commons-pool2-2.12.0.jar,/app/jars/spark-token-provider-kafka-0-10_2.12-3.3.0.jar,/app/jars/spark-avro_2.12-3.3.0.jar /app/pyspark_job.py"]
