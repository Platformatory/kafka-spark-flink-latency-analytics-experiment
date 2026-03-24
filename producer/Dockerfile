# Dockerfile to run producer
FROM python:3.9-slim

WORKDIR /app

COPY producer.py .

RUN pip install confluent-kafka[avro]

CMD ["python", "producer.py"]
