# Use Python 3.9 image as base
FROM python:3.9-slim

RUN pip install confluent-kafka[avro] dash plotly numpy

WORKDIR /app
COPY consumer.py .

EXPOSE 8050

CMD ["python", "consumer.py"]
