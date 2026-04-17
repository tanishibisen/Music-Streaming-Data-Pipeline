# Kafka Basics: Producer-Consumer Pipeline

This directory contains scripts and code to set up a basic Kafka producer-consumer pipeline for music streaming events.

## Prerequisites
- Docker and Docker Compose
- Python 3.x with kafka-python library

## Setup Instructions

1. Start Kafka cluster:
```bash
docker-compose up -d
```

2. Wait for Kafka to be ready (about 30 seconds)

3. Install Python dependencies:
```bash
pip install kafka-python
```

4. Run the producer:
```bash
python kafka_producer.py
```

5. Run the consumer (in another terminal):
```bash
python kafka_consumer.py
```

## Files
- `docker-compose.yml`: Kafka cluster configuration
- `kafka_producer.py`: Python producer script
- `kafka_consumer.py`: Python consumer script
- `kafka_admin.py`: Administrative operations
- `README.md`: This file