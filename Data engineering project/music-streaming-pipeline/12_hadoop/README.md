# Hadoop Setup and Data Upload

This directory contains scripts and configurations to set up a local Hadoop HDFS cluster and upload data.

## Prerequisites
- Docker and Docker Compose installed
- At least 4GB RAM available for containers

## Setup Instructions

1. Start the Hadoop cluster:
```bash
docker-compose up -d
```

2. Check cluster status:
```bash
docker-compose ps
```

3. Access Hadoop UI:
- NameNode: http://localhost:9870
- ResourceManager: http://localhost:8088

4. Upload data using the provided scripts

## Files
- `docker-compose.yml`: Hadoop cluster configuration
- `upload_data.sh`: Script to upload structured data
- `upload_unstructured.sh`: Script to upload unstructured data
- `sample_data/`: Directory with sample data files