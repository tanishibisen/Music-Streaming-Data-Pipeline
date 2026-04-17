#!/bin/bash

# Upload Structured Data to HDFS
# This script uploads CSV and JSON files to HDFS

echo "Starting structured data upload to HDFS..."

# Wait for HDFS to be ready
sleep 10

# Create directories in HDFS
docker exec namenode hdfs dfs -mkdir -p /data/structured/songs
docker exec namenode hdfs dfs -mkdir -p /data/structured/users
docker exec namenode hdfs dfs -mkdir -p /data/structured/listening_history

# Upload CSV files
if [ -f "../11_data_ingestion/songs.csv" ]; then
    docker exec namenode hdfs dfs -put ../11_data_ingestion/songs.csv /data/structured/songs/
    echo "Uploaded songs.csv"
fi

if [ -f "../11_data_ingestion/users.csv" ]; then
    docker exec namenode hdfs dfs -put ../11_data_ingestion/users.csv /data/structured/users/
    echo "Uploaded users.csv"
fi

if [ -f "../11_data_ingestion/listening_history.csv" ]; then
    docker exec namenode hdfs dfs -put ../11_data_ingestion/listening_history.csv /data/structured/listening_history/
    echo "Uploaded listening_history.csv"
fi

# Create sample structured data if files don't exist
echo "Creating sample structured data..."
cat > sample_songs.csv << EOF
song_id,title,artist,album,genre,duration,release_date
1,Bohemian Rhapsody,Queen,A Night at the Opera,Rock,355,1975-10-31
2,Stairway to Heaven,Led Zeppelin,Led Zeppelin IV,Rock,482,1971-11-08
3,Hotel California,Eagles,Hotel California,Rock,391,1976-02-22
4,Billie Jean,Michael Jackson,Thriller,Pop,294,1982-11-30
5,Imagine,John Lennon,Imagine,Pop,183,1971-10-11
EOF

cat > sample_users.csv << EOF
user_id,username,email,registration_date,country,subscription_type
1,john_doe,john@example.com,2023-01-15,USA,Premium
2,jane_smith,jane@example.com,2023-02-20,UK,Free
3,bob_johnson,bob@example.com,2023-03-10,CA,Premium
4,alice_williams,alice@example.com,2023-04-05,AU,Student
5,charlie_brown,charlie@example.com,2023-05-12,DE,Free
EOF

# Upload sample data
docker exec namenode hdfs dfs -put sample_songs.csv /data/structured/songs/
docker exec namenode hdfs dfs -put sample_users.csv /data/structured/users/

# Verify upload
echo "Verifying upload..."
docker exec namenode hdfs dfs -ls /data/structured/songs/
docker exec namenode hdfs dfs -ls /data/structured/users/

echo "Structured data upload completed!"