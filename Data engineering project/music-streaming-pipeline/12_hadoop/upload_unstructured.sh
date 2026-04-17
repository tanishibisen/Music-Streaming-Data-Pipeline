#!/bin/bash

# Upload Unstructured Data to HDFS
# This script uploads text files, logs, and other unstructured data

echo "Starting unstructured data upload to HDFS..."

# Wait for HDFS to be ready
sleep 10

# Create directories for unstructured data
docker exec namenode hdfs dfs -mkdir -p /data/unstructured/logs
docker exec namenode hdfs dfs -mkdir -p /data/unstructured/text
docker exec namenode hdfs dfs -mkdir -p /data/unstructured/audio_metadata

# Create sample unstructured data
echo "Creating sample unstructured data..."

# Sample log file
cat > sample_access.log << EOF
192.168.1.100 - - [01/Jan/2023:12:00:01 +0000] "GET /api/songs/1/play HTTP/1.1" 200 1024
192.168.1.101 - - [01/Jan/2023:12:00:05 +0000] "POST /api/users/login HTTP/1.1" 200 256
192.168.1.102 - - [01/Jan/2023:12:00:10 +0000] "GET /api/songs/search?q=rock HTTP/1.1" 200 512
192.168.1.100 - - [01/Jan/2023:12:00:15 +0000] "PUT /api/playlists/1 HTTP/1.1" 200 128
192.168.1.103 - - [01/Jan/2023:12:00:20 +0000] "GET /api/songs/2/play HTTP/1.1" 200 2048
EOF

# Sample text file (lyrics)
cat > sample_lyrics.txt << EOF
Bohemian Rhapsody - Queen

Is this the real life?
Is this just fantasy?
Caught in a landslide,
No escape from reality.

Open your eyes,
Look up to the skies and see,
I'm just a poor boy, I need no sympathy,
Because I'm easy come, easy go,
Little high, little low,
Anyway the wind blows doesn't really matter to me, to me.
EOF

# Sample JSON metadata
cat > sample_metadata.json << EOF
{
  "song_id": 1,
  "title": "Bohemian Rhapsody",
  "artist": "Queen",
  "album": "A Night at the Opera",
  "genre": "Rock",
  "duration": 355,
  "release_date": "1975-10-31",
  "tags": ["classic rock", "opera", "70s"],
  "audio_features": {
    "tempo": 144,
    "key": "A#",
    "mode": "minor",
    "danceability": 0.4,
    "energy": 0.7,
    "valence": 0.3
  },
  "popularity_score": 95,
  "play_count": 1500000
}
EOF

# Upload unstructured data
docker exec namenode hdfs dfs -put sample_access.log /data/unstructured/logs/
docker exec namenode hdfs dfs -put sample_lyrics.txt /data/unstructured/text/
docker exec namenode hdfs dfs -put sample_metadata.json /data/unstructured/audio_metadata/

# Create compressed version
gzip sample_access.log
docker exec namenode hdfs dfs -put sample_access.log.gz /data/unstructured/logs/

# Verify upload
echo "Verifying unstructured data upload..."
docker exec namenode hdfs dfs -ls /data/unstructured/logs/
docker exec namenode hdfs dfs -ls /data/unstructured/text/
docker exec namenode hdfs dfs -ls /data/unstructured/audio_metadata/

# Show file sizes
echo "File sizes:"
docker exec namenode hdfs dfs -du -h /data/unstructured/

echo "Unstructured data upload completed!"