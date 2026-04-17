#!/bin/bash

# HDFS Data Storage Simulation
# This script simulates the HDFS data storage process

echo "=== HDFS Data Storage Simulation ==="
echo

# Simulate NameNode
echo "1. NameNode Processing:"
echo "   - File: music_streaming_data.csv (500MB)"
echo "   - Block size: 128MB"
echo "   - Replication factor: 3"
echo

# Calculate blocks
file_size=500
block_size=128
num_blocks=$(( (file_size + block_size - 1) / block_size ))
echo "   - Number of blocks needed: $num_blocks"
echo

# Simulate block assignment
echo "2. Block Assignment:"
for ((i=1; i<=num_blocks; i++))
do
    block_id="blk_$(printf "%010d" $i)"
    echo "   Block $i: $block_id"
    echo "   - Primary: datanode1"
    echo "   - Replica 1: datanode2"
    echo "   - Replica 2: datanode3"
    echo
done

# Simulate data transfer
echo "3. Data Transfer Pipeline:"
echo "   Client → DataNode1 → DataNode2 → DataNode3"
echo
echo "   Transferring blocks..."

for ((i=1; i<=num_blocks; i++))
do
    echo "   - Block $i: Transferring 128MB..."
    sleep 0.1
    echo "     ✓ Stored on DataNode1"
    echo "     ✓ Replicated to DataNode2"
    echo "     ✓ Replicated to DataNode3"
    echo
done

# Simulate metadata update
echo "4. Metadata Update:"
echo "   - Updating NameNode namespace..."
echo "   - Recording block locations..."
echo "   - Writing to edits log..."
echo

# Simulate verification
echo "5. Verification:"
echo "   - Checking block integrity..."
echo "   - Verifying replication..."
echo "   - All blocks successfully stored!"
echo

echo "=== File Storage Complete ==="
echo "File 'music_streaming_data.csv' stored across $num_blocks blocks"
echo "Total storage used: $((num_blocks * 128 * 3)) MB (including replication)"
echo "Available for access via HDFS API"