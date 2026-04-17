# HDFS Architecture: NameNode, DataNode, and Data Storage Simulation

## HDFS Architecture Overview

Hadoop Distributed File System (HDFS) is designed to store very large files across multiple machines in a cluster. It provides high-throughput access to data and is fault-tolerant.

### Key Components

#### 1. NameNode
The NameNode is the master daemon that maintains and manages the file system namespace and regulates access to files by clients.

**Responsibilities:**
- Stores metadata about files and directories (file names, permissions, locations)
- Maintains the file system tree and metadata for all files/directories
- Knows the DataNodes on which all blocks for a given file are stored
- Manages file system operations like opening, closing, renaming files/directories
- Manages block replication and placement

**Key Files:**
- `fsimage`: Contains the complete file system namespace
- `edits`: Contains a log of changes to the file system
- Stored in: `/hadoop/dfs/name/current/`

#### 2. DataNode
DataNodes are the worker nodes that store the actual data blocks.

**Responsibilities:**
- Store actual data in blocks (default 128MB or 256MB)
- Perform read/write operations on blocks
- Perform block creation, deletion, and replication
- Send heartbeats to NameNode every 3 seconds
- Send block reports to NameNode (list of all blocks stored)
- Handle client requests for data

**Storage Location:** `/hadoop/dfs/data/current/`

#### 3. Secondary NameNode
- Performs periodic checkpoints of the file system
- Merges `fsimage` and `edits` files to prevent `edits` from growing too large
- Creates checkpoints but doesn't replace the primary NameNode

## Data Storage and Replication

### Block Storage
- Files are divided into blocks (default: 128MB)
- Each block is stored as a separate file on DataNodes
- Block size is configurable per file
- Blocks are replicated across multiple DataNodes (default: 3 replicas)

### Replication Strategy
- First replica: Placed on the same node as the client (if possible)
- Second replica: Placed on a different rack
- Third replica: Placed on the same rack as the second replica, different node
- Ensures data availability and fault tolerance

### Data Integrity
- Checksums are calculated for each block
- DataNodes verify checksums during reads
- Corrupt blocks are automatically re-replicated

## Architecture Diagram

```
Client
  │
  ▼
NameNode (Master)
  │
  ├── Manages Metadata
  ├── File System Namespace
  └── Block Locations
  │
  ▼
DataNodes (Workers)
  ├── Block 1 (Replica 1)
  ├── Block 1 (Replica 2)
  ├── Block 2 (Replica 1)
  └── Block 2 (Replica 2)
```

## Failure Handling

### NameNode Failure
- Single point of failure in standard HDFS
- High Availability (HA) can be configured with:
  - Active/Standby NameNodes
  - Shared storage for `fsimage` and `edits`
  - Automatic failover

### DataNode Failure
- NameNode detects missing heartbeats
- Missing blocks are re-replicated from other replicas
- Failed DataNode is removed from the cluster

## HDFS Commands

```bash
# List files
hdfs dfs -ls /

# Create directory
hdfs dfs -mkdir /data

# Upload file
hdfs dfs -put local_file.txt /data/

# Download file
hdfs dfs -get /data/file.txt local_file.txt

# View file content
hdfs dfs -cat /data/file.txt

# Check disk usage
hdfs dfs -du -h /

# Set replication factor
hdfs dfs -setrep -w 2 /data/file.txt
```

## Simulation: Data Storage Process

Let's simulate how HDFS stores a file:

1. **File Upload Request**
   - Client requests to store "song.mp3" (500MB)

2. **NameNode Processing**
   - Calculates blocks needed: 500MB / 128MB = 4 blocks (approximately)
   - Assigns block IDs: blk_1, blk_2, blk_3, blk_4
   - Determines DataNode locations for replication

3. **Data Transfer**
   - Client streams data to first DataNode for each block
   - DataNodes replicate blocks to other assigned nodes
   - Pipeline: Client → DataNode1 → DataNode2 → DataNode3

4. **Metadata Update**
   - NameNode updates namespace with file information
   - Records block locations in memory and edits log

5. **Confirmation**
   - Client receives success confirmation
   - File is now stored across the cluster with replication