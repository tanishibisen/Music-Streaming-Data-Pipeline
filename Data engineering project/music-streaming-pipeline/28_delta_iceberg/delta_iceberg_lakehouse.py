"""
Delta Lake and Apache Iceberg: Data Lakehouse Implementation
"""

import pandas as pd
import json
import os
import logging
from datetime import datetime, timedelta
from typing import Dict, List, Optional, Any
import shutil

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class DeltaLakeManager:
    """Manage Delta Lake tables for data versioning and ACID transactions"""

    def __init__(self, base_path: str):
        """
        Initialize Delta Lake manager

        Args:
            base_path: Base directory for Delta tables
        """
        self.base_path = base_path
        os.makedirs(base_path, exist_ok=True)

        try:
            from delta import DeltaTable
            self.delta_available = True
            logger.info("Delta Lake support available")
        except ImportError:
            logger.warning("Delta Lake not available. Install with: pip install delta-spark")
            self.delta_available = False

    def create_delta_table(self, table_name: str, data: pd.DataFrame,
                          partition_cols: Optional[List[str]] = None) -> bool:
        """Create a new Delta table"""
        if not self.delta_available:
            return False

        try:
            from pyspark.sql import SparkSession

            # Initialize Spark with Delta support
            spark = SparkSession.builder \
                .appName("DeltaLakeDemo") \
                .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
                .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
                .getOrCreate()

            # Convert pandas to Spark DataFrame
            spark_df = spark.createDataFrame(data)

            # Create Delta table
            table_path = os.path.join(self.base_path, table_name)

            if partition_cols:
                spark_df.write \
                    .format("delta") \
                    .partitionBy(*partition_cols) \
                    .save(table_path)
            else:
                spark_df.write \
                    .format("delta") \
                    .save(table_path)

            logger.info(f"Created Delta table: {table_name} with {len(data)} records")
            return True

        except Exception as e:
            logger.error(f"Failed to create Delta table: {e}")
            return False

    def append_to_delta_table(self, table_name: str, new_data: pd.DataFrame) -> bool:
        """Append data to existing Delta table"""
        if not self.delta_available:
            return False

        try:
            from pyspark.sql import SparkSession

            spark = SparkSession.builder \
                .appName("DeltaLakeDemo") \
                .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
                .getOrCreate()

            spark_df = spark.createDataFrame(new_data)
            table_path = os.path.join(self.base_path, table_name)

            spark_df.write \
                .format("delta") \
                .mode("append") \
                .save(table_path)

            logger.info(f"Appended {len(new_data)} records to {table_name}")
            return True

        except Exception as e:
            logger.error(f"Failed to append to Delta table: {e}")
            return False

    def update_delta_table(self, table_name: str, updates: Dict[str, Any],
                          condition: str) -> bool:
        """Update records in Delta table"""
        if not self.delta_available:
            return False

        try:
            from pyspark.sql import SparkSession
            from delta import DeltaTable

            spark = SparkSession.builder \
                .appName("DeltaLakeDemo") \
                .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
                .getOrCreate()

            table_path = os.path.join(self.base_path, table_name)
            delta_table = DeltaTable.forPath(spark, table_path)

            # Build update condition
            update_expr = [f"{col} = '{val}'" if isinstance(val, str) else f"{col} = {val}"
                          for col, val in updates.items()]

            delta_table.update(
                condition=condition,
                set={col: val for col, val in updates.items()}
            )

            logger.info(f"Updated records in {table_name} where {condition}")
            return True

        except Exception as e:
            logger.error(f"Failed to update Delta table: {e}")
            return False

    def delete_from_delta_table(self, table_name: str, condition: str) -> bool:
        """Delete records from Delta table"""
        if not self.delta_available:
            return False

        try:
            from pyspark.sql import SparkSession
            from delta import DeltaTable

            spark = SparkSession.builder \
                .appName("DeltaLakeDemo") \
                .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
                .getOrCreate()

            table_path = os.path.join(self.base_path, table_name)
            delta_table = DeltaTable.forPath(spark, table_path)

            delta_table.delete(condition)

            logger.info(f"Deleted records from {table_name} where {condition}")
            return True

        except Exception as e:
            logger.error(f"Failed to delete from Delta table: {e}")
            return False

    def read_delta_table(self, table_name: str, version: Optional[int] = None) -> pd.DataFrame:
        """Read data from Delta table"""
        if not self.delta_available:
            return pd.DataFrame()

        try:
            from pyspark.sql import SparkSession

            spark = SparkSession.builder \
                .appName("DeltaLakeDemo") \
                .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
                .getOrCreate()

            table_path = os.path.join(self.base_path, table_name)

            if version is not None:
                # Read specific version
                df = spark.read \
                    .format("delta") \
                    .option("versionAsOf", version) \
                    .load(table_path)
            else:
                # Read latest version
                df = spark.read.format("delta").load(table_path)

            pandas_df = df.toPandas()
            logger.info(f"Read {len(pandas_df)} records from {table_name}")
            return pandas_df

        except Exception as e:
            logger.error(f"Failed to read Delta table: {e}")
            return pd.DataFrame()

    def get_table_history(self, table_name: str) -> pd.DataFrame:
        """Get version history of Delta table"""
        if not self.delta_available:
            return pd.DataFrame()

        try:
            from pyspark.sql import SparkSession
            from delta import DeltaTable

            spark = SparkSession.builder \
                .appName("DeltaLakeDemo") \
                .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
                .getOrCreate()

            table_path = os.path.join(self.base_path, table_name)
            delta_table = DeltaTable.forPath(spark, table_path)

            history_df = delta_table.history().toPandas()
            logger.info(f"Retrieved {len(history_df)} history records for {table_name}")
            return history_df

        except Exception as e:
            logger.error(f"Failed to get table history: {e}")
            return pd.DataFrame()

    def optimize_delta_table(self, table_name: str) -> bool:
        """Optimize Delta table (bin-packing and Z-ordering)"""
        if not self.delta_available:
            return False

        try:
            from pyspark.sql import SparkSession

            spark = SparkSession.builder \
                .appName("DeltaLakeDemo") \
                .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
                .getOrCreate()

            table_path = os.path.join(self.base_path, table_name)

            # Optimize table
            spark.sql(f"OPTIMIZE '{table_path}'")

            logger.info(f"Optimized Delta table: {table_name}")
            return True

        except Exception as e:
            logger.error(f"Failed to optimize Delta table: {e}")
            return False

class IcebergManager:
    """Manage Apache Iceberg tables for data versioning and analytics"""

    def __init__(self, warehouse_path: str, catalog_type: str = "hive"):
        """
        Initialize Iceberg manager

        Args:
            warehouse_path: Path to Iceberg warehouse
            catalog_type: Catalog type (hive, hadoop, etc.)
        """
        self.warehouse_path = warehouse_path
        os.makedirs(warehouse_path, exist_ok=True)

        try:
            # Iceberg requires Spark with Iceberg support
            from pyspark.sql import SparkSession
            self.spark = SparkSession.builder \
                .appName("IcebergDemo") \
                .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions") \
                .config("spark.sql.catalog.spark_catalog", "org.apache.iceberg.spark.SparkSessionCatalog") \
                .config("spark.sql.catalog.spark_catalog.type", "hive") \
                .config("spark.sql.catalog.spark_catalog.warehouse", warehouse_path) \
                .getOrCreate()

            self.iceberg_available = True
            logger.info("Apache Iceberg support available")

        except ImportError:
            logger.warning("Iceberg not available. Requires Spark with Iceberg jars")
            self.iceberg_available = False
            self.spark = None

    def create_iceberg_table(self, table_name: str, data: pd.DataFrame,
                           partition_spec: Optional[str] = None) -> bool:
        """Create a new Iceberg table"""
        if not self.iceberg_available:
            return False

        try:
            spark_df = self.spark.createDataFrame(data)

            # Create table
            create_sql = f"""
            CREATE TABLE {table_name} (
                {', '.join([f'{col} {self._get_spark_type(dtype)}' for col, dtype in data.dtypes.items()])}
            )
            USING iceberg
            """

            if partition_spec:
                create_sql += f" PARTITIONED BY ({partition_spec})"

            self.spark.sql(create_sql)

            # Insert data
            spark_df.writeTo(table_name).append()

            logger.info(f"Created Iceberg table: {table_name} with {len(data)} records")
            return True

        except Exception as e:
            logger.error(f"Failed to create Iceberg table: {e}")
            return False

    def append_to_iceberg_table(self, table_name: str, new_data: pd.DataFrame) -> bool:
        """Append data to Iceberg table"""
        if not self.iceberg_available:
            return False

        try:
            spark_df = self.spark.createDataFrame(new_data)
            spark_df.writeTo(table_name).append()

            logger.info(f"Appended {len(new_data)} records to {table_name}")
            return True

        except Exception as e:
            logger.error(f"Failed to append to Iceberg table: {e}")
            return False

    def read_iceberg_table(self, table_name: str, snapshot_id: Optional[int] = None) -> pd.DataFrame:
        """Read data from Iceberg table"""
        if not self.iceberg_available:
            return pd.DataFrame()

        try:
            if snapshot_id:
                # Read specific snapshot
                df = self.spark.read \
                    .option("snapshot-id", snapshot_id) \
                    .table(table_name)
            else:
                # Read latest snapshot
                df = self.spark.table(table_name)

            pandas_df = df.toPandas()
            logger.info(f"Read {len(pandas_df)} records from {table_name}")
            return pandas_df

        except Exception as e:
            logger.error(f"Failed to read Iceberg table: {e}")
            return pd.DataFrame()

    def get_table_snapshots(self, table_name: str) -> pd.DataFrame:
        """Get snapshots for Iceberg table"""
        if not self.iceberg_available:
            return pd.DataFrame()

        try:
            snapshots_df = self.spark.sql(f"SELECT * FROM {table_name}.snapshots").toPandas()
            logger.info(f"Retrieved {len(snapshots_df)} snapshots for {table_name}")
            return snapshots_df

        except Exception as e:
            logger.error(f"Failed to get table snapshots: {e}")
            return pd.DataFrame()

    def optimize_iceberg_table(self, table_name: str) -> bool:
        """Optimize Iceberg table (compaction, etc.)"""
        if not self.iceberg_available:
            return False

        try:
            # Rewrite data files for optimization
            self.spark.sql(f"CALL spark_catalog.system.rewrite_data_files('{table_name}')")

            logger.info(f"Optimized Iceberg table: {table_name}")
            return True

        except Exception as e:
            logger.error(f"Failed to optimize Iceberg table: {e}")
            return False

    def _get_spark_type(self, pandas_dtype) -> str:
        """Convert pandas dtype to Spark SQL type"""
        if pandas_dtype == 'int64':
            return 'BIGINT'
        elif pandas_dtype == 'float64':
            return 'DOUBLE'
        elif pandas_dtype == 'bool':
            return 'BOOLEAN'
        else:
            return 'STRING'

def create_sample_data():
    """Create sample data for lakehouse demonstration"""
    os.makedirs('/tmp/lakehouse_demo', exist_ok=True)

    # Create users data
    users_data = []
    for i in range(1000):
        user = {
            'user_id': f'user_{i+1:04d}',
            'username': f'user_{i+1}',
            'email': f'user_{i+1}@example.com',
            'country': ['USA', 'UK', 'Canada', 'Australia', 'Germany'][i % 5],
            'registration_date': (datetime.now() - timedelta(days=i % 365)).isoformat(),
            'subscription_type': ['free', 'premium', 'student'][i % 3],
            'is_active': (i % 10) != 0  # 90% active users
        }
        users_data.append(user)

    users_df = pd.DataFrame(users_data)

    # Create listening events data
    events_data = []
    for i in range(50000):
        event = {
            'event_id': f'event_{i+1:06d}',
            'user_id': f'user_{(i % 1000) + 1:04d}',
            'song_id': f'song_{(i % 100) + 1:03d}',
            'timestamp': (datetime.now() - timedelta(minutes=i % 10000)).isoformat(),
            'duration_played': 30 + (i % 270),  # 30-300 seconds
            'device_type': ['mobile', 'desktop', 'tablet'][i % 3],
            'country': ['USA', 'UK', 'Canada', 'Australia', 'Germany'][i % 5],
            'completion_rate': round(0.1 + (i % 90) / 100, 2)  # 0.1-1.0
        }
        events_data.append(event)

    events_df = pd.DataFrame(events_data)

    # Save to CSV for reference
    users_df.to_csv('/tmp/lakehouse_demo/users.csv', index=False)
    events_df.to_csv('/tmp/lakehouse_demo/events.csv', index=False)

    logger.info(f"Created sample data: {len(users_data)} users, {len(events_data)} events")

    return users_df, events_df

def demonstrate_delta_lake():
    """Demonstrate Delta Lake capabilities"""

    print("=== Delta Lake Demonstration ===\n")

    # Create sample data
    users_df, events_df = create_sample_data()

    # Initialize Delta manager
    delta_manager = DeltaLakeManager('/tmp/delta_lake')

    print("1. Creating Delta Tables:")
    print("   - Users table (partitioned by country)")
    print("   - Events table (partitioned by date and country)")

    # Create users table
    success = delta_manager.create_delta_table(
        'users',
        users_df,
        partition_cols=['country']
    )
    print(f"   Users table created: {success}")

    # Create events table with date partitioning
    events_df['date'] = pd.to_datetime(events_df['timestamp']).dt.date
    success = delta_manager.create_delta_table(
        'events',
        events_df,
        partition_cols=['date', 'country']
    )
    print(f"   Events table created: {success}")

    print("\n2. Data Operations:")

    # Append new data
    new_users = pd.DataFrame([{
        'user_id': 'user_1001',
        'username': 'new_user',
        'email': 'new@example.com',
        'country': 'France',
        'registration_date': datetime.now().isoformat(),
        'subscription_type': 'premium',
        'is_active': True
    }])

    success = delta_manager.append_to_delta_table('users', new_users)
    print(f"   Appended new user: {success}")

    # Update data
    success = delta_manager.update_delta_table(
        'users',
        {'subscription_type': 'premium'},
        "user_id = 'user_0001'"
    )
    print(f"   Updated user subscription: {success}")

    # Delete data
    success = delta_manager.delete_from_delta_table(
        'users',
        "is_active = false"
    )
    print(f"   Deleted inactive users: {success}")

    print("\n3. Versioning and Time Travel:")

    # Read current version
    current_data = delta_manager.read_delta_table('users')
    print(f"   Current users count: {len(current_data)}")

    # Get history
    history = delta_manager.get_table_history('users')
    if not history.empty:
        print(f"   Table versions: {len(history)}")
        print("   Latest operations:")
        for _, row in history.head(3).iterrows():
            print(f"     - {row['operation']}: {row['timestamp']}")

    print("\n4. Optimization:")
    success = delta_manager.optimize_delta_table('users')
    print(f"   Table optimization: {success}")

    print("\nDelta Lake Features Demonstrated:")
    print("- ACID transactions")
    print("- Schema enforcement")
    print("- Time travel")
    print("- Unified batch and streaming")
    print("- Automatic file management")

def demonstrate_iceberg():
    """Demonstrate Apache Iceberg capabilities"""

    print("\n=== Apache Iceberg Demonstration ===\n")

    # Create sample data
    users_df, events_df = create_sample_data()

    # Initialize Iceberg manager
    iceberg_manager = IcebergManager('/tmp/iceberg_warehouse')

    print("1. Creating Iceberg Tables:")
    print("   - Users table (partitioned by country)")
    print("   - Events table (partitioned by date)")

    # Create users table
    success = iceberg_manager.create_iceberg_table(
        'users',
        users_df,
        partition_spec='country'
    )
    print(f"   Users table created: {success}")

    # Create events table
    events_df['date'] = pd.to_datetime(events_df['timestamp']).dt.date.astype(str)
    success = iceberg_manager.create_iceberg_table(
        'events',
        events_df,
        partition_spec='date'
    )
    print(f"   Events table created: {success}")

    print("\n2. Data Operations:")

    # Append new data
    new_events = pd.DataFrame([{
        'event_id': 'event_050001',
        'user_id': 'user_0001',
        'song_id': 'song_001',
        'timestamp': datetime.now().isoformat(),
        'duration_played': 180,
        'device_type': 'mobile',
        'country': 'USA',
        'completion_rate': 0.95,
        'date': datetime.now().date().isoformat()
    }])

    success = iceberg_manager.append_to_iceberg_table('events', new_events)
    print(f"   Appended new event: {success}")

    print("\n3. Snapshot Management:")

    # Get snapshots
    snapshots = iceberg_manager.get_table_snapshots('events')
    if not snapshots.empty:
        print(f"   Table snapshots: {len(snapshots)}")
        print("   Latest snapshots:")
        for _, row in snapshots.head(3).iterrows():
            print(f"     - ID: {row.get('snapshot_id', 'N/A')}, Time: {row.get('committed_at', 'N/A')}")

    print("\n4. Time Travel Queries:")

    # Read current data
    current_data = iceberg_manager.read_iceberg_table('events')
    print(f"   Current events count: {len(current_data)}")

    # Read from specific snapshot (if available)
    if not snapshots.empty:
        snapshot_id = snapshots.iloc[0].get('snapshot_id')
        if snapshot_id:
            historical_data = iceberg_manager.read_iceberg_table('events', snapshot_id)
            print(f"   Historical events count: {len(historical_data)}")

    print("\n5. Optimization:")
    success = iceberg_manager.optimize_iceberg_table('events')
    print(f"   Table optimization: {success}")

    print("\nApache Iceberg Features Demonstrated:")
    print("- Schema evolution")
    print("- Hidden partitioning")
    print("- Snapshot isolation")
    print("- Incremental processing")
    print("- Cross-engine compatibility")

def create_lakehouse_pipeline():
    """Create complete lakehouse pipeline"""

    pipeline_code = '''
from delta_lake_manager import DeltaLakeManager
from iceberg_manager import IcebergManager
import pandas as pd
import json
from datetime import datetime, timedelta
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class DataLakehouse:
    """
    Unified data lakehouse implementation supporting both Delta Lake and Iceberg
    """

    def __init__(self, base_path: str, use_delta: bool = True):
        """
        Initialize data lakehouse

        Args:
            base_path: Base path for lakehouse data
            use_delta: Whether to use Delta Lake (True) or Iceberg (False)
        """
        self.base_path = base_path
        self.use_delta = use_delta

        if use_delta:
            self.manager = DeltaLakeManager(base_path)
            self.table_format = "Delta Lake"
        else:
            self.manager = IcebergManager(f"{base_path}/iceberg_warehouse")
            self.table_format = "Apache Iceberg"

        # Metadata tracking
        self.metadata = {
            'created_at': datetime.now().isoformat(),
            'table_format': self.table_format,
            'tables': {},
            'operations_log': []
        }

        logger.info(f"Initialized {self.table_format} lakehouse at {base_path}")

    def create_table(self, table_name: str, data: pd.DataFrame,
                    partition_cols: Optional[List[str]] = None) -> bool:
        """Create a new table in the lakehouse"""
        try:
            if self.use_delta:
                success = self.manager.create_delta_table(table_name, data, partition_cols)
            else:
                partition_spec = ', '.join(partition_cols) if partition_cols else None
                success = self.manager.create_iceberg_table(table_name, data, partition_spec)

            if success:
                self.metadata['tables'][table_name] = {
                    'created_at': datetime.now().isoformat(),
                    'record_count': len(data),
                    'columns': list(data.columns),
                    'partition_cols': partition_cols or []
                }

                self._log_operation('CREATE_TABLE', table_name, {'record_count': len(data)})

            return success

        except Exception as e:
            logger.error(f"Failed to create table {table_name}: {e}")
            return False

    def ingest_data(self, table_name: str, data: pd.DataFrame) -> bool:
        """Ingest data into existing table"""
        try:
            if self.use_delta:
                success = self.manager.append_to_delta_table(table_name, data)
            else:
                success = self.manager.append_to_iceberg_table(table_name, data)

            if success:
                self.metadata['tables'][table_name]['record_count'] += len(data)
                self._log_operation('INGEST_DATA', table_name, {'record_count': len(data)})

            return success

        except Exception as e:
            logger.error(f"Failed to ingest data into {table_name}: {e}")
            return False

    def query_table(self, table_name: str, version: Optional[int] = None) -> pd.DataFrame:
        """Query table data"""
        try:
            if self.use_delta:
                df = self.manager.read_delta_table(table_name, version)
            else:
                df = self.manager.read_iceberg_table(table_name, version)

            self._log_operation('QUERY_TABLE', table_name, {'version': version})
            return df

        except Exception as e:
            logger.error(f"Failed to query table {table_name}: {e}")
            return pd.DataFrame()

    def get_table_history(self, table_name: str) -> pd.DataFrame:
        """Get table version history"""
        try:
            if self.use_delta:
                history = self.manager.get_table_history(table_name)
            else:
                history = self.manager.get_table_snapshots(table_name)

            return history

        except Exception as e:
            logger.error(f"Failed to get history for {table_name}: {e}")
            return pd.DataFrame()

    def optimize_table(self, table_name: str) -> bool:
        """Optimize table performance"""
        try:
            if self.use_delta:
                success = self.manager.optimize_delta_table(table_name)
            else:
                success = self.manager.optimize_iceberg_table(table_name)

            if success:
                self._log_operation('OPTIMIZE_TABLE', table_name)

            return success

        except Exception as e:
            logger.error(f"Failed to optimize table {table_name}: {e}")
            return False

    def get_metadata(self) -> Dict[str, Any]:
        """Get lakehouse metadata"""
        return self.metadata

    def _log_operation(self, operation: str, table_name: str, details: Optional[Dict] = None):
        """Log operation for audit trail"""
        log_entry = {
            'timestamp': datetime.now().isoformat(),
            'operation': operation,
            'table': table_name,
            'details': details or {}
        }

        self.metadata['operations_log'].append(log_entry)

    def save_metadata(self):
        """Save metadata to disk"""
        metadata_file = f"{self.base_path}/lakehouse_metadata.json"
        with open(metadata_file, 'w') as f:
            json.dump(self.metadata, f, indent=2)

        logger.info(f"Metadata saved to {metadata_file}")

def run_lakehouse_demo():
    """
    Run complete lakehouse demonstration
    """

    print("=== Data Lakehouse Demonstration ===\\n")

    # Create lakehouse with Delta Lake
    lakehouse = DataLakehouse('/tmp/music_lakehouse', use_delta=True)

    # Create sample data
    users_data = [
        {'user_id': 'user_001', 'name': 'Alice', 'country': 'USA', 'subscription': 'premium'},
        {'user_id': 'user_002', 'name': 'Bob', 'country': 'UK', 'subscription': 'free'},
        {'user_id': 'user_003', 'name': 'Charlie', 'country': 'Canada', 'subscription': 'premium'}
    ]

    songs_data = [
        {'song_id': 'song_001', 'title': 'Bohemian Rhapsody', 'artist': 'Queen', 'genre': 'Rock'},
        {'song_id': 'song_002', 'title': 'Stairway to Heaven', 'artist': 'Led Zeppelin', 'genre': 'Rock'},
        {'song_id': 'song_003', 'title': 'Imagine', 'artist': 'John Lennon', 'genre': 'Pop'}
    ]

    events_data = [
        {'event_id': 'evt_001', 'user_id': 'user_001', 'song_id': 'song_001', 'timestamp': datetime.now().isoformat(), 'duration': 180},
        {'event_id': 'evt_002', 'user_id': 'user_002', 'song_id': 'song_002', 'timestamp': datetime.now().isoformat(), 'duration': 240},
        {'event_id': 'evt_003', 'user_id': 'user_001', 'song_id': 'song_003', 'timestamp': datetime.now().isoformat(), 'duration': 150}
    ]

    users_df = pd.DataFrame(users_data)
    songs_df = pd.DataFrame(songs_data)
    events_df = pd.DataFrame(events_data)

    # Create tables
    print("Creating tables...")
    lakehouse.create_table('users', users_df, partition_cols=['country'])
    lakehouse.create_table('songs', songs_df, partition_cols=['genre'])
    lakehouse.create_table('events', events_df, partition_cols=['user_id'])

    # Ingest additional data
    print("Ingesting additional data...")
    new_events = pd.DataFrame([
        {'event_id': 'evt_004', 'user_id': 'user_003', 'song_id': 'song_001', 'timestamp': datetime.now().isoformat(), 'duration': 200}
    ])
    lakehouse.ingest_data('events', new_events)

    # Query data
    print("Querying data...")
    events_data = lakehouse.query_table('events')
    print(f"Total events: {len(events_data)}")

    # Get history
    print("Checking table history...")
    history = lakehouse.get_table_history('events')
    print(f"Table versions: {len(history)}")

    # Optimize tables
    print("Optimizing tables...")
    lakehouse.optimize_table('events')

    # Save metadata
    lakehouse.save_metadata()

    print("\\nLakehouse operations completed successfully!")

    # Show metadata summary
    metadata = lakehouse.get_metadata()
    print(f"\\nLakehouse Summary:")
    print(f"- Format: {metadata['table_format']}")
    print(f"- Tables: {len(metadata['tables'])}")
    print(f"- Operations: {len(metadata['operations_log'])}")

    return lakehouse

if __name__ == "__main__":
    lakehouse = run_lakehouse_demo()
'''

    with open('lakehouse_pipeline.py', 'w') as f:
        f.write(pipeline_code.strip())

    print("Created lakehouse pipeline: lakehouse_pipeline.py")

if __name__ == "__main__":
    demonstrate_delta_lake()
    demonstrate_iceberg()
    create_lakehouse_pipeline()

    print("\n=== Key Takeaways ===")
    print("1. Delta Lake: ACID transactions, time travel, unified batch/streaming")
    print("2. Apache Iceberg: Schema evolution, cross-engine compatibility, advanced partitioning")
    print("3. Both provide:")
    print("   - Data versioning and snapshots")
    print("   - Schema enforcement")
    print("   - Performance optimization")
    print("   - Integration with Spark ecosystem")
    print("4. Choose Delta Lake for:")
    print("   - Simpler operations")
    print("   - Strong consistency requirements")
    print("   - Databricks integration")
    print("5. Choose Iceberg for:")
    print("   - Multi-engine support")
    print("   - Advanced schema evolution")
    print("   - Open table format flexibility")
    print("6. Lakehouse architecture combines best of data lakes and warehouses")