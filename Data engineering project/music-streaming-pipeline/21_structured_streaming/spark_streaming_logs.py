"""
Spark Structured Streaming: Real-time Log Processing
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, window, count, countDistinct, avg, max, min, \
    split, regexp_extract, to_timestamp, current_timestamp, expr
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType, TimestampType
import time
import json

def create_spark_session():
    """Create Spark session for structured streaming"""
    return SparkSession.builder \
        .appName("StructuredStreamingLogs") \
        .config("spark.sql.streaming.checkpointLocation", "/tmp/structured_streaming_checkpoint") \
        .config("spark.sql.adaptive.enabled", "true") \
        .getOrCreate()

def define_log_schema():
    """Define schema for log data"""
    return StructType([
        StructField("timestamp", StringType(), True),
        StructField("level", StringType(), True),
        StructField("service", StringType(), True),
        StructField("user_id", IntegerType(), True),
        StructField("song_id", IntegerType(), True),
        StructField("action", StringType(), True),
        StructField("duration", DoubleType(), True),
        StructField("device", StringType(), True),
        StructField("country", StringType(), True),
        StructField("response_time", DoubleType(), True),
        StructField("status_code", IntegerType(), True),
        StructField("error_message", StringType(), True)
    ])

def create_sample_log_data():
    """Create sample log data for demonstration"""
    import random
    from datetime import datetime, timedelta

    logs = []

    # Generate sample logs
    base_time = datetime.now()

    actions = ["play", "pause", "skip", "like", "dislike", "share"]
    services = ["streaming-api", "recommendation-engine", "user-service", "payment-service"]
    levels = ["INFO", "WARN", "ERROR"]
    devices = ["mobile", "desktop", "tablet", "smart_tv"]
    countries = ["USA", "UK", "Canada", "Australia", "Germany", "France"]

    for i in range(1000):
        log_time = base_time + timedelta(seconds=random.randint(0, 3600))  # Within last hour

        log_entry = {
            "timestamp": log_time.isoformat(),
            "level": random.choice(levels + ["INFO"] * 8),  # Mostly INFO
            "service": random.choice(services),
            "user_id": random.randint(1, 1000),
            "song_id": random.randint(1, 100) if random.random() > 0.1 else None,
            "action": random.choice(actions) if random.random() > 0.2 else None,
            "duration": round(random.uniform(10, 500), 2) if random.random() > 0.3 else None,
            "device": random.choice(devices),
            "country": random.choice(countries),
            "response_time": round(random.uniform(0.1, 5.0), 3),
            "status_code": random.choice([200, 201, 400, 401, 404, 500] + [200] * 10),  # Mostly 200
            "error_message": random.choice([
                "Connection timeout",
                "Invalid credentials",
                "Song not found",
                "Payment failed",
                None
            ]) if random.random() > 0.8 else None
        }
        logs.append(log_entry)

    return logs

def write_logs_to_file(logs, filename="streaming_logs.json"):
    """Write sample logs to file for streaming"""
    with open(filename, 'w') as f:
        for log in logs:
            f.write(json.dumps(log) + '\n')
    print(f"Written {len(logs)} log entries to {filename}")

def process_streaming_logs(spark):
    """Process streaming logs with various transformations"""

    # Read streaming data from file source (for demo)
    # In production, this would be from Kafka, socket, etc.
    streaming_df = spark.readStream \
        .format("json") \
        .schema(define_log_schema()) \
        .option("maxFilesPerTrigger", 1) \
        .load("streaming_logs.json")

    # Add processing timestamp
    processed_df = streaming_df.withColumn("processing_time", current_timestamp())

    # Parse timestamp
    processed_df = processed_df.withColumn(
        "event_timestamp",
        to_timestamp(col("timestamp"))
    )

    print("=== Streaming DataFrame Schema ===")
    processed_df.printSchema()

    # 1. Real-time error monitoring
    error_stream = processed_df.filter(col("level") == "ERROR") \
        .withWatermark("event_timestamp", "1 minute") \
        .groupBy(
            window(col("event_timestamp"), "1 minute"),
            col("service")
        ) \
        .agg(count("*").alias("error_count"))

    # 2. User activity monitoring
    user_activity = processed_df.filter(col("user_id").isNotNull()) \
        .withWatermark("event_timestamp", "2 minutes") \
        .groupBy(
            window(col("event_timestamp"), "5 minutes"),
            col("user_id"),
            col("action")
        ) \
        .agg(count("*").alias("action_count"))

    # 3. Service performance monitoring
    service_performance = processed_df \
        .withWatermark("event_timestamp", "1 minute") \
        .groupBy(
            window(col("event_timestamp"), "2 minutes"),
            col("service")
        ) \
        .agg(
            count("*").alias("request_count"),
            avg("response_time").alias("avg_response_time"),
            max("response_time").alias("max_response_time"),
            min("response_time").alias("min_response_time")
        )

    # 4. Geographic activity
    geo_activity = processed_df.filter(col("action").isNotNull()) \
        .withWatermark("event_timestamp", "2 minutes") \
        .groupBy(
            window(col("event_timestamp"), "10 minutes"),
            col("country"),
            col("action")
        ) \
        .agg(count("*").alias("activity_count"))

    # 5. Device usage analytics
    device_analytics = processed_df \
        .withWatermark("event_timestamp", "1 minute") \
        .groupBy(
            window(col("event_timestamp"), "5 minutes"),
            col("device")
        ) \
        .agg(
            count("*").alias("usage_count"),
            countDistinct("user_id").alias("unique_users")
        )

    return {
        "error_monitoring": error_stream,
        "user_activity": user_activity,
        "service_performance": service_performance,
        "geo_activity": geo_activity,
        "device_analytics": device_analytics
    }

def start_streaming_queries(streams, spark):
    """Start streaming queries with console output"""

    queries = []

    # Error monitoring query
    error_query = streams["error_monitoring"].writeStream \
        .outputMode("update") \
        .format("console") \
        .option("truncate", "false") \
        .queryName("error_monitoring") \
        .start()

    queries.append(("Error Monitoring", error_query))

    # Service performance query
    performance_query = streams["service_performance"].writeStream \
        .outputMode("update") \
        .format("console") \
        .option("truncate", "false") \
        .queryName("service_performance") \
        .start()

    queries.append(("Service Performance", performance_query))

    # User activity query (sample)
    user_activity_query = streams["user_activity"] \
        .filter(col("action_count") > 1) \
        .writeStream \
        .outputMode("update") \
        .format("console") \
        .option("truncate", "false") \
        .queryName("user_activity") \
        .start()

    queries.append(("User Activity", user_activity_query))

    # Geographic activity query
    geo_query = streams["geo_activity"].writeStream \
        .outputMode("update") \
        .format("console") \
        .option("truncate", "false") \
        .queryName("geo_activity") \
        .start()

    queries.append(("Geographic Activity", geo_query))

    return queries

def demonstrate_streaming_operations(spark):
    """Demonstrate various streaming operations"""

    print("=== Spark Structured Streaming Demonstration ===")

    # Create sample data
    print("Creating sample log data...")
    logs = create_sample_log_data()
    write_logs_to_file(logs)

    # Process streaming data
    streams = process_streaming_logs(spark)

    # Start streaming queries
    print("Starting streaming queries...")
    queries = start_streaming_queries(streams, spark)

    print("\nStreaming queries started. Waiting for data processing...")
    print("Queries running:")
    for name, query in queries:
        print(f"  - {name}: {query.status}")

    # Let it run for a short time
    try:
        time.sleep(10)  # Run for 10 seconds

        # Check query status
        print("\nQuery Status:")
        for name, query in queries:
            status = query.status
            print(f"  {name}: {status.get('message', 'Running')}")

    except KeyboardInterrupt:
        print("\nStopping streaming queries...")

    finally:
        # Stop all queries
        for name, query in queries:
            print(f"Stopping {name}...")
            query.stop()

        print("All streaming queries stopped.")

def demonstrate_windowing_concepts():
    """Explain windowing concepts used in structured streaming"""

    print("\n=== Windowing Concepts in Structured Streaming ===")

    concepts = {
        "Tumbling Windows": {
            "description": "Fixed-size, non-overlapping windows",
            "use_case": "Count errors per minute",
            "example": "window(col('timestamp'), '1 minute')"
        },

        "Sliding Windows": {
            "description": "Fixed-size windows that slide by a smaller interval",
            "use_case": "Moving averages over time",
            "example": "window(col('timestamp'), '10 minutes', '5 minutes')"
        },

        "Session Windows": {
            "description": "Dynamic windows based on activity gaps",
            "use_case": "User sessions with inactivity gaps",
            "example": "session_window(col('timestamp'), '5 minutes')"
        },

        "Watermarking": {
            "description": "Handles late-arriving data in event-time processing",
            "use_case": "Ensure bounded state in aggregations",
            "example": ".withWatermark('event_timestamp', '10 minutes')"
        }
    }

    for concept, details in concepts.items():
        print(f"\n{concept}:")
        print(f"  Description: {details['description']}")
        print(f"  Use Case: {details['use_case']}")
        print(f"  Example: {details['example']}")

def main():
    """Main function"""
    print("Spark Structured Streaming: Real-time Log Processing")

    spark = create_spark_session()

    try:
        # Explain concepts
        demonstrate_windowing_concepts()

        # Run streaming demonstration
        demonstrate_streaming_operations(spark)

        print("\n=== Demonstration Completed ===")
        print("Key concepts demonstrated:")
        print("- Reading streaming data from files")
        print("- Schema definition and parsing")
        print("- Windowed aggregations (tumbling, sliding)")
        print("- Watermarking for late data")
        print("- Multiple streaming queries")
        print("- Real-time error monitoring")
        print("- Service performance tracking")
        print("- User activity analysis")

    except Exception as e:
        print(f"Error in streaming demonstration: {e}")
        raise

    finally:
        spark.stop()

if __name__ == "__main__":
    main()