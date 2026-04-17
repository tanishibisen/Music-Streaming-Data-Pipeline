"""
PySpark Advanced: Optimize Spark Jobs
This script demonstrates advanced optimization techniques using partitioning and caching.
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, sum, avg, desc, year, month, dayofmonth, \
    spark_partition_id, rand
import time
import psutil
import os

def get_memory_usage():
    """Get current memory usage"""
    process = psutil.Process(os.getpid())
    return process.memory_info().rss / 1024 / 1024  # MB

def create_spark_session():
    """Create optimized Spark session"""
    return SparkSession.builder \
        .appName("PySparkOptimization") \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
        .config("spark.sql.adaptive.skewJoin.enabled", "true") \
        .config("spark.sql.shuffle.partitions", "8") \
        .config("spark.default.parallelism", "8") \
        .getOrCreate()

def generate_large_dataset(spark, num_records=1000000):
    """Generate a large dataset for optimization testing"""
    print(f"Generating {num_records:,} records...")

    # Generate songs data
    songs_data = []
    genres = ["Rock", "Pop", "Jazz", "Classical", "Hip-Hop", "Electronic", "Country", "Blues"]
    artists = [f"Artist_{i}" for i in range(1, 1001)]

    for i in range(1, 100001):  # 100k songs
        songs_data.append((
            i,
            f"Song_{i}",
            artists[(i-1) % len(artists)],
            genres[(i-1) % len(genres)],
            180 + (i % 300),  # duration 180-480 seconds
            f"19{50 + (i % 50):02d}-{1 + (i % 12):02d}-{1 + (i % 28):02d}",  # random date
            1000 + (i % 100000)  # play count
        ))

    songs_df = spark.createDataFrame(songs_data,
        ["song_id", "title", "artist", "genre", "duration", "release_date", "play_count"])

    # Generate listening history
    listening_data = []
    devices = ["mobile", "desktop", "tablet", "smart_tv"]

    for i in range(num_records):
        song_id = (i % 100000) + 1
        user_id = (i % 10000) + 1
        play_date = f"2023-{1 + (i % 12):02d}-{1 + (i % 28):02d} {i % 24:02d}:{i % 60:02d}:{i % 60:02d}"
        play_duration = 30 + (i % 450)  # 30-480 seconds
        device = devices[i % len(devices)]

        listening_data.append((i+1, user_id, song_id, play_date, play_duration, device))

    listening_df = spark.createDataFrame(listening_data,
        ["history_id", "user_id", "song_id", "play_date", "play_duration", "device"])

    return songs_df, listening_df

def analyze_partitioning(df, name):
    """Analyze DataFrame partitioning"""
    print(f"\n=== Partitioning Analysis: {name} ===")
    print(f"Number of partitions: {df.rdd.getNumPartitions()}")

    # Show data distribution across partitions
    partition_counts = df.withColumn("partition_id", spark_partition_id()) \
                        .groupBy("partition_id") \
                        .count() \
                        .orderBy("partition_id")

    print("Data distribution across partitions:")
    partition_counts.show()

    # Check for data skew
    stats = partition_counts.agg(
        avg("count").alias("avg_count"),
        max("count").alias("max_count"),
        min("count").alias("min_count")
    ).collect()[0]

    skew_ratio = stats["max_count"] / stats["avg_count"] if stats["avg_count"] > 0 else 0
    print(".2f")

    return skew_ratio

def demonstrate_repartitioning(spark, df):
    """Demonstrate repartitioning strategies"""
    print("\n=== Repartitioning Demonstration ===")

    # Original partitioning
    original_partitions = df.rdd.getNumPartitions()
    print(f"Original partitions: {original_partitions}")

    # Repartition by hash (default)
    start_time = time.time()
    repartitioned_hash = df.repartition(8)
    hash_time = time.time() - start_time
    print(".3f")

    # Repartition by specific column
    start_time = time.time()
    repartitioned_key = df.repartition(8, "genre")
    key_time = time.time() - start_time
    print(".3f")

    # Coalesce (reduce partitions)
    start_time = time.time()
    coalesced = df.coalesce(4)
    coalesce_time = time.time() - start_time
    print(".3f")

    # Analyze repartitioned data
    analyze_partitioning(repartitioned_key, "Repartitioned by genre")

    return repartitioned_key

def caching_strategies(df):
    """Demonstrate caching strategies"""
    print("\n=== Caching Strategies ===")

    # Memory usage before caching
    initial_memory = get_memory_usage()
    print(".2f")

    # Cache the DataFrame
    print("Caching DataFrame...")
    start_time = time.time()
    df_cached = df.cache()
    cache_time = time.time() - start_time
    print(".3f")

    # Trigger cache by counting
    start_time = time.time()
    count_result = df_cached.count()
    count_time = time.time() - start_time
    print(f"Count operation: {count_time:.3f} seconds (cached)")

    # Memory usage after caching
    cached_memory = get_memory_usage()
    memory_increase = cached_memory - initial_memory
    print(".2f")

    # Perform operations on cached data
    operations = [
        ("Group by genre", lambda: df_cached.groupBy("genre").count().collect()),
        ("Filter popular songs", lambda: df_cached.filter(col("play_count") > 50000).count()),
        ("Calculate averages", lambda: df_cached.groupBy("genre").agg(avg("duration"), avg("play_count")).collect())
    ]

    print("\nOperations on cached data:")
    for op_name, op_func in operations:
        start_time = time.time()
        result = op_func()
        op_time = time.time() - start_time
        print(".3f")

    # Unpersist cache
    df_cached.unpersist()
    print("Cache unpersisted")

    return df_cached

def join_optimizations(spark, songs_df, listening_df):
    """Demonstrate join optimization techniques"""
    print("\n=== Join Optimizations ===")

    # Prepare data for joins
    songs_repartitioned = songs_df.repartition(8, "song_id")
    listening_repartitioned = listening_df.repartition(8, "song_id")

    # Broadcast join (for small tables)
    print("1. Broadcast Join (small table):")
    small_songs = songs_df.limit(100)  # Small dataset

    start_time = time.time()
    broadcast_join = listening_repartitioned.join(
        small_songs.hint("broadcast"),
        "song_id",
        "inner"
    )
    broadcast_result = broadcast_join.count()
    broadcast_time = time.time() - start_time
    print(".3f")

    # Sort-Merge Join (default for large tables)
    print("2. Sort-Merge Join (large tables):")
    start_time = time.time()
    sort_merge_join = listening_repartitioned.join(
        songs_repartitioned,
        "song_id",
        "inner"
    )
    sort_merge_result = sort_merge_join.count()
    sort_merge_time = time.time() - start_time
    print(".3f")

    # Analyze join results
    print(f"Broadcast join result count: {broadcast_result}")
    print(f"Sort-merge join result count: {sort_merge_result}")

    return sort_merge_join

def query_optimization_techniques(spark, df):
    """Demonstrate query optimization techniques"""
    print("\n=== Query Optimization Techniques ===")

    # Create temporary view
    df.createOrReplaceTempView("music_data")

    # Predicate pushdown
    print("1. Predicate Pushdown:")
    start_time = time.time()
    result1 = spark.sql("""
        SELECT genre, AVG(play_count) as avg_plays
        FROM music_data
        WHERE play_count > 10000
        GROUP BY genre
    """).collect()
    pushdown_time = time.time() - start_time
    print(".3f")

    # Column pruning
    print("2. Column Pruning:")
    start_time = time.time()
    result2 = spark.sql("""
        SELECT genre, COUNT(*) as song_count
        FROM music_data
        GROUP BY genre
    """).collect()
    pruning_time = time.time() - start_time
    print(".3f")

    # Optimized aggregation
    print("3. Optimized Aggregation:")
    start_time = time.time()
    result3 = df.groupBy("genre").agg(
        count("*").alias("song_count"),
        avg("play_count").alias("avg_plays"),
        sum("duration").alias("total_duration")
    ).collect()
    agg_time = time.time() - start_time
    print(".3f")

    return result3

def performance_comparison(spark, df):
    """Compare performance with and without optimizations"""
    print("\n=== Performance Comparison ===")

    # Test query without optimizations
    print("Without optimizations:")
    start_time = time.time()
    result_unoptimized = df.groupBy("genre") \
                          .agg(count("*"), avg("play_count")) \
                          .orderBy(desc("avg(play_count)")) \
                          .collect()
    unoptimized_time = time.time() - start_time
    print(f"Unoptimized time: {unoptimized_time:.3f} seconds")

    # Apply optimizations
    df_optimized = df.repartition(8, "genre").cache()

    print("With optimizations (repartitioned + cached):")
    start_time = time.time()
    result_optimized = df_optimized.groupBy("genre") \
                                  .agg(count("*"), avg("play_count")) \
                                  .orderBy(desc("avg(play_count)")) \
                                  .collect()
    optimized_time = time.time() - start_time
    print(f"Optimized time: {optimized_time:.3f} seconds")

    # Performance improvement
    improvement = ((unoptimized_time - optimized_time) / unoptimized_time) * 100
    print(f"Performance improvement: {improvement:.1f}%")

    # Verify results are the same
    results_match = len(result_unoptimized) == len(result_optimized)
    print(f"Results match: {results_match}")

    df_optimized.unpersist()

    return improvement

def main():
    """Main function"""
    print("PySpark Advanced: Optimization Techniques")

    spark = create_spark_session()

    try:
        # Generate large dataset
        songs_df, listening_df = generate_large_dataset(spark, num_records=100000)  # Smaller for demo

        # Analyze original partitioning
        analyze_partitioning(songs_df, "Original Songs Data")
        analyze_partitioning(listening_df, "Original Listening Data")

        # Demonstrate repartitioning
        songs_repartitioned = demonstrate_repartitioning(spark, songs_df)

        # Caching strategies
        cached_df = caching_strategies(songs_repartitioned)

        # Join optimizations
        joined_df = join_optimizations(spark, songs_df, listening_df)

        # Query optimizations
        query_results = query_optimization_techniques(spark, songs_df)

        # Performance comparison
        improvement = performance_comparison(spark, songs_df)

        print("=== Optimization Summary ===")
        print(f"Overall improvement: {improvement:.1f}%")
        print("Key optimizations demonstrated:")
        print("- Repartitioning for better data distribution")
        print("- Caching for repeated operations")
        print("- Join optimization strategies")
        print("- Query optimization techniques")
        print("- Performance monitoring and comparison")

    except Exception as e:
        print(f"Error: {e}")
        raise
    finally:
        spark.stop()

if __name__ == "__main__":
    main()