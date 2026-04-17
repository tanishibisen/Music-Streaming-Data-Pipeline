"""
Spark Basics: Process Large Dataset
This script demonstrates basic Spark operations on a large music streaming dataset.
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, countDistinct, avg, sum, desc, to_date, year, month
import time

def create_spark_session():
    """Create and configure Spark session"""
    return SparkSession.builder \
        .appName("MusicStreamingAnalysis") \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
        .getOrCreate()

def generate_sample_data(spark, num_records=1000000):
    """Generate sample music streaming data"""
    import random
    from datetime import datetime, timedelta

    # Sample data lists
    songs = [
        (1, "Bohemian Rhapsody", "Queen", "Rock", 355),
        (2, "Stairway to Heaven", "Led Zeppelin", "Rock", 482),
        (3, "Hotel California", "Eagles", "Rock", 391),
        (4, "Billie Jean", "Michael Jackson", "Pop", 294),
        (5, "Imagine", "John Lennon", "Pop", 183),
        (6, "Smells Like Teen Spirit", "Nirvana", "Rock", 301),
        (7, "Wonderwall", "Oasis", "Rock", 258),
        (8, "Hey Jude", "The Beatles", "Rock", 431),
        (9, "Let It Be", "The Beatles", "Pop", 243),
        (10, "Yesterday", "The Beatles", "Pop", 125)
    ]

    users = [f"user_{i}" for i in range(1, 10001)]
    countries = ["USA", "UK", "Canada", "Australia", "Germany", "France", "Japan", "Brazil"]

    # Generate listening history
    data = []
    base_date = datetime(2023, 1, 1)

    for i in range(num_records):
        user_id = random.choice(users)
        song = random.choice(songs)
        song_id, title, artist, genre, duration = song

        # Random date within 2023
        days_offset = random.randint(0, 364)
        play_date = base_date + timedelta(days=days_offset)

        # Random play duration (70-100% of song duration)
        play_duration = random.uniform(0.7, 1.0) * duration

        country = random.choice(countries)
        device = random.choice(["mobile", "desktop", "tablet"])

        data.append((user_id, song_id, title, artist, genre, play_date, play_duration, country, device))

    # Create DataFrame
    columns = ["user_id", "song_id", "title", "artist", "genre", "play_date", "play_duration", "country", "device"]
    return spark.createDataFrame(data, columns)

def basic_analysis(df):
    """Perform basic analysis operations"""
    print("=== Basic Spark Analysis ===")

    # Count total records
    total_records = df.count()
    print(f"Total records: {total_records:,}")

    # Count distinct users
    distinct_users = df.select("user_id").distinct().count()
    print(f"Distinct users: {distinct_users:,}")

    # Count distinct songs
    distinct_songs = df.select("song_id").distinct().count()
    print(f"Distinct songs: {distinct_songs:,}")

    # Most popular songs
    print("\nTop 5 most played songs:")
    popular_songs = df.groupBy("title", "artist") \
        .agg(count("*").alias("play_count")) \
        .orderBy(desc("play_count")) \
        .limit(5)

    popular_songs.show(truncate=False)

    # Genre distribution
    print("\nGenre distribution:")
    genre_dist = df.groupBy("genre") \
        .agg(count("*").alias("count")) \
        .orderBy(desc("count"))

    genre_dist.show()

    # Country distribution
    print("\nTop countries by plays:")
    country_dist = df.groupBy("country") \
        .agg(count("*").alias("play_count")) \
        .orderBy(desc("play_count")) \
        .limit(5)

    country_dist.show()

    # Average play duration by genre
    print("\nAverage play duration by genre:")
    avg_duration = df.groupBy("genre") \
        .agg(avg("play_duration").alias("avg_duration")) \
        .orderBy(desc("avg_duration"))

    avg_duration.show()

def advanced_analysis(df):
    """Perform advanced analysis with aggregations"""
    print("\n=== Advanced Analysis ===")

    # Convert play_date to date type
    df_with_date = df.withColumn("play_date", to_date(col("play_date")))

    # Monthly plays by genre
    print("Monthly plays by genre:")
    monthly_genre = df_with_date \
        .withColumn("year", year("play_date")) \
        .withColumn("month", month("play_date")) \
        .groupBy("year", "month", "genre") \
        .agg(count("*").alias("monthly_plays")) \
        .orderBy("year", "month", desc("monthly_plays"))

    monthly_genre.show(10)

    # User engagement analysis
    print("\nUser engagement (plays per user):")
    user_engagement = df.groupBy("user_id") \
        .agg(
            count("*").alias("total_plays"),
            sum("play_duration").alias("total_duration"),
            avg("play_duration").alias("avg_session_duration")
        ) \
        .orderBy(desc("total_plays")) \
        .limit(10)

    user_engagement.show()

    # Device usage analysis
    print("\nDevice usage distribution:")
    device_usage = df.groupBy("device") \
        .agg(
            count("*").alias("total_plays"),
            countDistinct("user_id").alias("unique_users")
        )

    device_usage.show()

def performance_metrics(df):
    """Demonstrate performance optimization techniques"""
    print("\n=== Performance Metrics ===")

    # Cache the DataFrame for repeated operations
    print("Caching DataFrame...")
    df_cached = df.cache()

    # Trigger cache
    start_time = time.time()
    count_before = df_cached.count()
    cache_time = time.time() - start_time
    print(".2f")

    # Perform operations on cached data
    start_time = time.time()
    result = df_cached.groupBy("genre").agg(count("*").alias("count")).collect()
    operation_time = time.time() - start_time
    print(".2f")

    # Show partitioning info
    print(f"\nDataFrame partitions: {df_cached.rdd.getNumPartitions()}")

    # Repartition for better performance
    df_repartitioned = df_cached.repartition(8)
    print(f"Repartitioned to: {df_repartitioned.rdd.getNumPartitions()} partitions")

def main():
    """Main function to run the Spark job"""
    print("Starting Spark Basics Job...")

    # Create Spark session
    spark = create_spark_session()
    print(f"Spark version: {spark.version}")

    try:
        # Generate sample data
        print("\nGenerating sample data...")
        df = generate_sample_data(spark, num_records=100000)  # Smaller for demo

        # Show schema
        print("\nDataFrame Schema:")
        df.printSchema()

        # Show sample data
        print("\nSample Data:")
        df.show(5, truncate=False)

        # Basic analysis
        basic_analysis(df)

        # Advanced analysis
        advanced_analysis(df)

        # Performance metrics
        performance_metrics(df)

        print("\n=== Spark Job Completed Successfully ===")

    except Exception as e:
        print(f"Error in Spark job: {e}")
        raise
    finally:
        spark.stop()

if __name__ == "__main__":
    main()