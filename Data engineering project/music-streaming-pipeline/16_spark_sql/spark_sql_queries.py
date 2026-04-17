"""
Spark SQL: Query Large Dataset
This script demonstrates Spark SQL operations on music streaming data.
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, sum, avg, desc, to_date, year, month, \
    rank, dense_rank, row_number
from pyspark.sql.window import Window
import time

def create_spark_session():
    """Create Spark session with Hive support"""
    return SparkSession.builder \
        .appName("SparkSQLMusicAnalysis") \
        .config("spark.sql.adaptive.enabled", "true") \
        .enableHiveSupport() \
        .getOrCreate()

def create_sample_data(spark):
    """Create sample music streaming data"""
    # Songs data
    songs_data = [
        (1, "Bohemian Rhapsody", "Queen", "Rock", 355, "1975-10-31", 1500000),
        (2, "Stairway to Heaven", "Led Zeppelin", "Rock", 482, "1971-11-08", 2000000),
        (3, "Hotel California", "Eagles", "Rock", 391, "1976-02-22", 1800000),
        (4, "Billie Jean", "Michael Jackson", "Pop", 294, "1982-11-30", 1200000),
        (5, "Imagine", "John Lennon", "Pop", 183, "1971-10-11", 1000000),
        (6, "Smells Like Teen Spirit", "Nirvana", "Rock", 301, "1991-09-10", 2500000),
        (7, "Wonderwall", "Oasis", "Rock", 258, "1995-10-30", 2200000),
        (8, "Hey Jude", "The Beatles", "Rock", 431, "1968-08-26", 1900000),
        (9, "Let It Be", "The Beatles", "Pop", 243, "1970-03-06", 1700000),
        (10, "Yesterday", "The Beatles", "Pop", 125, "1965-09-13", 1600000)
    ]

    songs_df = spark.createDataFrame(songs_data,
        ["song_id", "title", "artist", "genre", "duration", "release_date", "play_count"])

    # Users data
    users_data = [
        (1, "john_doe", "USA", "Premium", "2023-01-15"),
        (2, "jane_smith", "UK", "Free", "2023-02-20"),
        (3, "bob_johnson", "Canada", "Premium", "2023-03-10"),
        (4, "alice_williams", "Australia", "Student", "2023-04-05"),
        (5, "charlie_brown", "Germany", "Free", "2023-05-12")
    ]

    users_df = spark.createDataFrame(users_data,
        ["user_id", "username", "country", "subscription_type", "registration_date"])

    # Listening history data (larger dataset)
    import random
    from datetime import datetime, timedelta

    listening_data = []
    base_date = datetime(2023, 1, 1)

    for i in range(10000):  # 10k records for demo
        user_id = random.randint(1, 5)
        song_id = random.randint(1, 10)
        play_date = base_date + timedelta(days=random.randint(0, 364))
        play_duration = random.uniform(30, 500)  # seconds
        device = random.choice(["mobile", "desktop", "tablet"])

        listening_data.append((i+1, user_id, song_id, play_date, play_duration, device))

    listening_df = spark.createDataFrame(listening_data,
        ["history_id", "user_id", "song_id", "play_date", "play_duration", "device"])

    return songs_df, users_df, listening_df

def create_temp_views(spark, songs_df, users_df, listening_df):
    """Create temporary views for SQL queries"""
    songs_df.createOrReplaceTempView("songs")
    users_df.createOrReplaceTempView("users")
    listening_df.createOrReplaceTempView("listening_history")

    print("Temporary views created: songs, users, listening_history")

def basic_sql_queries(spark):
    """Demonstrate basic SQL queries"""
    print("=== Basic SQL Queries ===")

    # SELECT all songs
    print("1. All songs:")
    spark.sql("SELECT * FROM songs LIMIT 5").show()

    # SELECT with WHERE
    print("2. Rock songs:")
    spark.sql("SELECT title, artist FROM songs WHERE genre = 'Rock'").show()

    # SELECT with ORDER BY
    print("3. Top 5 songs by play count:")
    spark.sql("""
        SELECT title, artist, play_count
        FROM songs
        ORDER BY play_count DESC
        LIMIT 5
    """).show()

    # SELECT with GROUP BY
    print("4. Songs by genre:")
    spark.sql("""
        SELECT genre, COUNT(*) as song_count, AVG(play_count) as avg_plays
        FROM songs
        GROUP BY genre
    """).show()

def join_queries(spark):
    """Demonstrate JOIN operations"""
    print("\n=== JOIN Queries ===")

    # INNER JOIN
    print("1. User listening history with song details:")
    spark.sql("""
        SELECT u.username, s.title, s.artist, l.play_date, l.play_duration
        FROM listening_history l
        INNER JOIN users u ON l.user_id = u.user_id
        INNER JOIN songs s ON l.song_id = s.song_id
        LIMIT 10
    """).show()

    # LEFT JOIN
    print("2. All users with their listening count:")
    spark.sql("""
        SELECT u.username, u.country, COUNT(l.history_id) as total_listens
        FROM users u
        LEFT JOIN listening_history l ON u.user_id = l.user_id
        GROUP BY u.user_id, u.username, u.country
        ORDER BY total_listens DESC
    """).show()

    # CROSS JOIN (be careful with large datasets!)
    print("3. User-song combinations (sample):")
    spark.sql("""
        SELECT u.username, s.title
        FROM users u
        CROSS JOIN songs s
        LIMIT 10
    """).show()

def aggregation_queries(spark):
    """Demonstrate aggregation queries"""
    print("\n=== Aggregation Queries ===")

    # Basic aggregations
    print("1. Listening statistics by user:")
    spark.sql("""
        SELECT u.username,
               COUNT(l.history_id) as total_plays,
               SUM(l.play_duration) as total_duration,
               AVG(l.play_duration) as avg_session
        FROM users u
        LEFT JOIN listening_history l ON u.user_id = l.user_id
        GROUP BY u.user_id, u.username
        ORDER BY total_plays DESC
    """).show()

    # Advanced aggregations
    print("2. Song popularity by genre:")
    spark.sql("""
        SELECT s.genre,
               COUNT(DISTINCT s.song_id) as unique_songs,
               COUNT(l.history_id) as total_plays,
               AVG(l.play_duration) as avg_play_duration
        FROM songs s
        LEFT JOIN listening_history l ON s.song_id = l.song_id
        GROUP BY s.genre
        ORDER BY total_plays DESC
    """).show()

def window_function_queries(spark):
    """Demonstrate window functions"""
    print("\n=== Window Function Queries ===")

    # ROW_NUMBER
    print("1. Rank songs by play count within genre:")
    spark.sql("""
        SELECT title, artist, genre, play_count,
               ROW_NUMBER() OVER (PARTITION BY genre ORDER BY play_count DESC) as genre_rank
        FROM songs
    """).show()

    # RANK and DENSE_RANK
    print("2. Overall song ranking:")
    spark.sql("""
        SELECT title, artist, play_count,
               RANK() OVER (ORDER BY play_count DESC) as rank,
               DENSE_RANK() OVER (ORDER BY play_count DESC) as dense_rank
        FROM songs
    """).show()

    # Running totals
    print("3. Running total of play counts:")
    spark.sql("""
        SELECT title, artist, play_count,
               SUM(play_count) OVER (ORDER BY play_count DESC) as running_total
        FROM songs
    """).show()

def subquery_examples(spark):
    """Demonstrate subqueries"""
    print("\n=== Subquery Examples ===")

    # Subquery in WHERE clause
    print("1. Songs with above average play count:")
    spark.sql("""
        SELECT title, artist, play_count
        FROM songs
        WHERE play_count > (SELECT AVG(play_count) FROM songs)
        ORDER BY play_count DESC
    """).show()

    # Correlated subquery
    print("2. Users with more plays than average for their country:")
    spark.sql("""
        SELECT u.username, u.country, COUNT(l.history_id) as user_plays
        FROM users u
        LEFT JOIN listening_history l ON u.user_id = l.user_id
        GROUP BY u.user_id, u.username, u.country
        HAVING COUNT(l.history_id) > (
            SELECT AVG(country_plays)
            FROM (
                SELECT u2.country, COUNT(l2.history_id) as country_plays
                FROM users u2
                LEFT JOIN listening_history l2 ON u2.user_id = l2.user_id
                GROUP BY u2.country
            ) country_avg
            WHERE country_avg.country = u.country
        )
    """).show()

def performance_optimization(spark):
    """Demonstrate performance optimization techniques"""
    print("\n=== Performance Optimization ===")

    # Create partitioned table (simulate)
    print("1. Creating partitioned view by month:")
    spark.sql("""
        CREATE OR REPLACE TEMP VIEW listening_history_partitioned AS
        SELECT *,
               YEAR(play_date) as year,
               MONTH(play_date) as month
        FROM listening_history
    """)

    # Query with partition pruning
    print("2. Querying specific month (partition pruning):")
    start_time = time.time()
    result = spark.sql("""
        SELECT COUNT(*) as plays_in_jan
        FROM listening_history_partitioned
        WHERE year = 2023 AND month = 1
    """).collect()
    query_time = time.time() - start_time
    print(f"Query completed in {query_time:.3f} seconds")
    result[0].show()

    # Cache frequently used data
    print("3. Caching songs table:")
    spark.sql("CACHE TABLE songs")
    print("Songs table cached")

    # Query cached data
    start_time = time.time()
    cached_result = spark.sql("SELECT COUNT(*) FROM songs").collect()
    cached_time = time.time() - start_time
    print(f"Cached query completed in {cached_time:.3f} seconds")

def main():
    """Main function"""
    print("Spark SQL: Query Large Dataset")

    spark = create_spark_session()

    try:
        # Create sample data
        songs_df, users_df, listening_df = create_sample_data(spark)

        # Create temporary views
        create_temp_views(spark, songs_df, users_df, listening_df)

        # Execute various SQL queries
        basic_sql_queries(spark)
        join_queries(spark)
        aggregation_queries(spark)
        window_function_queries(spark)
        subquery_examples(spark)
        performance_optimization(spark)

        print("\n=== Spark SQL Queries Completed ===")

    except Exception as e:
        print(f"Error: {e}")
        raise
    finally:
        spark.stop()

if __name__ == "__main__":
    main()