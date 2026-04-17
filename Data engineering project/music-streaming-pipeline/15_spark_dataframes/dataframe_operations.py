"""
Spark DataFrames: Transformations and Actions
This script demonstrates various DataFrame transformations and actions on music streaming data.
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when, lit, concat, upper, lower, length, \
    substring, regexp_replace, split, array_contains, explode, collect_list, \
    collect_set, count, countDistinct, desc, sum as sum_, avg, min, max, stddev, variance, \
    row_number, rank, dense_rank, lag, lead
from pyspark.sql.window import Window
import pyspark.sql.functions as F

def create_spark_session():
    """Create Spark session"""
    return SparkSession.builder \
        .appName("DataFrameTransformations") \
        .getOrCreate()

def create_sample_data(spark):
    """Create sample music streaming data"""
    data = [
        (1, "Bohemian Rhapsody", "Queen", "Rock", 355, "1975-10-31", 1500000, ["classic", "rock", "opera"]),
        (2, "Stairway to Heaven", "Led Zeppelin", "Rock", 482, "1971-11-08", 2000000, ["classic", "rock", "guitar"]),
        (3, "Hotel California", "Eagles", "Rock", 391, "1976-02-22", 1800000, ["classic", "rock", "70s"]),
        (4, "Billie Jean", "Michael Jackson", "Pop", 294, "1982-11-30", 1200000, ["pop", "dance", "80s"]),
        (5, "Imagine", "John Lennon", "Pop", 183, "1971-10-11", 1000000, ["peace", "piano", "classic"]),
        (6, "Smells Like Teen Spirit", "Nirvana", "Rock", 301, "1991-09-10", 2500000, ["grunge", "rock", "90s"]),
        (7, "Wonderwall", "Oasis", "Rock", 258, "1995-10-30", 2200000, ["britpop", "rock", "90s"]),
        (8, "Hey Jude", "The Beatles", "Rock", 431, "1968-08-26", 1900000, ["classic", "rock", "60s"]),
        (9, "Let It Be", "The Beatles", "Pop", 243, "1970-03-06", 1700000, ["classic", "pop", "peace"]),
        (10, "Yesterday", "The Beatles", "Pop", 125, "1965-09-13", 1600000, ["classic", "pop", "melancholy"])
    ]

    columns = ["song_id", "title", "artist", "genre", "duration", "release_date", "play_count", "tags"]
    return spark.createDataFrame(data, columns)

def basic_transformations(df):
    """Demonstrate basic DataFrame transformations"""
    print("=== Basic Transformations ===")

    # Select specific columns
    selected = df.select("title", "artist", "genre")
    print("Selected columns:")
    selected.show(3)

    # Filter data
    rock_songs = df.filter(col("genre") == "Rock")
    print(f"\nRock songs: {rock_songs.count()}")

    # Add new columns
    df_with_year = df.withColumn("release_year", substring(col("release_date"), 1, 4).cast("int"))
    print("\nWith release year:")
    df_with_year.select("title", "release_year").show(3)

    # Rename columns
    renamed = df.withColumnRenamed("play_count", "total_plays")
    print("\nRenamed column:")
    renamed.select("title", "total_plays").show(3)

    return df_with_year

def conditional_transformations(df):
    """Demonstrate conditional transformations"""
    print("\n=== Conditional Transformations ===")

    # Case when statements
    categorized = df.withColumn(
        "popularity",
        when(col("play_count") > 2000000, "Very Popular")
        .when(col("play_count") > 1500000, "Popular")
        .otherwise("Moderate")
    )
    print("Popularity categories:")
    categorized.select("title", "play_count", "popularity").show()

    # Multiple conditions
    classified = df.withColumn(
        "era",
        when(col("release_date").substr(1, 4).cast("int") < 1970, "60s/Pre-70s")
        .when((col("release_date").substr(1, 4).cast("int") >= 1970) &
              (col("release_date").substr(1, 4).cast("int") < 1980), "70s")
        .when((col("release_date").substr(1, 4).cast("int") >= 1980) &
              (col("release_date").substr(1, 4).cast("int") < 1990), "80s")
        .when((col("release_date").substr(1, 4).cast("int") >= 1990) &
              (col("release_date").substr(1, 4).cast("int") < 2000), "90s")
        .otherwise("2000s+")
    )
    print("\nEra classification:")
    classified.select("title", "release_date", "era").show()

    return categorized

def string_transformations(df):
    """Demonstrate string transformations"""
    print("\n=== String Transformations ===")

    # String functions
    string_ops = df.withColumn("title_upper", upper(col("title"))) \
                   .withColumn("title_lower", lower(col("title"))) \
                   .withColumn("title_length", length(col("title"))) \
                   .withColumn("artist_initial", substring(col("artist"), 1, 1))

    print("String operations:")
    string_ops.select("title", "title_upper", "title_length", "artist_initial").show()

    # String replacement
    replaced = df.withColumn("genre_clean",
                           regexp_replace(col("genre"), "Rock", "ROCK"))
    print("\nString replacement:")
    replaced.select("title", "genre", "genre_clean").show()

    # Split and explode arrays
    split_tags = df.withColumn("tag_list", split(concat(lit("["), col("tags").cast("string"), lit("]")), ","))
    exploded = split_tags.withColumn("individual_tag", explode(col("tag_list")))
    print("\nExploded tags:")
    exploded.select("title", "individual_tag").show(10)

    return string_ops

def aggregation_transformations(df):
    """Demonstrate aggregation transformations"""
    print("\n=== Aggregation Transformations ===")

    # Group by and aggregate
    genre_stats = df.groupBy("genre").agg(
        count("*").alias("song_count"),
        sum_("play_count").alias("total_plays"),
        avg("duration").alias("avg_duration"),
        min("play_count").alias("min_plays"),
        max("play_count").alias("max_plays"),
        stddev("play_count").alias("stddev_plays")
    )
    print("Genre statistics:")
    genre_stats.show()

    # Multiple aggregations
    artist_stats = df.groupBy("artist").agg(
        count("*").alias("songs_by_artist"),
        sum_("play_count").alias("total_artist_plays"),
        collect_list("title").alias("song_titles"),
        collect_set("genre").alias("genres")
    )
    print("\nArtist statistics:")
    artist_stats.show(truncate=False)

    return genre_stats

def window_functions(df):
    """Demonstrate window functions"""
    print("\n=== Window Functions ===")

    # Define window specifications
    by_genre = Window.partitionBy("genre").orderBy(desc("play_count"))
    overall_rank = Window.orderBy(desc("play_count"))

    # Ranking functions
    ranked = df.withColumn("genre_rank", row_number().over(by_genre)) \
               .withColumn("overall_rank", rank().over(overall_rank)) \
               .withColumn("dense_rank", dense_rank().over(overall_rank))

    print("Ranking within genres:")
    ranked.select("title", "genre", "play_count", "genre_rank").show()

    print("\nOverall ranking:")
    ranked.select("title", "play_count", "overall_rank", "dense_rank").show()

    # Lag and Lead functions
    with_prev_next = df.withColumn("prev_play_count", lag("play_count").over(overall_rank)) \
                       .withColumn("next_play_count", lead("play_count").over(overall_rank))

    print("\nWith previous and next values:")
    with_prev_next.select("title", "play_count", "prev_play_count", "next_play_count").orderBy("play_count").show()

    return ranked

def actions_demo(df):
    """Demonstrate DataFrame actions"""
    print("\n=== DataFrame Actions ===")

    # Count action
    total_songs = df.count()
    print(f"Total songs: {total_songs}")

    # Collect action (be careful with large datasets!)
    top_songs = df.orderBy(desc("play_count")).limit(3).collect()
    print("\nTop 3 songs (collected):")
    for song in top_songs:
        print(f"  {song['title']} by {song['artist']}: {song['play_count']} plays")

    # Take action
    first_five = df.take(5)
    print(f"\nFirst 5 songs (taken): {[row['title'] for row in first_five]}")

    # Show action (already used throughout)
    print("\nSample show:")
    df.select("title", "artist").show(3)

    # Describe action
    print("\nDataFrame description:")
    df.select("duration", "play_count").describe().show()

def main():
    """Main function"""
    print("Spark DataFrames: Transformations and Actions")

    spark = create_spark_session()

    try:
        # Create sample data
        df = create_sample_data(spark)
        print("Original DataFrame:")
        df.show(truncate=False)

        # Apply transformations
        df_year = basic_transformations(df)
        df_categorized = conditional_transformations(df_year)
        df_strings = string_transformations(df)
        df_agg = aggregation_transformations(df)
        df_windowed = window_functions(df)

        # Demonstrate actions
        actions_demo(df)

        print("\n=== All Transformations Completed ===")

    finally:
        spark.stop()

if __name__ == "__main__":
    main()