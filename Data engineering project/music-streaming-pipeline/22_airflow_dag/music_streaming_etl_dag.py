"""
Apache Airflow DAG: Music Streaming ETL Pipeline
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator  # type: ignore[import]
from airflow.operators.bash import BashOperator  # type: ignore[import]
from airflow.operators.empty import EmptyOperator  # type: ignore[import]
from airflow.utils.dates import days_ago
from airflow.sensors.filesystem import FileSensor  # type: ignore[import]
from airflow.hooks.base import BaseHook
import pandas as pd
import sqlite3
import json
import os
import logging
from typing import Dict, List

# Default arguments for the DAG
default_args = {
    'owner': 'data_engineering_team',
    'depends_on_past': False,
    'start_date': days_ago(1),
    'email_on_failure': True,
    'email_on_retry': False,
    'retries': 3,
    'retry_delay': timedelta(minutes=5),
    'max_active_runs': 1,
    'catchup': False
}

# DAG definition
dag = DAG(
    'music_streaming_etl_pipeline',
    default_args=default_args,
    description='ETL pipeline for music streaming data',
    schedule_interval='@daily',  # Run daily
    max_active_runs=1,
    catchup=False,
    tags=['music', 'streaming', 'etl', 'data_pipeline']
)

def extract_user_data(**context):
    """Extract user data from source systems"""
    logging.info("Starting user data extraction...")

    # Simulate extracting from multiple sources
    users_data = []

    # Source 1: User registration database
    users_data.extend([
        {'user_id': 1, 'username': 'john_doe', 'email': 'john@example.com', 'country': 'USA', 'registration_date': '2023-01-15'},
        {'user_id': 2, 'username': 'jane_smith', 'email': 'jane@example.com', 'country': 'UK', 'registration_date': '2023-02-20'},
        {'user_id': 3, 'username': 'bob_wilson', 'email': 'bob@example.com', 'country': 'Canada', 'registration_date': '2023-03-10'},
    ])

    # Source 2: User profile API
    users_data.extend([
        {'user_id': 4, 'username': 'alice_brown', 'email': 'alice@example.com', 'country': 'Australia', 'registration_date': '2023-04-05'},
        {'user_id': 5, 'username': 'charlie_davis', 'email': 'charlie@example.com', 'country': 'Germany', 'registration_date': '2023-05-12'},
    ])

    # Save to temporary file
    os.makedirs('/tmp/etl_data', exist_ok=True)
    users_df = pd.DataFrame(users_data)
    users_df.to_csv('/tmp/etl_data/users_raw.csv', index=False)

    logging.info(f"Extracted {len(users_data)} user records")
    context['ti'].xcom_push(key='user_count', value=len(users_data))

    return len(users_data)

def extract_song_data(**context):
    """Extract song metadata"""
    logging.info("Starting song data extraction...")

    songs_data = [
        {'song_id': 1, 'title': 'Bohemian Rhapsody', 'artist': 'Queen', 'album': 'A Night at the Opera', 'genre': 'Rock', 'duration': 355, 'release_year': 1975},
        {'song_id': 2, 'title': 'Stairway to Heaven', 'artist': 'Led Zeppelin', 'album': 'Led Zeppelin IV', 'genre': 'Rock', 'duration': 482, 'release_year': 1971},
        {'song_id': 3, 'title': 'Hotel California', 'artist': 'Eagles', 'album': 'Hotel California', 'genre': 'Rock', 'duration': 391, 'release_year': 1976},
        {'song_id': 4, 'title': 'Imagine', 'artist': 'John Lennon', 'album': 'Imagine', 'genre': 'Pop', 'duration': 183, 'release_year': 1971},
        {'song_id': 5, 'title': 'Billie Jean', 'artist': 'Michael Jackson', 'album': 'Thriller', 'genre': 'Pop', 'duration': 294, 'release_year': 1982},
    ]

    songs_df = pd.DataFrame(songs_data)
    songs_df.to_csv('/tmp/etl_data/songs_raw.csv', index=False)

    logging.info(f"Extracted {len(songs_data)} song records")
    context['ti'].xcom_push(key='song_count', value=len(songs_data))

    return len(songs_data)

def extract_listening_events(**context):
    """Extract listening events from streaming logs"""
    logging.info("Starting listening events extraction...")

    import random
    from datetime import datetime, timedelta

    # Generate sample listening events
    events = []
    base_date = datetime.now() - timedelta(days=1)

    for i in range(1000):
        event_time = base_date + timedelta(seconds=random.randint(0, 86400))  # Random time yesterday

        event = {
            'event_id': i + 1,
            'user_id': random.randint(1, 5),
            'song_id': random.randint(1, 5),
            'timestamp': event_time.isoformat(),
            'duration_played': random.randint(10, 500),
            'device_type': random.choice(['mobile', 'desktop', 'tablet']),
            'country': random.choice(['USA', 'UK', 'Canada', 'Australia', 'Germany']),
            'session_id': f"session_{random.randint(1, 100)}"
        }
        events.append(event)

    events_df = pd.DataFrame(events)
    events_df.to_csv('/tmp/etl_data/listening_events_raw.csv', index=False)

    logging.info(f"Extracted {len(events)} listening events")
    context['ti'].xcom_push(key='event_count', value=len(events))

    return len(events)

def transform_user_data(**context):
    """Transform user data: clean, validate, enrich"""
    logging.info("Starting user data transformation...")

    users_df = pd.read_csv('/tmp/etl_data/users_raw.csv')

    # Data cleaning
    users_df['email'] = users_df['email'].str.lower().str.strip()
    users_df['username'] = users_df['username'].str.lower().str.strip()
    users_df['registration_date'] = pd.to_datetime(users_df['registration_date'])

    # Data validation
    users_df = users_df.dropna(subset=['user_id', 'email'])
    users_df = users_df.drop_duplicates(subset=['email'])

    # Data enrichment
    users_df['account_age_days'] = (pd.Timestamp.now() - users_df['registration_date']).dt.days
    users_df['is_active'] = users_df['account_age_days'] < 365  # Active if registered within last year

    # Save transformed data
    users_df.to_csv('/tmp/etl_data/users_transformed.csv', index=False)

    logging.info(f"Transformed {len(users_df)} user records")
    context['ti'].xcom_push(key='transformed_users', value=len(users_df))

    return len(users_df)

def transform_song_data(**context):
    """Transform song data: clean, categorize, enrich"""
    logging.info("Starting song data transformation...")

    songs_df = pd.read_csv('/tmp/etl_data/songs_raw.csv')

    # Data cleaning
    songs_df['title'] = songs_df['title'].str.strip()
    songs_df['artist'] = songs_df['artist'].str.strip()
    songs_df['album'] = songs_df['album'].str.strip()

    # Data enrichment
    songs_df['duration_minutes'] = songs_df['duration'] / 60
    songs_df['era'] = pd.cut(songs_df['release_year'],
                           bins=[1960, 1970, 1980, 1990, 2000, 2020],
                           labels=['60s', '70s', '80s', '90s', '2000s+'])

    # Categorize genres
    genre_mapping = {
        'Rock': 'Rock',
        'Pop': 'Pop',
        'Jazz': 'Jazz',
        'Classical': 'Classical',
        'Hip Hop': 'Hip Hop',
        'Electronic': 'Electronic'
    }
    songs_df['genre_category'] = songs_df['genre'].map(genre_mapping).fillna('Other')

    # Save transformed data
    songs_df.to_csv('/tmp/etl_data/songs_transformed.csv', index=False)

    logging.info(f"Transformed {len(songs_df)} song records")
    context['ti'].xcom_push(key='transformed_songs', value=len(songs_df))

    return len(songs_df)

def transform_listening_events(**context):
    """Transform listening events: clean, aggregate, enrich"""
    logging.info("Starting listening events transformation...")

    events_df = pd.read_csv('/tmp/etl_data/listening_events_raw.csv')

    # Data cleaning
    events_df['timestamp'] = pd.to_datetime(events_df['timestamp'])
    events_df['date'] = events_df['timestamp'].dt.date
    events_df['hour'] = events_df['timestamp'].dt.hour

    # Data validation
    events_df = events_df.dropna(subset=['user_id', 'song_id', 'timestamp'])
    events_df = events_df[events_df['duration_played'] > 0]

    # Data enrichment
    events_df['completion_rate'] = events_df.apply(
        lambda row: min(row['duration_played'] / 300, 1.0), axis=1  # Assuming 5 min songs
    )
    events_df['is_completed'] = events_df['completion_rate'] >= 0.8

    # Time-based features
    events_df['is_peak_hour'] = events_df['hour'].between(18, 23)
    events_df['day_of_week'] = events_df['timestamp'].dt.day_name()

    # Save transformed data
    events_df.to_csv('/tmp/etl_data/listening_events_transformed.csv', index=False)

    logging.info(f"Transformed {len(events_df)} listening events")
    context['ti'].xcom_push(key='transformed_events', value=len(events_df))

    return len(events_df)

def create_aggregated_metrics(**context):
    """Create aggregated metrics for analytics"""
    logging.info("Creating aggregated metrics...")

    # Load transformed data
    users_df = pd.read_csv('/tmp/etl_data/users_transformed.csv')
    songs_df = pd.read_csv('/tmp/etl_data/songs_transformed.csv')
    events_df = pd.read_csv('/tmp/etl_data/listening_events_transformed.csv')

    # User engagement metrics
    user_metrics = events_df.groupby('user_id').agg({
        'event_id': 'count',
        'duration_played': 'sum',
        'is_completed': 'mean',
        'date': 'nunique'
    }).rename(columns={
        'event_id': 'total_plays',
        'duration_played': 'total_duration',
        'is_completed': 'completion_rate',
        'date': 'active_days'
    }).reset_index()

    # Song popularity metrics
    song_metrics = events_df.groupby('song_id').agg({
        'event_id': 'count',
        'duration_played': 'sum',
        'is_completed': 'mean',
        'user_id': 'nunique'
    }).rename(columns={
        'event_id': 'total_plays',
        'duration_played': 'total_duration',
        'is_completed': 'completion_rate',
        'user_id': 'unique_listeners'
    }).reset_index()

    # Daily activity metrics
    daily_metrics = events_df.groupby('date').agg({
        'event_id': 'count',
        'user_id': 'nunique',
        'song_id': 'nunique',
        'duration_played': 'sum'
    }).rename(columns={
        'event_id': 'total_plays',
        'user_id': 'unique_users',
        'song_id': 'unique_songs',
        'duration_played': 'total_duration'
    }).reset_index()

    # Save aggregated metrics
    user_metrics.to_csv('/tmp/etl_data/user_metrics.csv', index=False)
    song_metrics.to_csv('/tmp/etl_data/song_metrics.csv', index=False)
    daily_metrics.to_csv('/tmp/etl_data/daily_metrics.csv', index=False)

    logging.info("Created aggregated metrics for users, songs, and daily activity")

def load_to_database(**context):
    """Load transformed data to SQLite database"""
    logging.info("Starting data loading to database...")

    # Create database connection
    conn = sqlite3.connect('/tmp/etl_data/music_streaming.db')

    try:
        # Load transformed data
        users_df = pd.read_csv('/tmp/etl_data/users_transformed.csv')
        songs_df = pd.read_csv('/tmp/etl_data/songs_transformed.csv')
        events_df = pd.read_csv('/tmp/etl_data/listening_events_transformed.csv')

        # Load to database
        users_df.to_sql('users', conn, if_exists='replace', index=False)
        songs_df.to_sql('songs', conn, if_exists='replace', index=False)
        events_df.to_sql('listening_events', conn, if_exists='replace', index=False)

        # Load metrics
        user_metrics_df = pd.read_csv('/tmp/etl_data/user_metrics.csv')
        song_metrics_df = pd.read_csv('/tmp/etl_data/song_metrics.csv')
        daily_metrics_df = pd.read_csv('/tmp/etl_data/daily_metrics.csv')

        user_metrics_df.to_sql('user_metrics', conn, if_exists='replace', index=False)
        song_metrics_df.to_sql('song_metrics', conn, if_exists='replace', index=False)
        daily_metrics_df.to_sql('daily_metrics', conn, if_exists='replace', index=False)

        # Create indexes for better performance
        conn.execute('CREATE INDEX IF NOT EXISTS idx_users_id ON users(user_id)')
        conn.execute('CREATE INDEX IF NOT EXISTS idx_songs_id ON songs(song_id)')
        conn.execute('CREATE INDEX IF NOT EXISTS idx_events_user ON listening_events(user_id)')
        conn.execute('CREATE INDEX IF NOT EXISTS idx_events_song ON listening_events(song_id)')
        conn.execute('CREATE INDEX IF NOT EXISTS idx_events_date ON listening_events(date)')

        conn.commit()

        logging.info("Successfully loaded all data to database")

    except Exception as e:
        logging.error(f"Error loading data to database: {e}")
        raise

    finally:
        conn.close()

def validate_data_quality(**context):
    """Validate data quality after loading"""
    logging.info("Starting data quality validation...")

    conn = sqlite3.connect('/tmp/etl_data/music_streaming.db')

    try:
        # Check row counts
        users_count = pd.read_sql('SELECT COUNT(*) as count FROM users', conn).iloc[0]['count']
        songs_count = pd.read_sql('SELECT COUNT(*) as count FROM songs', conn).iloc[0]['count']
        events_count = pd.read_sql('SELECT COUNT(*) as count FROM listening_events', conn).iloc[0]['count']

        logging.info(f"Data quality check - Users: {users_count}, Songs: {songs_count}, Events: {events_count}")

        # Check for data consistency
        orphaned_events = pd.read_sql('''
            SELECT COUNT(*) as count
            FROM listening_events le
            LEFT JOIN users u ON le.user_id = u.user_id
            LEFT JOIN songs s ON le.song_id = s.song_id
            WHERE u.user_id IS NULL OR s.song_id IS NULL
        ''', conn).iloc[0]['count']

        if orphaned_events > 0:
            logging.warning(f"Found {orphaned_events} orphaned events")

        # Check for null values in critical fields
        null_checks = pd.read_sql('''
            SELECT
                SUM(CASE WHEN user_id IS NULL THEN 1 ELSE 0 END) as null_users,
                SUM(CASE WHEN song_id IS NULL THEN 1 ELSE 0 END) as null_songs,
                SUM(CASE WHEN timestamp IS NULL THEN 1 ELSE 0 END) as null_timestamps
            FROM listening_events
        ''', conn)

        if null_checks.iloc[0].sum() > 0:
            logging.warning("Found null values in critical fields")

        # Store validation results
        validation_results = {
            'users_count': users_count,
            'songs_count': songs_count,
            'events_count': events_count,
            'orphaned_events': orphaned_events,
            'null_critical_fields': null_checks.iloc[0].sum()
        }

        context['ti'].xcom_push(key='validation_results', value=validation_results)

        logging.info("Data quality validation completed")

    except Exception as e:
        logging.error(f"Error in data quality validation: {e}")
        raise

    finally:
        conn.close()

def generate_etl_report(**context):
    """Generate ETL execution report"""
    logging.info("Generating ETL execution report...")

    # Collect metrics from XCom
    ti = context['ti']

    user_count = ti.xcom_pull(task_ids='extract_users', key='user_count')
    song_count = ti.xcom_pull(task_ids='extract_songs', key='song_count')
    event_count = ti.xcom_pull(task_ids='extract_events', key='event_count')

    transformed_users = ti.xcom_pull(task_ids='transform_users', key='transformed_users')
    transformed_songs = ti.xcom_pull(task_ids='transform_songs', key='transformed_songs')
    transformed_events = ti.xcom_pull(task_ids='transform_events', key='transformed_events')

    validation_results = ti.xcom_pull(task_ids='validate_data', key='validation_results')

    # Create report
    report = {
        'execution_time': datetime.now().isoformat(),
        'extracted_records': {
            'users': user_count,
            'songs': song_count,
            'events': event_count
        },
        'transformed_records': {
            'users': transformed_users,
            'songs': transformed_songs,
            'events': transformed_events
        },
        'data_quality': validation_results,
        'status': 'SUCCESS'
    }

    # Save report
    with open('/tmp/etl_data/etl_report.json', 'w') as f:
        json.dump(report, f, indent=2)

    logging.info("ETL report generated successfully")

# Task definitions

# Start task
start_task = EmptyOperator(
    task_id='start_etl',
    dag=dag
)

# Extraction tasks
extract_users_task = PythonOperator(
    task_id='extract_users',
    python_callable=extract_user_data,
    dag=dag
)

extract_songs_task = PythonOperator(
    task_id='extract_songs',
    python_callable=extract_song_data,
    dag=dag
)

extract_events_task = PythonOperator(
    task_id='extract_events',
    python_callable=extract_listening_events,
    dag=dag
)

# Transformation tasks
transform_users_task = PythonOperator(
    task_id='transform_users',
    python_callable=transform_user_data,
    dag=dag
)

transform_songs_task = PythonOperator(
    task_id='transform_songs',
    python_callable=transform_song_data,
    dag=dag
)

transform_events_task = PythonOperator(
    task_id='transform_events',
    python_callable=transform_listening_events,
    dag=dag
)

# Aggregation task
aggregate_metrics_task = PythonOperator(
    task_id='aggregate_metrics',
    python_callable=create_aggregated_metrics,
    dag=dag
)

# Loading task
load_data_task = PythonOperator(
    task_id='load_data',
    python_callable=load_to_database,
    dag=dag
)

# Validation task
validate_data_task = PythonOperator(
    task_id='validate_data',
    python_callable=validate_data_quality,
    dag=dag
)

# Reporting task
generate_report_task = PythonOperator(
    task_id='generate_report',
    python_callable=generate_etl_report,
    dag=dag
)

# End task
end_task = EmptyOperator(
    task_id='end_etl',
    dag=dag
)

# Task dependencies
start_task >> [extract_users_task, extract_songs_task, extract_events_task]

extract_users_task >> transform_users_task
extract_songs_task >> transform_songs_task
extract_events_task >> transform_events_task

[transform_users_task, transform_songs_task, transform_events_task] >> aggregate_metrics_task
aggregate_metrics_task >> load_data_task
load_data_task >> validate_data_task
validate_data_task >> generate_report_task
generate_report_task >> end_task