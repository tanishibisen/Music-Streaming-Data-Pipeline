"""
Airflow Advanced Features: Scheduling, Monitoring, and Retry Mechanisms
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator  # type: ignore[import]
from airflow.operators.bash import BashOperator  # type: ignore[import]
from airflow.operators.empty import EmptyOperator  # type: ignore[import]
from airflow.operators.email import EmailOperator  # type: ignore[import]
from airflow.sensors.filesystem import FileSensor  # type: ignore[import]
from airflow.sensors.external_task import ExternalTaskSensor  # type: ignore[import]
from airflow.utils.dates import days_ago
from airflow.utils.trigger_rule import TriggerRule  # type: ignore[import]
from airflow.callbacks import CallbackRequest  # type: ignore[import]
import pandas as pd
import sqlite3
import json
import os
import logging
import smtplib
import time
from email.mime.text import MIMEText
from typing import Dict, List, Any

def failure_callback(context):
    """Callback function for task failures"""
    logging.error(f"Task {context['task_instance_key_str']} failed")
    # Send alert to monitoring system
    send_alert("TASK_FAILED", context)

def success_callback(context):
    """Callback function for task successes"""
    logging.info(f"Task {context['task_instance_key_str']} succeeded")
    # Log success metrics
    log_task_metrics(context, "SUCCESS")

def retry_callback(context):
    """Callback function for task retries"""
    logging.warning(f"Task {context['task_instance_key_str']} retrying")
    # Log retry attempt
    log_task_metrics(context, "RETRY")

# Enhanced default arguments with retry and monitoring
default_args = {
    'owner': 'data_engineering_team',
    'depends_on_past': True,  # Wait for previous run to succeed
    'start_date': days_ago(1),
    'email_on_failure': True,
    'email_on_retry': True,
    'email_on_success': False,
    'retries': 3,
    'retry_delay': timedelta(minutes=5),
    'retry_exponential_backoff': True,
    'max_retry_delay': timedelta(minutes=30),
    'sla': timedelta(hours=2),  # SLA for task completion
    'execution_timeout': timedelta(hours=1),  # Max execution time
    'on_failure_callback': failure_callback,
    'on_success_callback': success_callback,
    'on_retry_callback': retry_callback
}

def send_alert(alert_type: str, context: Dict[str, Any]):
    """Send alert to monitoring system"""
    try:
        alert_data = {
            'alert_type': alert_type,
            'dag_id': context['dag'].dag_id,
            'task_id': context['task'].task_id,
            'execution_date': context['execution_date'].isoformat(),
            'timestamp': datetime.now().isoformat()
        }

        # In production, send to monitoring service (e.g., PagerDuty, Slack, etc.)
        logging.error(f"ALERT: {json.dumps(alert_data, indent=2)}")

        # Simulate sending email alert
        subject = f"Airflow Alert: {alert_type} - {context['dag'].dag_id}"
        body = f"""
        Alert Details:
        - Type: {alert_type}
        - DAG: {context['dag'].dag_id}
        - Task: {context['task'].task_id}
        - Execution Date: {context['execution_date']}
        - Timestamp: {datetime.now().isoformat()}

        Please check the Airflow UI for more details.
        """

        # Email alert (would be configured in production)
        logging.info(f"Alert email would be sent: {subject}")

    except Exception as e:
        logging.error(f"Failed to send alert: {e}")

def log_task_metrics(context: Dict[str, Any], status: str):
    """Log task execution metrics"""
    try:
        metrics = {
            'dag_id': context['dag'].dag_id,
            'task_id': context['task'].task_id,
            'execution_date': context['execution_date'].isoformat(),
            'start_date': context['ti'].start_date.isoformat() if context['ti'].start_date else None,
            'end_date': context['ti'].end_date.isoformat() if context['ti'].end_date else None,
            'duration': str(context['ti'].duration) if context['ti'].duration else None,
            'status': status,
            'try_number': context['ti'].try_number,
            'max_tries': context['ti'].max_tries,
            'timestamp': datetime.now().isoformat()
        }

        # Save metrics to file (in production, send to metrics database)
        os.makedirs('/tmp/airflow_metrics', exist_ok=True)
        metrics_file = f"/tmp/airflow_metrics/{context['dag'].dag_id}_{context['execution_date'].date()}.json"

        existing_metrics = []
        if os.path.exists(metrics_file):
            with open(metrics_file, 'r') as f:
                existing_metrics = json.load(f)

        existing_metrics.append(metrics)

        with open(metrics_file, 'w') as f:
            json.dump(existing_metrics, f, indent=2)

        logging.info(f"Logged metrics for task {context['task'].task_id}")

    except Exception as e:
        logging.error(f"Failed to log metrics: {e}")

def check_data_freshness(**context):
    """Check if source data is fresh enough for processing"""
    logging.info("Checking data freshness...")

    # Check if data files exist and are recent
    data_files = [
        '/tmp/etl_data/users_raw.csv',
        '/tmp/etl_data/songs_raw.csv',
        '/tmp/etl_data/listening_events_raw.csv'
    ]

    max_age_hours = 25  # Data should be less than 25 hours old

    for file_path in data_files:
        if not os.path.exists(file_path):
            logging.warning(f"Data file {file_path} does not exist")
            return 'skip_etl'

        file_age_hours = (datetime.now() - datetime.fromtimestamp(os.path.getmtime(file_path))).total_seconds() / 3600

        if file_age_hours > max_age_hours:
            logging.warning(f"Data file {file_path} is {file_age_hours:.1f} hours old (max allowed: {max_age_hours})")
            return 'skip_etl'

    logging.info("All data files are fresh")
    return 'extract_users'

def quality_check_data(**context):
    """Perform quality checks on extracted data"""
    logging.info("Performing data quality checks...")

    try:
        users_df = pd.read_csv('/tmp/etl_data/users_raw.csv')
        songs_df = pd.read_csv('/tmp/etl_data/songs_raw.csv')
        events_df = pd.read_csv('/tmp/etl_data/listening_events_raw.csv')

        # Quality checks
        checks_passed = True

        # Check minimum row counts
        if len(users_df) < 1:
            logging.error("Insufficient user data")
            checks_passed = False

        if len(songs_df) < 1:
            logging.error("Insufficient song data")
            checks_passed = False

        if len(events_df) < 10:
            logging.error("Insufficient event data")
            checks_passed = False

        # Check for required columns
        required_user_cols = ['user_id', 'email']
        required_song_cols = ['song_id', 'title', 'artist']
        required_event_cols = ['user_id', 'song_id', 'timestamp']

        if not all(col in users_df.columns for col in required_user_cols):
            logging.error("Missing required user columns")
            checks_passed = False

        if not all(col in songs_df.columns for col in required_song_cols):
            logging.error("Missing required song columns")
            checks_passed = False

        if not all(col in events_df.columns for col in required_event_cols):
            logging.error("Missing required event columns")
            checks_passed = False

        # Check data types and ranges
        if not pd.api.types.is_integer_dtype(users_df['user_id']):
            logging.error("user_id should be integer")
            checks_passed = False

        if (events_df['duration_played'] < 0).any():
            logging.error("Negative duration values found")
            checks_passed = False

        if checks_passed:
            logging.info("All quality checks passed")
            return 'transform_users'
        else:
            logging.error("Quality checks failed")
            return 'quality_check_failed'

    except Exception as e:
        logging.error(f"Error during quality check: {e}")
        return 'quality_check_failed'

def handle_quality_failure(**context):
    """Handle quality check failures"""
    logging.error("Data quality check failed - sending alert")
    send_alert("QUALITY_CHECK_FAILED", context)

def check_system_resources(**context):
    """Check system resources before heavy processing"""
    logging.info("Checking system resources...")

    import psutil

    # Check CPU usage
    cpu_percent = psutil.cpu_percent(interval=1)
    if cpu_percent > 80:
        logging.warning(f"High CPU usage: {cpu_percent}%")
        return 'wait_for_resources'

    # Check memory usage
    memory = psutil.virtual_memory()
    if memory.percent > 80:
        logging.warning(f"High memory usage: {memory.percent}%")
        return 'wait_for_resources'

    # Check disk space
    disk = psutil.disk_usage('/')
    if disk.percent > 90:
        logging.warning(f"Low disk space: {disk.percent}% used")
        return 'wait_for_resources'

    logging.info("System resources OK")
    return 'proceed_with_processing'

def cleanup_temp_files(**context):
    """Clean up temporary files after processing"""
    logging.info("Cleaning up temporary files...")

    temp_dir = '/tmp/etl_data'
    if os.path.exists(temp_dir):
        import shutil
        shutil.rmtree(temp_dir)
        logging.info("Cleaned up temporary ETL data")

    metrics_dir = '/tmp/airflow_metrics'
    # Keep metrics for monitoring, only clean old files
    if os.path.exists(metrics_dir):
        for file in os.listdir(metrics_dir):
            file_path = os.path.join(metrics_dir, file)
            # Remove files older than 7 days
            if os.path.getmtime(file_path) < (datetime.now().timestamp() - 7*24*3600):
                os.remove(file_path)
                logging.info(f"Removed old metrics file: {file}")

def send_completion_notification(**context):
    """Send completion notification"""
    logging.info("Sending completion notification...")

    # Get execution summary
    ti = context['ti']
    dag_run = context['dag_run']

    summary = {
        'dag_id': context['dag'].dag_id,
        'execution_date': context['execution_date'].isoformat(),
        'start_time': dag_run.start_date.isoformat() if dag_run.start_date else None,
        'end_time': datetime.now().isoformat(),
        'status': 'SUCCESS'
    }

    # In production, send to notification service
    logging.info(f"ETL Pipeline completed successfully: {json.dumps(summary, indent=2)}")

# Create DAG with advanced scheduling
dag = DAG(
    'advanced_music_streaming_etl',
    default_args=default_args,
    description='Advanced ETL pipeline with monitoring and retry mechanisms',
    schedule_interval='0 2 * * *',  # Run at 2 AM daily
    max_active_runs=1,
    catchup=False,
    tags=['music', 'streaming', 'etl', 'monitoring', 'scheduling'],
    sla_miss_callback=lambda dag, task_list, blocking_task_list, slas, blocking_tis:
        logging.error(f"SLA missed for DAG {dag.dag_id}")
)

# Sensor for external dependencies
wait_for_data_sensor = FileSensor(
    task_id='wait_for_data',
    filepath='/tmp/etl_data/',  # Wait for data directory
    fs_conn_id='fs_default',
    poke_interval=300,  # Check every 5 minutes
    timeout=3600,  # Wait up to 1 hour
    dag=dag
)

# Branching logic for data freshness
data_freshness_check = BranchPythonOperator(
    task_id='check_data_freshness',
    python_callable=check_data_freshness,
    dag=dag
)

# Skip ETL if data is stale
skip_etl_task = EmptyOperator(
    task_id='skip_etl',
    dag=dag
)

# Quality check branching
quality_check = BranchPythonOperator(
    task_id='quality_check',
    python_callable=quality_check_data,
    dag=dag
)

quality_failed_task = PythonOperator(
    task_id='quality_check_failed',
    python_callable=handle_quality_failure,
    trigger_rule=TriggerRule.ONE_SUCCESS,
    dag=dag
)

# Resource check
resource_check = BranchPythonOperator(
    task_id='check_resources',
    python_callable=check_system_resources,
    dag=dag
)

wait_resources_task = BashOperator(
    task_id='wait_for_resources',
    bash_command='sleep 300',  # Wait 5 minutes
    dag=dag
)

proceed_task = EmptyOperator(
    task_id='proceed_with_processing',
    dag=dag
)

# Import existing ETL functions (simplified for this example)
def extract_users(**context):
    logging.info("Extracting users...")
    # Simulate extraction
    time.sleep(2)

def extract_songs(**context):
    logging.info("Extracting songs...")
    time.sleep(1)

def extract_events(**context):
    logging.info("Extracting events...")
    time.sleep(3)

def transform_users(**context):
    logging.info("Transforming users...")
    time.sleep(2)

def transform_songs(**context):
    logging.info("Transforming songs...")
    time.sleep(1)

def transform_events(**context):
    logging.info("Transforming events...")
    time.sleep(2)

def load_data(**context):
    logging.info("Loading data...")
    time.sleep(3)

# ETL Tasks with enhanced error handling
extract_users_task = PythonOperator(
    task_id='extract_users',
    python_callable=extract_users,
    execution_timeout=timedelta(minutes=30),
    retry_delay=timedelta(minutes=2),
    retries=2,
    dag=dag
)

extract_songs_task = PythonOperator(
    task_id='extract_songs',
    python_callable=extract_songs,
    execution_timeout=timedelta(minutes=15),
    retry_delay=timedelta(minutes=1),
    retries=3,
    dag=dag
)

extract_events_task = PythonOperator(
    task_id='extract_events',
    python_callable=extract_events,
    execution_timeout=timedelta(minutes=45),
    retry_delay=timedelta(minutes=3),
    retries=2,
    dag=dag
)

transform_users_task = PythonOperator(
    task_id='transform_users',
    python_callable=transform_users,
    execution_timeout=timedelta(minutes=20),
    retry_delay=timedelta(minutes=2),
    retries=2,
    dag=dag
)

transform_songs_task = PythonOperator(
    task_id='transform_songs',
    python_callable=transform_songs,
    execution_timeout=timedelta(minutes=10),
    retry_delay=timedelta(minutes=1),
    retries=3,
    dag=dag
)

transform_events_task = PythonOperator(
    task_id='transform_events',
    python_callable=transform_events,
    execution_timeout=timedelta(minutes=30),
    retry_delay=timedelta(minutes=2),
    retries=2,
    dag=dag
)

load_data_task = PythonOperator(
    task_id='load_data',
    python_callable=load_data,
    execution_timeout=timedelta(minutes=60),
    retry_delay=timedelta(minutes=5),
    retries=1,
    dag=dag
)

# Monitoring and cleanup tasks
cleanup_task = PythonOperator(
    task_id='cleanup',
    python_callable=cleanup_temp_files,
    trigger_rule=TriggerRule.ALL_SUCCESS,
    dag=dag
)

notification_task = PythonOperator(
    task_id='send_notification',
    python_callable=send_completion_notification,
    trigger_rule=TriggerRule.ALL_SUCCESS,
    dag=dag
)

# Failure handling task
failure_handler = EmptyOperator(
    task_id='handle_failure',
    trigger_rule=TriggerRule.ONE_FAILED,
    dag=dag
)

# Task dependencies with complex workflow
wait_for_data_sensor >> data_freshness_check
data_freshness_check >> [extract_users_task, skip_etl_task]

# Quality checks after extraction
extract_users_task >> quality_check
extract_songs_task >> quality_check
extract_events_task >> quality_check

quality_check >> [transform_users_task, quality_failed_task]

# Resource checks before heavy processing
transform_users_task >> resource_check
transform_songs_task >> resource_check
transform_events_task >> resource_check

resource_check >> [proceed_task, wait_resources_task]
wait_resources_task >> resource_check  # Retry resource check

proceed_task >> load_data_task

# Success path
load_data_task >> [cleanup_task, notification_task]

# Failure path
[extract_users_task, extract_songs_task, extract_events_task,
 transform_users_task, transform_songs_task, transform_events_task,
 load_data_task, quality_failed_task] >> failure_handler

if __name__ == "__main__":
    print("Advanced Airflow DAG with monitoring and retry mechanisms")
    print("Features demonstrated:")
    print("- Advanced scheduling with cron expressions")
    print("- Comprehensive retry mechanisms with exponential backoff")
    print("- SLA monitoring and alerts")
    print("- Callback functions for success/failure/retry events")
    print("- Branching logic for conditional execution")
    print("- Resource monitoring before heavy tasks")
    print("- Data quality checks with failure handling")
    print("- External file sensors for dependency management")
    print("- Task timeout configurations")
    print("- Execution metrics logging")
    print("- Cleanup and notification tasks")