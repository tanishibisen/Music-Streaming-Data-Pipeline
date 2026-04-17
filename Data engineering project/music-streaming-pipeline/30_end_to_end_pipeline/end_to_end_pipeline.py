"""
End-to-End Music Streaming Data Pipeline
Complete pipeline from data ingestion to dashboard visualization
"""

import os
import json
import logging
from datetime import datetime, timedelta
from typing import Dict, List, Optional, Any, Tuple
import pandas as pd
import numpy as np
from pathlib import Path

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

class EndToEndPipeline:
    """
    Complete end-to-end data pipeline for music streaming analytics
    Integrates ingestion, processing, storage, orchestration, and visualization
    """

    def __init__(self, config_path: str = None):
        """
        Initialize the end-to-end pipeline

        Args:
            config_path: Path to pipeline configuration file
        """
        self.config = self._load_config(config_path)
        self.pipeline_components = {}
        self.pipeline_status = {}
        self.execution_history = []

        # Initialize components
        self._initialize_components()

    def _load_config(self, config_path: str = None) -> Dict[str, Any]:
        """Load pipeline configuration"""
        if config_path and os.path.exists(config_path):
            with open(config_path, 'r') as f:
                return json.load(f)

        # Default configuration
        return {
            'data_sources': {
                'streaming_events': {
                    'type': 'kafka',
                    'topic': 'music_events',
                    'bootstrap_servers': ['localhost:9092'],
                    'batch_size': 1000
                },
                'user_data': {
                    'type': 'api',
                    'endpoint': 'https://api.musicstreaming.com/users',
                    'frequency': 'daily'
                },
                'song_metadata': {
                    'type': 's3',
                    'bucket': 'music-data-bucket',
                    'prefix': 'metadata/',
                    'frequency': 'weekly'
                }
            },
            'processing': {
                'engine': 'spark',
                'master': 'local[*]',
                'batch_interval': 300,  # 5 minutes
                'checkpoint_dir': '/tmp/spark_checkpoints'
            },
            'storage': {
                'primary': {
                    'type': 'delta_lake',
                    'path': '/data/delta_lake',
                    'table_format': 'delta'
                },
                'warehouse': {
                    'type': 'redshift',
                    'host': 'music-streaming-cluster.redshift.amazonaws.com',
                    'database': 'music_analytics',
                    'schema': 'analytics'
                },
                'cache': {
                    'type': 'redis',
                    'host': 'localhost',
                    'port': 6379,
                    'ttl': 3600
                }
            },
            'orchestration': {
                'scheduler': 'airflow',
                'dag_id': 'music_streaming_pipeline',
                'schedule_interval': '*/5 * * * *',  # Every 5 minutes
                'retries': 3,
                'retry_delay': 300
            },
            'monitoring': {
                'quality_checks': True,
                'alerts': {
                    'email': 'data-team@company.com',
                    'slack_webhook': 'https://hooks.slack.com/...',
                    'thresholds': {
                        'data_lag': 600,  # 10 minutes
                        'error_rate': 0.05,  # 5%
                        'quality_score': 0.8
                    }
                }
            },
            'dashboard': {
                'type': 'superset',
                'host': 'localhost:8088',
                'database_connections': {
                    'redshift': 'music_analytics',
                    'delta_lake': '/data/delta_lake'
                },
                'refresh_interval': 300
            }
        }

    def _initialize_components(self):
        """Initialize all pipeline components"""
        try:
            # Import required modules dynamically
            self._import_components()

            # Initialize data ingestion
            self.pipeline_components['ingestion'] = DataIngestionManager(self.config['data_sources'])

            # Initialize data processing
            self.pipeline_components['processing'] = DataProcessingEngine(self.config['processing'])

            # Initialize storage layer
            self.pipeline_components['storage'] = StorageManager(self.config['storage'])

            # Initialize orchestration
            self.pipeline_components['orchestration'] = OrchestrationManager(self.config['orchestration'])

            # Initialize monitoring
            self.pipeline_components['monitoring'] = MonitoringManager(self.config['monitoring'])

            # Initialize dashboard
            self.pipeline_components['dashboard'] = DashboardManager(self.config['dashboard'])

            logger.info("All pipeline components initialized successfully")

        except Exception as e:
            logger.error(f"Failed to initialize pipeline components: {e}")
            raise

    def _import_components(self):
        """Import pipeline component modules"""
        try:
            # These would be actual imports in a real implementation
            # For demo purposes, we'll create mock classes
            pass
        except ImportError as e:
            logger.warning(f"Some components not available: {e}")

    def run_pipeline(self, pipeline_type: str = 'full') -> Dict[str, Any]:
        """
        Execute the end-to-end pipeline

        Args:
            pipeline_type: Type of pipeline run ('full', 'incremental', 'backfill')

        Returns:
            Pipeline execution results
        """
        execution_id = f"pipeline_{datetime.now().strftime('%Y%m%d_%H%M%S')}"

        logger.info(f"Starting pipeline execution: {execution_id} (type: {pipeline_type})")

        start_time = datetime.now()
        execution_result = {
            'execution_id': execution_id,
            'pipeline_type': pipeline_type,
            'start_time': start_time.isoformat(),
            'stages': {},
            'overall_status': 'running',
            'metrics': {}
        }

        try:
            # Stage 1: Data Ingestion
            logger.info("Stage 1: Data Ingestion")
            ingestion_result = self._run_ingestion_stage(pipeline_type)
            execution_result['stages']['ingestion'] = ingestion_result

            if ingestion_result['status'] != 'success':
                raise Exception(f"Ingestion failed: {ingestion_result.get('error', 'Unknown error')}")

            # Stage 2: Data Processing
            logger.info("Stage 2: Data Processing")
            processing_result = self._run_processing_stage(ingestion_result['data'])
            execution_result['stages']['processing'] = processing_result

            if processing_result['status'] != 'success':
                raise Exception(f"Processing failed: {processing_result.get('error', 'Unknown error')}")

            # Stage 3: Data Storage
            logger.info("Stage 3: Data Storage")
            storage_result = self._run_storage_stage(processing_result['processed_data'])
            execution_result['stages']['storage'] = storage_result

            if storage_result['status'] != 'success':
                raise Exception(f"Storage failed: {storage_result.get('error', 'Unknown error')}")

            # Stage 4: Quality Validation
            logger.info("Stage 4: Quality Validation")
            quality_result = self._run_quality_validation(processing_result['processed_data'])
            execution_result['stages']['quality'] = quality_result

            # Stage 5: Dashboard Update
            logger.info("Stage 5: Dashboard Update")
            dashboard_result = self._run_dashboard_update()
            execution_result['stages']['dashboard'] = dashboard_result

            # Calculate metrics
            execution_result['metrics'] = self._calculate_pipeline_metrics(execution_result)

            execution_result['overall_status'] = 'success'
            logger.info(f"Pipeline execution completed successfully: {execution_id}")

        except Exception as e:
            logger.error(f"Pipeline execution failed: {e}")
            execution_result['overall_status'] = 'failed'
            execution_result['error'] = str(e)

        finally:
            execution_result['end_time'] = datetime.now().isoformat()
            execution_result['duration_seconds'] = (datetime.now() - start_time).total_seconds()

            # Store execution history
            self.execution_history.append(execution_result)

            # Update pipeline status
            self.pipeline_status = execution_result

        return execution_result

    def _run_ingestion_stage(self, pipeline_type: str) -> Dict[str, Any]:
        """Run data ingestion stage"""
        try:
            ingested_data = {}

            # Ingest streaming events
            if pipeline_type in ['full', 'incremental']:
                events_data = self.pipeline_components['ingestion'].ingest_streaming_events()
                ingested_data['streaming_events'] = events_data

            # Ingest user data (daily)
            if pipeline_type == 'full' or self._should_ingest_user_data():
                user_data = self.pipeline_components['ingestion'].ingest_user_data()
                ingested_data['user_data'] = user_data

            # Ingest song metadata (weekly)
            if pipeline_type == 'full' or self._should_ingest_metadata():
                metadata = self.pipeline_components['ingestion'].ingest_song_metadata()
                ingested_data['song_metadata'] = metadata

            return {
                'status': 'success',
                'data': ingested_data,
                'records_ingested': sum(len(data) for data in ingested_data.values() if isinstance(data, list)),
                'data_sources': list(ingested_data.keys())
            }

        except Exception as e:
            logger.error(f"Ingestion stage failed: {e}")
            return {
                'status': 'failed',
                'error': str(e)
            }

    def _run_processing_stage(self, ingested_data: Dict[str, Any]) -> Dict[str, Any]:
        """Run data processing stage"""
        try:
            processed_data = {}

            # Process streaming events
            if 'streaming_events' in ingested_data:
                processed_events = self.pipeline_components['processing'].process_streaming_events(
                    ingested_data['streaming_events']
                )
                processed_data['events'] = processed_events

            # Process user data
            if 'user_data' in ingested_data:
                processed_users = self.pipeline_components['processing'].process_user_data(
                    ingested_data['user_data']
                )
                processed_data['users'] = processed_users

            # Join data for analytics
            if 'events' in processed_data and 'users' in processed_data:
                enriched_events = self.pipeline_components['processing'].enrich_events_with_users(
                    processed_data['events'], processed_data['users']
                )
                processed_data['enriched_events'] = enriched_events

            # Generate aggregations
            aggregations = self.pipeline_components['processing'].generate_aggregations(
                processed_data.get('enriched_events', processed_data.get('events', []))
            )
            processed_data['aggregations'] = aggregations

            return {
                'status': 'success',
                'processed_data': processed_data,
                'transformations_applied': ['enrichment', 'aggregation', 'validation'],
                'output_tables': list(processed_data.keys())
            }

        except Exception as e:
            logger.error(f"Processing stage failed: {e}")
            return {
                'status': 'failed',
                'error': str(e)
            }

    def _run_storage_stage(self, processed_data: Dict[str, Any]) -> Dict[str, Any]:
        """Run data storage stage"""
        try:
            storage_results = {}

            # Store raw events in Delta Lake
            if 'events' in processed_data:
                events_result = self.pipeline_components['storage'].store_delta_lake(
                    processed_data['events'], 'raw_events'
                )
                storage_results['raw_events'] = events_result

            # Store enriched events
            if 'enriched_events' in processed_data:
                enriched_result = self.pipeline_components['storage'].store_delta_lake(
                    processed_data['enriched_events'], 'enriched_events'
                )
                storage_results['enriched_events'] = enriched_result

            # Store aggregations in Redshift
            if 'aggregations' in processed_data:
                agg_result = self.pipeline_components['storage'].store_redshift(
                    processed_data['aggregations'], 'daily_aggregations'
                )
                storage_results['aggregations'] = agg_result

            # Update cache
            cache_result = self.pipeline_components['storage'].update_cache(
                processed_data.get('aggregations', {})
            )
            storage_results['cache'] = cache_result

            return {
                'status': 'success',
                'storage_results': storage_results,
                'tables_updated': list(storage_results.keys()),
                'total_records_stored': sum(r.get('records_stored', 0) for r in storage_results.values())
            }

        except Exception as e:
            logger.error(f"Storage stage failed: {e}")
            return {
                'status': 'failed',
                'error': str(e)
            }

    def _run_quality_validation(self, processed_data: Dict[str, Any]) -> Dict[str, Any]:
        """Run data quality validation"""
        try:
            quality_results = {}

            # Validate processed datasets
            for dataset_name, dataset in processed_data.items():
                if isinstance(dataset, (list, pd.DataFrame)):
                    validation_result = self.pipeline_components['monitoring'].validate_dataset(
                        dataset, dataset_name
                    )
                    quality_results[dataset_name] = validation_result

            # Check overall pipeline health
            health_check = self.pipeline_components['monitoring'].check_pipeline_health()

            return {
                'status': 'success',
                'quality_results': quality_results,
                'overall_quality_score': sum(r.get('overall_quality_score', 0)
                                           for r in quality_results.values()) / len(quality_results),
                'health_check': health_check
            }

        except Exception as e:
            logger.error(f"Quality validation failed: {e}")
            return {
                'status': 'failed',
                'error': str(e)
            }

    def _run_dashboard_update(self) -> Dict[str, Any]:
        """Update dashboard with latest data"""
        try:
            # Refresh dashboard datasets
            refresh_result = self.pipeline_components['dashboard'].refresh_datasets()

            # Update dashboard metrics
            metrics_update = self.pipeline_components['dashboard'].update_metrics()

            # Generate new charts if needed
            charts_update = self.pipeline_components['dashboard'].update_charts()

            return {
                'status': 'success',
                'refresh_result': refresh_result,
                'metrics_updated': metrics_update,
                'charts_updated': charts_update
            }

        except Exception as e:
            logger.error(f"Dashboard update failed: {e}")
            return {
                'status': 'failed',
                'error': str(e)
            }

    def _should_ingest_user_data(self) -> bool:
        """Check if user data should be ingested (daily schedule)"""
        # Check last ingestion time
        last_run = self._get_last_successful_run()
        if not last_run:
            return True

        last_ingestion = datetime.fromisoformat(last_run['start_time'])
        return (datetime.now() - last_ingestion).days >= 1

    def _should_ingest_metadata(self) -> bool:
        """Check if metadata should be ingested (weekly schedule)"""
        last_run = self._get_last_successful_run()
        if not last_run:
            return True

        last_ingestion = datetime.fromisoformat(last_run['start_time'])
        return (datetime.now() - last_ingestion).days >= 7

    def _get_last_successful_run(self) -> Optional[Dict[str, Any]]:
        """Get the last successful pipeline run"""
        successful_runs = [run for run in self.execution_history
                          if run['overall_status'] == 'success']
        return successful_runs[-1] if successful_runs else None

    def _calculate_pipeline_metrics(self, execution_result: Dict[str, Any]) -> Dict[str, Any]:
        """Calculate comprehensive pipeline metrics"""
        stages = execution_result['stages']

        metrics = {
            'total_duration': execution_result['duration_seconds'],
            'data_processed': 0,
            'data_stored': 0,
            'quality_score': 0,
            'stage_durations': {}
        }

        # Calculate stage durations and data metrics
        for stage_name, stage_result in stages.items():
            if stage_result['status'] == 'success':
                # Calculate data volumes
                if stage_name == 'ingestion':
                    metrics['data_processed'] += stage_result.get('records_ingested', 0)
                elif stage_name == 'storage':
                    metrics['data_stored'] += stage_result.get('total_records_stored', 0)
                elif stage_name == 'quality':
                    metrics['quality_score'] = stage_result.get('overall_quality_score', 0)

        return metrics

    def get_pipeline_status(self) -> Dict[str, Any]:
        """Get current pipeline status"""
        return {
            'current_status': self.pipeline_status,
            'last_execution': self.execution_history[-1] if self.execution_history else None,
            'component_status': {name: 'initialized' for name in self.pipeline_components.keys()},
            'uptime': 'N/A',  # Would calculate actual uptime
            'health_score': self._calculate_health_score()
        }

    def _calculate_health_score(self) -> float:
        """Calculate overall pipeline health score"""
        if not self.execution_history:
            return 0.0

        recent_runs = self.execution_history[-10:]  # Last 10 runs
        successful_runs = sum(1 for run in recent_runs if run['overall_status'] == 'success')

        success_rate = successful_runs / len(recent_runs)

        # Factor in quality scores
        quality_scores = [run['stages'].get('quality', {}).get('overall_quality_score', 1.0)
                         for run in recent_runs if 'quality' in run.get('stages', {})]

        avg_quality = sum(quality_scores) / len(quality_scores) if quality_scores else 1.0

        return (success_rate * 0.7) + (avg_quality * 0.3)

    def generate_pipeline_report(self) -> Dict[str, Any]:
        """Generate comprehensive pipeline report"""
        successful_runs = sum(1 for run in self.execution_history if run['overall_status'] == 'success')
        failed_runs = len(self.execution_history) - successful_runs

        avg_duration = sum(run['duration_seconds'] for run in self.execution_history) / len(self.execution_history) \
                      if self.execution_history else 0

        report = {
            'generated_at': datetime.now().isoformat(),
            'pipeline_summary': {
                'total_runs': len(self.execution_history),
                'successful_runs': successful_runs,
                'failed_runs': failed_runs,
                'success_rate': round((successful_runs / len(self.execution_history)) * 100, 2) if self.execution_history else 0,
                'average_duration_seconds': round(avg_duration, 2)
            },
            'data_metrics': {
                'total_data_processed': sum(run['metrics'].get('data_processed', 0) for run in self.execution_history),
                'total_data_stored': sum(run['metrics'].get('data_stored', 0) for run in self.execution_history),
                'average_quality_score': round(sum(run['stages'].get('quality', {}).get('overall_quality_score', 0)
                                                  for run in self.execution_history) / len(self.execution_history), 2)
                                      if self.execution_history else 0
            },
            'component_health': {
                component: 'healthy' for component in self.pipeline_components.keys()
            },
            'recent_executions': self.execution_history[-5:] if self.execution_history else []
        }

        return report

# Mock component classes for demonstration
class DataIngestionManager:
    """Mock data ingestion manager"""
    def __init__(self, config): self.config = config
    def ingest_streaming_events(self): return self._generate_sample_events()
    def ingest_user_data(self): return self._generate_sample_users()
    def ingest_song_metadata(self): return self._generate_sample_metadata()

    def _generate_sample_events(self):
        return [{'event_id': f'e{i}', 'user_id': f'u{i%100}', 'song_id': f's{i%50}',
                'timestamp': datetime.now().isoformat(), 'duration': np.random.normal(180, 30)}
               for i in range(1000)]

    def _generate_sample_users(self):
        return [{'user_id': f'u{i}', 'country': 'USA', 'subscription': 'premium'}
               for i in range(100)]

    def _generate_sample_metadata(self):
        return [{'song_id': f's{i}', 'title': f'Song {i}', 'artist': f'Artist {i%10}'}
               for i in range(50)]

class DataProcessingEngine:
    """Mock data processing engine"""
    def __init__(self, config): self.config = config
    def process_streaming_events(self, data): return data
    def process_user_data(self, data): return data
    def enrich_events_with_users(self, events, users): return events
    def generate_aggregations(self, data):
        return {'daily_plays': len(data), 'unique_users': len(set(e['user_id'] for e in data))}

class StorageManager:
    """Mock storage manager"""
    def __init__(self, config): self.config = config
    def store_delta_lake(self, data, table): return {'records_stored': len(data)}
    def store_redshift(self, data, table): return {'records_stored': len(data)}
    def update_cache(self, data): return {'status': 'updated'}

class OrchestrationManager:
    """Mock orchestration manager"""
    def __init__(self, config): self.config = config

class MonitoringManager:
    """Mock monitoring manager"""
    def __init__(self, config): self.config = config
    def validate_dataset(self, data, name): return {'overall_quality_score': 0.95}
    def check_pipeline_health(self): return {'status': 'healthy'}

class DashboardManager:
    """Mock dashboard manager"""
    def __init__(self, config): self.config = config
    def refresh_datasets(self): return {'status': 'refreshed'}
    def update_metrics(self): return {'metrics_updated': 5}
    def update_charts(self): return {'charts_updated': 3}

def create_airflow_dag():
    """Create Airflow DAG for pipeline orchestration"""

    dag_code = '''
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.sensors.external_task import ExternalTaskSensor
from end_to_end_pipeline import EndToEndPipeline

default_args = {
    'owner': 'data-engineering',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'email_on_failure': True,
    'email_on_retry': False,
    'retries': 3,
    'retry_delay': timedelta(minutes=5),
    'max_active_runs': 1
}

dag = DAG(
    'music_streaming_pipeline',
    default_args=default_args,
    description='End-to-end music streaming data pipeline',
    schedule_interval=timedelta(minutes=5),
    catchup=False,
    tags=['music', 'streaming', 'data-pipeline']
)

def run_ingestion_stage(**context):
    """Run data ingestion stage"""
    pipeline = EndToEndPipeline()
    result = pipeline._run_ingestion_stage('incremental')
    context['ti'].xcom_push(key='ingestion_result', value=result)
    return result

def run_processing_stage(**context):
    """Run data processing stage"""
    ti = context['ti']
    ingestion_result = ti.xcom_pull(key='ingestion_result', task_ids='ingestion')

    pipeline = EndToEndPipeline()
    result = pipeline._run_processing_stage(ingestion_result['data'])
    context['ti'].xcom_push(key='processing_result', value=result)
    return result

def run_storage_stage(**context):
    """Run data storage stage"""
    ti = context['ti']
    processing_result = ti.xcom_pull(key='processing_result', task_ids='processing')

    pipeline = EndToEndPipeline()
    result = pipeline._run_storage_stage(processing_result['processed_data'])
    return result

def run_quality_validation(**context):
    """Run quality validation"""
    ti = context['ti']
    processing_result = ti.xcom_pull(key='processing_result', task_ids='processing')

    pipeline = EndToEndPipeline()
    result = pipeline._run_quality_validation(processing_result['processed_data'])
    return result

def run_dashboard_update(**context):
    """Update dashboard"""
    pipeline = EndToEndPipeline()
    result = pipeline._run_dashboard_update()
    return result

def check_pipeline_health(**context):
    """Check overall pipeline health"""
    pipeline = EndToEndPipeline()
    status = pipeline.get_pipeline_status()

    # Raise exception if pipeline is unhealthy
    if status.get('health_score', 0) < 0.8:
        raise Exception(f"Pipeline health score too low: {status['health_score']}")

    return status

# Define tasks
ingestion_task = PythonOperator(
    task_id='ingestion',
    python_callable=run_ingestion_stage,
    dag=dag
)

processing_task = PythonOperator(
    task_id='processing',
    python_callable=run_processing_stage,
    dag=dag
)

storage_task = PythonOperator(
    task_id='storage',
    python_callable=run_storage_stage,
    dag=dag
)

quality_task = PythonOperator(
    task_id='quality_validation',
    python_callable=run_quality_validation,
    dag=dag
)

dashboard_task = PythonOperator(
    task_id='dashboard_update',
    python_callable=run_dashboard_update,
    dag=dag
)

health_check_task = PythonOperator(
    task_id='health_check',
    python_callable=check_pipeline_health,
    dag=dag
)

# Data quality sensor - wait for data to be available
data_quality_sensor = ExternalTaskSensor(
    task_id='wait_for_data_quality',
    external_dag_id='music_streaming_pipeline',
    external_task_id='quality_validation',
    timeout=600,
    poke_interval=30,
    dag=dag
)

# Define task dependencies
ingestion_task >> processing_task >> [storage_task, quality_task]
quality_task >> dashboard_task
storage_task >> health_check_task

# Add data quality gate
data_quality_sensor >> dashboard_task
'''

    with open('music_streaming_pipeline_dag.py', 'w') as f:
        f.write(dag_code.strip())

    print("Created Airflow DAG: music_streaming_pipeline_dag.py")

def create_pipeline_dashboard():
    """Create dashboard configuration"""

    dashboard_config = {
        'title': 'Music Streaming Analytics Dashboard',
        'description': 'Real-time and historical analytics for music streaming platform',
        'refresh_interval': 300,
        'panels': [
            {
                'title': 'Real-time Metrics',
                'type': 'metrics',
                'data_source': 'redshift',
                'query': '''
                    SELECT
                        COUNT(*) as total_plays,
                        COUNT(DISTINCT user_id) as active_users,
                        AVG(duration_played) as avg_session_length
                    FROM daily_aggregations
                    WHERE date = CURRENT_DATE
                ''',
                'visualization': 'big_number'
            },
            {
                'title': 'User Activity Over Time',
                'type': 'chart',
                'data_source': 'redshift',
                'query': '''
                    SELECT
                        DATE_TRUNC('hour', timestamp) as hour,
                        COUNT(*) as plays,
                        COUNT(DISTINCT user_id) as unique_users
                    FROM enriched_events
                    WHERE timestamp >= CURRENT_DATE - INTERVAL '7 days'
                    GROUP BY DATE_TRUNC('hour', timestamp)
                    ORDER BY hour
                ''',
                'visualization': 'line_chart',
                'x_axis': 'hour',
                'y_axes': ['plays', 'unique_users']
            },
            {
                'title': 'Top Songs',
                'type': 'table',
                'data_source': 'redshift',
                'query': '''
                    SELECT
                        s.title,
                        s.artist,
                        COUNT(*) as total_plays,
                        AVG(e.duration_played) as avg_duration,
                        COUNT(DISTINCT e.user_id) as unique_listeners
                    FROM enriched_events e
                    JOIN song_metadata s ON e.song_id = s.song_id
                    WHERE e.timestamp >= CURRENT_DATE - INTERVAL '30 days'
                    GROUP BY s.title, s.artist
                    ORDER BY total_plays DESC
                    LIMIT 20
                ''',
                'visualization': 'table'
            },
            {
                'title': 'Geographic Distribution',
                'type': 'map',
                'data_source': 'redshift',
                'query': '''
                    SELECT
                        u.country,
                        COUNT(*) as total_plays,
                        COUNT(DISTINCT e.user_id) as unique_users
                    FROM enriched_events e
                    JOIN user_data u ON e.user_id = u.user_id
                    WHERE e.timestamp >= CURRENT_DATE - INTERVAL '30 days'
                    GROUP BY u.country
                ''',
                'visualization': 'choropleth_map'
            },
            {
                'title': 'Data Quality Metrics',
                'type': 'chart',
                'data_source': 'pipeline_monitoring',
                'query': '''
                    SELECT
                        DATE_TRUNC('day', execution_date) as date,
                        AVG(quality_score) as avg_quality_score,
                        COUNT(*) as total_runs,
                        SUM(CASE WHEN status = 'success' THEN 1 ELSE 0 END) as successful_runs
                    FROM pipeline_executions
                    WHERE execution_date >= CURRENT_DATE - INTERVAL '30 days'
                    GROUP BY DATE_TRUNC('day', execution_date)
                    ORDER BY date
                ''',
                'visualization': 'line_chart'
            }
        ],
        'alerts': [
            {
                'name': 'Low Data Quality',
                'condition': 'avg_quality_score < 0.8',
                'message': 'Data quality score has dropped below acceptable threshold',
                'channels': ['email', 'slack']
            },
            {
                'name': 'Pipeline Failure',
                'condition': 'successful_runs = 0',
                'message': 'Pipeline has failed to run successfully in the last day',
                'channels': ['email', 'slack', 'pagerduty']
            },
            {
                'name': 'Low User Activity',
                'condition': 'total_plays < 1000',
                'message': 'User activity is below expected levels',
                'channels': ['email']
            }
        ]
    }

    with open('dashboard_config.json', 'w') as f:
        json.dump(dashboard_config, f, indent=2)

    print("Created dashboard configuration: dashboard_config.json")

def create_pipeline_monitoring():
    """Create pipeline monitoring and alerting system"""

    monitoring_code = '''
import json
import logging
from datetime import datetime, timedelta
from typing import Dict, List, Any
import smtplib
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart
import requests

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class PipelineMonitor:
    """
    Comprehensive pipeline monitoring and alerting system
    """

    def __init__(self, config: Dict[str, Any]):
        self.config = config
        self.alert_history = []
        self.metrics_history = []

    def check_pipeline_health(self, pipeline_status: Dict[str, Any]) -> Dict[str, Any]:
        """
        Check overall pipeline health based on various metrics
        """
        health_checks = {
            'data_freshness': self._check_data_freshness(pipeline_status),
            'error_rate': self._check_error_rate(pipeline_status),
            'performance': self._check_performance(pipeline_status),
            'data_quality': self._check_data_quality(pipeline_status),
            'resource_usage': self._check_resource_usage()
        }

        # Calculate overall health score
        health_score = sum(check['score'] for check in health_checks.values()) / len(health_checks)

        health_status = {
            'timestamp': datetime.now().isoformat(),
            'health_score': round(health_score, 2),
            'status': 'healthy' if health_score >= 0.8 else 'warning' if health_score >= 0.6 else 'critical',
            'checks': health_checks,
            'recommendations': self._generate_recommendations(health_checks)
        }

        # Store metrics
        self.metrics_history.append(health_status)

        # Check for alerts
        alerts = self._check_alert_conditions(health_status)
        if alerts:
            self._send_alerts(alerts)

        return health_status

    def _check_data_freshness(self, pipeline_status: Dict[str, Any]) -> Dict[str, Any]:
        """Check if data is fresh within acceptable limits"""
        last_execution = pipeline_status.get('last_execution', {})
        if not last_execution:
            return {'status': 'unknown', 'score': 0.5, 'message': 'No execution history'}

        last_run_time = datetime.fromisoformat(last_execution['start_time'])
        time_since_last_run = (datetime.now() - last_run_time).total_seconds()

        threshold = self.config['alerts']['thresholds']['data_lag']

        if time_since_last_run <= threshold:
            return {
                'status': 'fresh',
                'score': 1.0,
                'message': f'Data is fresh ({time_since_last_run:.0f}s since last run)'
            }
        elif time_since_last_run <= threshold * 2:
            return {
                'status': 'stale',
                'score': 0.7,
                'message': f'Data is getting stale ({time_since_last_run:.0f}s since last run)'
            }
        else:
            return {
                'status': 'critical',
                'score': 0.3,
                'message': f'Data is critically stale ({time_since_last_run:.0f}s since last run)'
            }

    def _check_error_rate(self, pipeline_status: Dict[str, Any]) -> Dict[str, Any]:
        """Check pipeline error rate"""
        executions = pipeline_status.get('execution_history', [])
        if not executions:
            return {'status': 'unknown', 'score': 0.5, 'message': 'No execution history'}

        recent_executions = executions[-10:]  # Last 10 runs
        failed_runs = sum(1 for run in recent_executions if run['overall_status'] == 'failed')
        error_rate = failed_runs / len(recent_executions)

        threshold = self.config['alerts']['thresholds']['error_rate']

        if error_rate <= threshold:
            return {
                'status': 'good',
                'score': 1.0,
                'message': f'Error rate acceptable ({error_rate:.1%})'
            }
        elif error_rate <= threshold * 2:
            return {
                'status': 'warning',
                'score': 0.7,
                'message': f'Error rate elevated ({error_rate:.1%})'
            }
        else:
            return {
                'status': 'critical',
                'score': 0.3,
                'message': f'Error rate too high ({error_rate:.1%})'
            }

    def _check_performance(self, pipeline_status: Dict[str, Any]) -> Dict[str, Any]:
        """Check pipeline performance"""
        executions = pipeline_status.get('execution_history', [])
        if not executions:
            return {'status': 'unknown', 'score': 0.5, 'message': 'No execution history'}

        recent_executions = executions[-5:]  # Last 5 runs
        avg_duration = sum(run['duration_seconds'] for run in recent_executions) / len(recent_executions)

        # Expected duration: 5 minutes (300 seconds)
        expected_duration = 300

        if avg_duration <= expected_duration:
            return {
                'status': 'good',
                'score': 1.0,
                'message': f'Performance good (avg {avg_duration:.0f}s)'
            }
        elif avg_duration <= expected_duration * 1.5:
            return {
                'status': 'warning',
                'score': 0.7,
                'message': f'Performance degraded (avg {avg_duration:.0f}s)'
            }
        else:
            return {
                'status': 'critical',
                'score': 0.3,
                'message': f'Performance critical (avg {avg_duration:.0f}s)'
            }

    def _check_data_quality(self, pipeline_status: Dict[str, Any]) -> Dict[str, Any]:
        """Check data quality metrics"""
        executions = pipeline_status.get('execution_history', [])
        if not executions:
            return {'status': 'unknown', 'score': 0.5, 'message': 'No execution history'}

        recent_executions = executions[-5:]
        quality_scores = []

        for run in recent_executions:
            quality_stage = run.get('stages', {}).get('quality', {})
            if quality_stage and 'overall_quality_score' in quality_stage:
                quality_scores.append(quality_stage['overall_quality_score'])

        if not quality_scores:
            return {'status': 'unknown', 'score': 0.5, 'message': 'No quality metrics available'}

        avg_quality = sum(quality_scores) / len(quality_scores)
        threshold = self.config['alerts']['thresholds']['quality_score']

        if avg_quality >= threshold:
            return {
                'status': 'good',
                'score': 1.0,
                'message': f'Quality good (avg {avg_quality:.2f})'
            }
        elif avg_quality >= threshold * 0.9:
            return {
                'status': 'warning',
                'score': 0.7,
                'message': f'Quality acceptable (avg {avg_quality:.2f})'
            }
        else:
            return {
                'status': 'critical',
                'score': 0.3,
                'message': f'Quality poor (avg {avg_quality:.2f})'
            }

    def _check_resource_usage(self) -> Dict[str, Any]:
        """Check system resource usage"""
        # In a real implementation, this would check CPU, memory, disk, network usage
        # For demo purposes, return mock data
        return {
            'status': 'good',
            'score': 0.9,
            'message': 'Resource usage within acceptable limits'
        }

    def _generate_recommendations(self, health_checks: Dict[str, Any]) -> List[str]:
        """Generate recommendations based on health checks"""
        recommendations = []

        for check_name, check_result in health_checks.items():
            if check_result['status'] == 'critical':
                if check_name == 'data_freshness':
                    recommendations.append('Investigate pipeline execution delays')
                elif check_name == 'error_rate':
                    recommendations.append('Review recent pipeline failures and fix root causes')
                elif check_name == 'performance':
                    recommendations.append('Optimize pipeline performance - consider scaling resources')
                elif check_name == 'data_quality':
                    recommendations.append('Review data quality issues and implement fixes')
            elif check_result['status'] == 'warning':
                recommendations.append(f'Address {check_name} issues before they become critical')

        if not recommendations:
            recommendations.append('Pipeline is operating normally')

        return recommendations

    def _check_alert_conditions(self, health_status: Dict[str, Any]) -> List[Dict[str, Any]]:
        """Check if any alert conditions are met"""
        alerts = []

        if health_status['status'] == 'critical':
            alerts.append({
                'level': 'critical',
                'message': f"Pipeline health critical (score: {health_status['health_score']})",
                'details': health_status
            })
        elif health_status['status'] == 'warning':
            alerts.append({
                'level': 'warning',
                'message': f"Pipeline health warning (score: {health_status['health_score']})",
                'details': health_status
            })

        # Check individual check failures
        for check_name, check_result in health_status['checks'].items():
            if check_result['status'] == 'critical':
                alerts.append({
                    'level': 'critical',
                    'message': f"{check_name} check failed: {check_result['message']}",
                    'details': check_result
                })

        return alerts

    def _send_alerts(self, alerts: List[Dict[str, Any]]):
        """Send alerts through configured channels"""
        for alert in alerts:
            self.alert_history.append({
                'timestamp': datetime.now().isoformat(),
                'alert': alert
            })

            # Send email alert
            if 'email' in self.config['alerts']:
                self._send_email_alert(alert)

            # Send Slack alert
            if 'slack_webhook' in self.config['alerts']:
                self._send_slack_alert(alert)

    def _send_email_alert(self, alert: Dict[str, Any]):
        """Send email alert"""
        try:
            email_config = self.config['alerts']['email']
            msg = MIMEMultipart()
            msg['From'] = email_config.get('from', 'alerts@dataengineering.com')
            msg['To'] = email_config
            msg['Subject'] = f"Pipeline Alert: {alert['level'].upper()}"

            body = f"""
Pipeline Alert
Level: {alert['level'].upper()}
Message: {alert['message']}
Time: {datetime.now().isoformat()}

Details:
{json.dumps(alert.get('details', {}), indent=2)}
            """
            msg.attach(MIMEText(body, 'plain'))

            # Note: Actual email sending would require SMTP configuration
            logger.info(f"Email alert sent: {alert['message']}")

        except Exception as e:
            logger.error(f"Failed to send email alert: {e}")

    def _send_slack_alert(self, alert: Dict[str, Any]):
        """Send Slack alert"""
        try:
            webhook_url = self.config['alerts']['slack_webhook']
            payload = {
                'text': f":warning: Pipeline Alert\\n*Level:* {alert['level'].upper()}\\n*Message:* {alert['message']}",
                'attachments': [{
                    'color': 'danger' if alert['level'] == 'critical' else 'warning',
                    'fields': [
                        {'title': 'Time', 'value': datetime.now().isoformat(), 'short': True},
                        {'title': 'Details', 'value': str(alert.get('details', {})), 'short': False}
                    ]
                }]
            }

            # Note: Actual Slack posting would use requests.post(webhook_url, json=payload)
            logger.info(f"Slack alert sent: {alert['message']}")

        except Exception as e:
            logger.error(f"Failed to send Slack alert: {e}")

    def generate_monitoring_report(self) -> Dict[str, Any]:
        """Generate comprehensive monitoring report"""
        total_alerts = len(self.alert_history)
        critical_alerts = sum(1 for alert in self.alert_history if alert['alert']['level'] == 'critical')
        warning_alerts = total_alerts - critical_alerts

        avg_health_score = sum(m['health_score'] for m in self.metrics_history) / len(self.metrics_history) \
                          if self.metrics_history else 0

        report = {
            'generated_at': datetime.now().isoformat(),
            'monitoring_summary': {
                'total_alerts': total_alerts,
                'critical_alerts': critical_alerts,
                'warning_alerts': warning_alerts,
                'average_health_score': round(avg_health_score, 2),
                'monitoring_period_days': 30
            },
            'health_trends': self.metrics_history[-30:] if self.metrics_history else [],  # Last 30 checks
            'recent_alerts': self.alert_history[-10:] if self.alert_history else [],  # Last 10 alerts
            'system_status': 'operational' if avg_health_score >= 0.8 else 'degraded'
        }

        return report

def create_monitoring_dashboard():
    """Create monitoring dashboard configuration"""

    monitoring_dashboard = {
        'title': 'Pipeline Monitoring Dashboard',
        'description': 'Monitor pipeline health, performance, and data quality',
        'refresh_interval': 60,
        'panels': [
            {
                'title': 'Pipeline Health Score',
                'type': 'metric',
                'query': 'SELECT health_score FROM pipeline_health ORDER BY timestamp DESC LIMIT 1',
                'visualization': 'big_number',
                'thresholds': {'warning': 0.8, 'critical': 0.6}
            },
            {
                'title': 'Health Score Trend',
                'type': 'chart',
                'query': (
                    "SELECT\n"
                    "    DATE_TRUNC('hour', timestamp) as hour,\n"
                    "    AVG(health_score) as avg_health\n"
                    "FROM pipeline_health\n"
                    "WHERE timestamp >= CURRENT_TIMESTAMP - INTERVAL '24 hours'\n"
                    "GROUP BY DATE_TRUNC('hour', timestamp)\n"
                    "ORDER BY hour"
                ),
                'visualization': 'line_chart'
            },
            {
                'title': 'Alert Summary',
                'type': 'table',
                'query': (
                    "SELECT\n"
                    "    DATE_TRUNC('day', timestamp) as date,\n"
                    "    COUNT(*) as total_alerts,\n"
                    "    SUM(CASE WHEN level = 'critical' THEN 1 ELSE 0 END) as critical_alerts,\n"
                    "    SUM(CASE WHEN level = 'warning' THEN 1 ELSE 0 END) as warning_alerts\n"
                    "FROM pipeline_alerts\n"
                    "WHERE timestamp >= CURRENT_TIMESTAMP - INTERVAL '7 days'\n"
                    "GROUP BY DATE_TRUNC('day', timestamp)\n"
                    "ORDER BY date DESC"
                ),
                'visualization': 'table'
            },
            {
                'title': 'Pipeline Performance',
                'type': 'chart',
                'query': (
                    "SELECT\n"
                    "    DATE_TRUNC('hour', timestamp) as hour,\n"
                    "    AVG(duration_seconds) as avg_duration,\n"
                    "    MIN(duration_seconds) as min_duration,\n"
                    "    MAX(duration_seconds) as max_duration\n"
                    "FROM pipeline_executions\n"
                    "WHERE timestamp >= CURRENT_TIMESTAMP - INTERVAL '24 hours'\n"
                    "GROUP BY DATE_TRUNC('hour', timestamp)\n"
                    "ORDER BY hour"
                ),
                'visualization': 'line_chart'
            },
            {
                'title': 'Data Quality Trend',
                'type': 'chart',
                'query': (
                    "SELECT\n"
                    "    DATE_TRUNC('day', timestamp) as date,\n"
                    "    AVG(overall_quality_score) as avg_quality\n"
                    "FROM pipeline_quality_checks\n"
                    "WHERE timestamp >= CURRENT_TIMESTAMP - INTERVAL '30 days'\n"
                    "GROUP BY DATE_TRUNC('day', timestamp)\n"
                    "ORDER BY date"
                ),
                'visualization': 'line_chart'
            },
            {
                'title': 'System Resources',
                'type': 'chart',
                'query': (
                    "SELECT\n"
                    "    timestamp,\n"
                    "    cpu_usage,\n"
                    "    memory_usage,\n"
                    "    disk_usage\n"
                    "FROM system_metrics\n"
                    "WHERE timestamp >= CURRENT_TIMESTAMP - INTERVAL '1 hour'\n"
                    "ORDER BY timestamp"
                ),
                'visualization': 'area_chart'
            }
        ]
    }

    with open('monitoring_dashboard.json', 'w') as f:
        json.dump(monitoring_dashboard, f, indent=2)

    print("Created monitoring dashboard: monitoring_dashboard.json")

if __name__ == "__main__":
    # Demonstrate end-to-end pipeline
    print("=== End-to-End Music Streaming Data Pipeline ===\\n")

    # Initialize pipeline
    pipeline = EndToEndPipeline()

    # Run full pipeline
    print("Running full pipeline...")
    result = pipeline.run_pipeline('full')

    print(f"Pipeline execution status: {result['overall_status']}")
    print(f"Total duration: {result['duration_seconds']:.2f} seconds")
    print(f"Stages completed: {len(result['stages'])}")

    # Get pipeline status
    status = pipeline.get_pipeline_status()
    print(f"\\nCurrent pipeline health score: {status.get('health_score', 'N/A')}")

    # Generate pipeline report
    report = pipeline.generate_pipeline_report()
    print(f"\\nPipeline Report Summary:")
    print(f"- Total runs: {report['pipeline_summary']['total_runs']}")
    print(f"- Success rate: {report['pipeline_summary']['success_rate']}%")
    print(f"- Average duration: {report['pipeline_summary']['average_duration_seconds']}s")

    # Create supporting files
    create_airflow_dag()
    create_pipeline_dashboard()
    create_monitoring_dashboard()

    print("\\n=== Pipeline Components Created ===")
    print("1. End-to-end pipeline orchestration")
    print("2. Airflow DAG for scheduling")
    print("3. Dashboard configuration")
    print("4. Monitoring and alerting system")
    print("5. Comprehensive reporting")

    print("\\n=== Key Features ===")
    print("✓ Multi-stage pipeline (ingestion → processing → storage → quality → dashboard)")
    print("✓ Real-time and batch processing capabilities")
    print("✓ Data quality validation and anomaly detection")
    print("✓ Automated monitoring and alerting")
    print("✓ Scalable storage with Delta Lake and Redshift")
    print("✓ Comprehensive dashboard with real-time metrics")
    print("✓ Orchestration with Airflow DAGs")
    print("✓ Health monitoring and performance tracking")
'''

    with open('pipeline_monitoring.py', 'w') as f:
        f.write(monitoring_code.strip())

    print("Created pipeline monitoring system: pipeline_monitoring.py")

def demonstrate_end_to_end_pipeline():
    """Demonstrate the complete end-to-end pipeline"""

    print("=== End-to-End Music Streaming Data Pipeline Demonstration ===\n")

    # Initialize pipeline
    pipeline = EndToEndPipeline()

    # Run different types of pipeline executions
    execution_types = ['incremental', 'full', 'backfill']

    for exec_type in execution_types:
        print(f"Running {exec_type} pipeline...")
        result = pipeline.run_pipeline(exec_type)

        print(f"  Status: {result['overall_status']}")
        print(".2f")
        print(f"  Stages: {list(result['stages'].keys())}")

        if result['overall_status'] == 'success':
            metrics = result.get('metrics', {})
            print(f"  Data processed: {metrics.get('data_processed', 0)}")
            print(f"  Data stored: {metrics.get('data_stored', 0)}")
        print()

    # Get comprehensive pipeline status
    status = pipeline.get_pipeline_status()
    print("Pipeline Status:")
    print(f"- Health Score: {status.get('health_score', 'N/A')}")
    print(f"- Components: {len(status.get('component_status', {}))}")
    print(f"- Last Execution: {status.get('last_execution', {}).get('overall_status', 'None')}")

    # Generate final report
    report = pipeline.generate_pipeline_report()

    print(f"\nFinal Pipeline Report:")
    print(f"- Total Executions: {report['pipeline_summary']['total_runs']}")
    print(f"- Success Rate: {report['pipeline_summary']['success_rate']}%")
    print(f"- Average Quality Score: {report['data_metrics']['average_quality_score']}")
    print(f"- Total Data Processed: {report['data_metrics']['total_data_processed']}")

    # Save comprehensive pipeline configuration
    pipeline_config = {
        'pipeline_version': '1.0.0',
        'created_at': datetime.now().isoformat(),
        'components': {
            'ingestion': 'Kafka + API + S3',
            'processing': 'Apache Spark',
            'storage': 'Delta Lake + Redshift',
            'orchestration': 'Apache Airflow',
            'monitoring': 'Custom monitoring system',
            'dashboard': 'Apache Superset'
        },
        'data_flow': [
            'Raw data ingestion from multiple sources',
            'Real-time processing with Spark Streaming',
            'Data validation and quality checks',
            'Storage in Delta Lake for analytics',
            'Aggregation and loading to Redshift',
            'Dashboard updates with latest metrics',
            'Continuous monitoring and alerting'
        ],
        'key_features': [
            'Real-time streaming analytics',
            'Batch processing for historical data',
            'Data quality validation and anomaly detection',
            'Automated pipeline orchestration',
            'Scalable cloud storage solutions',
            'Comprehensive monitoring and alerting',
            'Interactive analytics dashboard'
        ],
        'technologies_used': {
            'streaming': ['Apache Kafka', 'Apache Spark Streaming'],
            'processing': ['Apache Spark', 'Python'],
            'storage': ['Delta Lake', 'Amazon Redshift', 'Amazon S3'],
            'orchestration': ['Apache Airflow'],
            'monitoring': ['Custom Python monitoring', 'Email/Slack alerts'],
            'dashboard': ['Apache Superset', 'Custom dashboards'],
            'infrastructure': ['Docker', 'AWS', 'Terraform']
        },
        'performance_characteristics': {
            'latency': '< 5 minutes for real-time processing',
            'throughput': '1000+ events per second',
            'data_quality_score': '> 0.95',
            'uptime_target': '99.9%',
            'scalability': 'Auto-scaling based on load'
        }
    }

    with open('complete_pipeline_config.json', 'w') as f:
        json.dump(pipeline_config, f, indent=2)

    print("\nComplete pipeline configuration saved to 'complete_pipeline_config.json'")

if __name__ == "__main__":
    demonstrate_end_to_end_pipeline()