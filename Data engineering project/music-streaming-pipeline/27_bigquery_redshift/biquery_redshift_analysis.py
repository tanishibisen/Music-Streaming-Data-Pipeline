"""
BigQuery and Redshift: Large-Scale Data Analysis
"""

import pandas as pd
import json
import time
import logging
from datetime import datetime, timedelta
from typing import Dict, List, Optional, Any
import os

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class BigQueryAnalyzer:
    """Analyze data using Google BigQuery"""

    def __init__(self, project_id: str, credentials_file: Optional[str] = None):
        """
        Initialize BigQuery analyzer

        Args:
            project_id: GCP project ID
            credentials_file: Path to service account JSON file
        """
        self.project_id = project_id

        if credentials_file:
            os.environ['GOOGLE_APPLICATION_CREDENTIALS'] = credentials_file

        try:
            from google.cloud import bigquery
            self.client = bigquery.Client(project=project_id)
            logger.info(f"Initialized BigQuery client for project: {project_id}")
        except ImportError:
            logger.warning("BigQuery client not available. Install with: pip install google-cloud-bigquery")
            self.client = None

    def create_dataset(self, dataset_name: str, location: str = 'US') -> bool:
        """Create BigQuery dataset"""
        if not self.client:
            return False

        try:
            from google.cloud import bigquery

            dataset_id = f"{self.project_id}.{dataset_name}"
            dataset = bigquery.Dataset(dataset_id)
            dataset.location = location

            dataset = self.client.create_dataset(dataset, timeout=30)
            logger.info(f"Created dataset: {dataset.dataset_id}")
            return True

        except Exception as e:
            logger.error(f"Failed to create dataset: {e}")
            return False

    def create_table_from_csv(self, dataset_name: str, table_name: str,
                            csv_path: str, schema: Optional[List] = None) -> bool:
        """Create BigQuery table from CSV file"""
        if not self.client:
            return False

        try:
            from google.cloud import bigquery

            table_id = f"{self.project_id}.{dataset_name}.{table_name}"

            # Auto-detect schema if not provided
            if not schema:
                df = pd.read_csv(csv_path, nrows=1000)  # Sample for schema detection
                schema = []
                for col in df.columns:
                    if df[col].dtype == 'int64':
                        field_type = 'INTEGER'
                    elif df[col].dtype == 'float64':
                        field_type = 'FLOAT'
                    elif df[col].dtype == 'bool':
                        field_type = 'BOOLEAN'
                    else:
                        field_type = 'STRING'
                    schema.append(bigquery.SchemaField(col, field_type))

            # Create table
            table = bigquery.Table(table_id, schema=schema)
            table = self.client.create_table(table)

            # Load data
            job_config = bigquery.LoadJobConfig(
                source_format=bigquery.SourceFormat.CSV,
                skip_leading_rows=1,
                autodetect=False,
                schema=schema
            )

            with open(csv_path, 'rb') as source_file:
                job = self.client.load_table_from_file(
                    source_file, table_id, job_config=job_config
                )

            job.result()  # Wait for completion
            logger.info(f"Loaded {job.output_rows} rows into {table_id}")
            return True

        except Exception as e:
            logger.error(f"Failed to create table from CSV: {e}")
            return False

    def run_query(self, query: str, use_cache: bool = True) -> pd.DataFrame:
        """Execute BigQuery SQL query"""
        if not self.client:
            return pd.DataFrame()

        try:
            job_config = None
            if not use_cache:
                from google.cloud import bigquery
                job_config = bigquery.QueryJobConfig(use_query_cache=False)

            query_job = self.client.query(query, job_config=job_config)
            results = query_job.result()

            # Convert to DataFrame
            df = results.to_dataframe()
            logger.info(f"Query executed successfully. Returned {len(df)} rows.")
            return df

        except Exception as e:
            logger.error(f"Query execution failed: {e}")
            return pd.DataFrame()

    def get_query_cost_estimate(self, query: str) -> Dict[str, Any]:
        """Estimate query cost in BigQuery"""
        if not self.client:
            return {}

        try:
            from google.cloud import bigquery

            # Create a query job to get dry run statistics
            job_config = bigquery.QueryJobConfig(dry_run=True, use_query_cache=False)
            query_job = self.client.query(query, job_config=job_config)

            # Get query statistics
            bytes_processed = query_job.total_bytes_processed or 0
            bytes_billed = query_job.total_bytes_billed or 0

            # Cost calculation (as of 2023 pricing)
            cost_per_tb = 5.0  # $5 per TB processed
            cost_estimate = (bytes_processed / (1024**4)) * cost_per_tb  # Convert bytes to TB

            return {
                'bytes_processed': bytes_processed,
                'bytes_billed': bytes_billed,
                'estimated_cost_usd': round(cost_estimate, 4),
                'query_size_gb': round(bytes_processed / (1024**3), 2)
            }

        except Exception as e:
            logger.error(f"Cost estimation failed: {e}")
            return {}

class RedshiftAnalyzer:
    """Analyze data using Amazon Redshift"""

    def __init__(self, host: str, port: int, database: str,
                 user: str, password: str, cluster_id: Optional[str] = None):
        """
        Initialize Redshift analyzer

        Args:
            host: Redshift cluster endpoint
            port: Port number
            database: Database name
            user: Username
            password: Password
            cluster_id: Cluster identifier for some operations
        """
        self.host = host
        self.port = port
        self.database = database
        self.user = user
        self.password = password
        self.cluster_id = cluster_id

        try:
            import psycopg2
            self.connection = psycopg2.connect(
                host=host,
                port=port,
                database=database,
                user=user,
                password=password
            )
            logger.info("Connected to Redshift cluster")
        except ImportError:
            logger.warning("psycopg2 not available. Install with: pip install psycopg2-binary")
            self.connection = None

    def run_query(self, query: str) -> pd.DataFrame:
        """Execute Redshift SQL query"""
        if not self.connection:
            return pd.DataFrame()

        try:
            cursor = self.connection.cursor()

            # Execute query with timing
            start_time = time.time()
            cursor.execute(query)
            execution_time = time.time() - start_time

            # Fetch results
            if cursor.description:
                columns = [desc[0] for desc in cursor.description]
                results = cursor.fetchall()
                df = pd.DataFrame(results, columns=columns)
            else:
                df = pd.DataFrame()
                logger.info("Query executed (no results returned)")

            cursor.close()

            logger.info(f"Query executed in {execution_time:.2f}s. Returned {len(df)} rows.")
            return df

        except Exception as e:
            logger.error(f"Query execution failed: {e}")
            return pd.DataFrame()

    def create_table_from_dataframe(self, df: pd.DataFrame, table_name: str,
                                  schema: str = 'public', if_exists: str = 'replace') -> bool:
        """Create Redshift table from pandas DataFrame"""
        if not self.connection:
            return False

        try:
            # Generate CREATE TABLE statement
            columns = []
            for col, dtype in df.dtypes.items():
                if dtype == 'int64':
                    sql_type = 'BIGINT'
                elif dtype == 'float64':
                    sql_type = 'FLOAT'
                elif dtype == 'bool':
                    sql_type = 'BOOLEAN'
                else:
                    sql_type = 'VARCHAR(255)'

                columns.append(f'"{col}" {sql_type}')

            columns_str = ', '.join(columns)
            create_query = f'CREATE TABLE IF NOT EXISTS {schema}."{table_name}" ({columns_str})'

            # Drop table if exists and replace
            if if_exists == 'replace':
                drop_query = f'DROP TABLE IF EXISTS {schema}."{table_name}"'
                cursor = self.connection.cursor()
                cursor.execute(drop_query)
                self.connection.commit()
                cursor.close()

            # Create table
            cursor = self.connection.cursor()
            cursor.execute(create_query)
            self.connection.commit()

            # Insert data
            df.to_sql(table_name, self.connection, schema=schema, if_exists='append', index=False)

            cursor.close()
            logger.info(f"Created table {schema}.{table_name} with {len(df)} rows")
            return True

        except Exception as e:
            logger.error(f"Failed to create table: {e}")
            return False

    def get_cluster_info(self) -> Dict[str, Any]:
        """Get Redshift cluster information"""
        try:
            import boto3
            redshift_client = boto3.client('redshift')

            if self.cluster_id:
                response = redshift_client.describe_clusters(ClusterIdentifier=self.cluster_id)
                cluster = response['Clusters'][0]

                return {
                    'cluster_identifier': cluster['ClusterIdentifier'],
                    'status': cluster['ClusterStatus'],
                    'node_type': cluster['NodeType'],
                    'number_of_nodes': cluster['NumberOfNodes'],
                    'total_storage_gb': cluster.get('TotalStorageCapacityInMegaBytes', 0) / 1024,
                    'endpoint': cluster['Endpoint']['Address'],
                    'port': cluster['Endpoint']['Port']
                }
            else:
                return {'error': 'No cluster ID provided'}

        except Exception as e:
            logger.error(f"Failed to get cluster info: {e}")
            return {}

def create_sample_data():
    """Create sample data for analysis"""
    os.makedirs('/tmp/bigquery_demo', exist_ok=True)

    # Create large sample dataset
    import random
    from datetime import datetime, timedelta

    # Generate 100,000 listening events
    events = []
    base_date = datetime.now() - timedelta(days=90)

    songs = [f"song_{i}" for i in range(1, 1001)]
    users = [f"user_{i}" for i in range(1, 10001)]
    countries = ['USA', 'UK', 'Canada', 'Australia', 'Germany', 'France', 'Japan', 'Brazil']

    for i in range(100000):
        event_time = base_date + timedelta(seconds=random.randint(0, 7776000))  # 90 days

        event = {
            'event_id': i + 1,
            'user_id': random.choice(users),
            'song_id': random.choice(songs),
            'timestamp': event_time.isoformat(),
            'duration_played': random.randint(10, 500),
            'device_type': random.choice(['mobile', 'desktop', 'tablet', 'smart_tv']),
            'country': random.choice(countries),
            'session_id': f"session_{random.randint(1, 50000)}",
            'completion_rate': round(random.uniform(0.1, 1.0), 2)
        }
        events.append(event)

    # Save to CSV
    events_df = pd.DataFrame(events)
    events_csv = '/tmp/bigquery_demo/listening_events.csv'
    events_df.to_csv(events_csv, index=False)

    # Create users data
    users_data = []
    for user_id in users:
        user = {
            'user_id': user_id,
            'registration_date': (base_date - timedelta(days=random.randint(0, 365))).isoformat(),
            'country': random.choice(countries),
            'subscription_type': random.choice(['free', 'premium', 'student']),
            'total_listening_hours': round(random.uniform(0, 500), 1)
        }
        users_data.append(user)

    users_df = pd.DataFrame(users_data)
    users_csv = '/tmp/bigquery_demo/users.csv'
    users_df.to_csv(users_csv, index=False)

    logger.info(f"Created sample data: {len(events)} events, {len(users_data)} users")

    return events_csv, users_csv

def demonstrate_bigquery_analysis():
    """Demonstrate BigQuery analysis capabilities"""

    print("=== Google BigQuery Analysis ===\n")

    # Note: This would require actual GCP credentials and project
    print("BigQuery Setup Requirements:")
    print("1. Google Cloud Project with BigQuery API enabled")
    print("2. Service account with BigQuery permissions")
    print("3. Billing account configured")
    print()

    # Create sample data
    events_csv, users_csv = create_sample_data()

    print("Sample Analysis Queries:")
    print()

    bigquery_queries = {
        'user_engagement': '''
        SELECT
            user_id,
            COUNT(*) as total_plays,
            SUM(duration_played) as total_duration_seconds,
            AVG(duration_played) as avg_duration_seconds,
            COUNT(DISTINCT song_id) as unique_songs,
            COUNT(DISTINCT DATE(timestamp)) as active_days,
            AVG(completion_rate) as avg_completion_rate
        FROM `music_streaming.events`
        GROUP BY user_id
        ORDER BY total_plays DESC
        LIMIT 10
        ''',

        'song_popularity': '''
        SELECT
            song_id,
            COUNT(*) as total_plays,
            SUM(duration_played) as total_duration_seconds,
            COUNT(DISTINCT user_id) as unique_listeners,
            AVG(completion_rate) as avg_completion_rate,
            COUNT(DISTINCT country) as countries_reached
        FROM `music_streaming.events`
        GROUP BY song_id
        ORDER BY total_plays DESC
        LIMIT 10
        ''',

        'geographic_analysis': '''
        WITH country_stats AS (
            SELECT
                country,
                COUNT(*) as total_plays,
                COUNT(DISTINCT user_id) as unique_users,
                SUM(duration_played) as total_duration,
                AVG(duration_played) as avg_duration
            FROM `music_streaming.events`
            GROUP BY country
        )
        SELECT
            *,
            ROUND(total_duration / 3600, 2) as total_hours,
            ROUND(total_plays * 1.0 / unique_users, 2) as avg_plays_per_user
        FROM country_stats
        ORDER BY total_plays DESC
        ''',

        'time_series_analysis': '''
        SELECT
            DATE(timestamp) as date,
            COUNT(*) as daily_plays,
            COUNT(DISTINCT user_id) as daily_users,
            SUM(duration_played) as daily_duration,
            AVG(duration_played) as avg_session_length
        FROM `music_streaming.events`
        WHERE timestamp >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 30 DAY)
        GROUP BY DATE(timestamp)
        ORDER BY date DESC
        ''',

        'device_usage_analysis': '''
        SELECT
            device_type,
            COUNT(*) as total_plays,
            COUNT(DISTINCT user_id) as unique_users,
            SUM(duration_played) as total_duration,
            ROUND(COUNT(*) * 100.0 / SUM(COUNT(*)) OVER (), 2) as usage_percentage
        FROM `music_streaming.events`
        GROUP BY device_type
        ORDER BY total_plays DESC
        ''',

        'advanced_analytics': '''
        WITH user_segments AS (
            SELECT
                user_id,
                CASE
                    WHEN COUNT(*) >= 100 THEN 'Power User'
                    WHEN COUNT(*) >= 50 THEN 'Regular User'
                    WHEN COUNT(*) >= 10 THEN 'Casual User'
                    ELSE 'New User'
                END as user_segment,
                SUM(duration_played) as total_duration,
                COUNT(DISTINCT song_id) as unique_songs
            FROM `music_streaming.events`
            GROUP BY user_id
        )
        SELECT
            user_segment,
            COUNT(*) as user_count,
            AVG(total_duration) as avg_total_duration,
            AVG(unique_songs) as avg_unique_songs,
            ROUND(COUNT(*) * 100.0 / SUM(COUNT(*)) OVER (), 2) as segment_percentage
        FROM user_segments
        GROUP BY user_segment
        ORDER BY user_count DESC
        '''
    }

    for query_name, query in bigquery_queries.items():
        print(f"{query_name.replace('_', ' ').title()}:")
        print(query.strip())
        print("-" * 50)

    # Cost estimation example
    print("Cost Estimation Example:")
    sample_query = bigquery_queries['user_engagement']
    print(f"Sample query would process approximately 10-50 GB of data")
    print("Estimated cost: $0.05 - $0.25 per execution")
    print()

def demonstrate_redshift_analysis():
    """Demonstrate Amazon Redshift analysis capabilities"""

    print("=== Amazon Redshift Analysis ===\n")

    print("Redshift Setup Requirements:")
    print("1. Redshift cluster provisioned")
    print("2. Database and user credentials")
    print("3. VPC security groups configured")
    print("4. Data loaded into tables")
    print()

    redshift_queries = {
        'user_behavior_analysis': '''
        SELECT
            u.user_id,
            u.subscription_type,
            u.country,
            COUNT(e.event_id) as total_plays,
            SUM(e.duration_played) as total_duration,
            AVG(e.duration_played) as avg_session_length,
            COUNT(DISTINCT e.song_id) as unique_songs,
            COUNT(DISTINCT DATE(e.timestamp)) as active_days
        FROM users u
        LEFT JOIN listening_events e ON u.user_id = e.user_id
        GROUP BY u.user_id, u.subscription_type, u.country
        ORDER BY total_plays DESC
        LIMIT 20
        ''',

        'song_performance_metrics': '''
        SELECT
            song_id,
            COUNT(*) as total_plays,
            SUM(duration_played) as total_listening_time,
            COUNT(DISTINCT user_id) as unique_listeners,
            AVG(completion_rate) as avg_completion_rate,
            PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY duration_played) as median_session_length,
            PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY duration_played) as p95_session_length
        FROM listening_events
        GROUP BY song_id
        ORDER BY total_plays DESC
        LIMIT 15
        ''',

        'cohort_analysis': '''
        WITH user_first_session AS (
            SELECT
                user_id,
                MIN(DATE(timestamp)) as first_session_date
            FROM listening_events
            GROUP BY user_id
        ),
        user_weekly_activity AS (
            SELECT
                u.user_id,
                u.first_session_date,
                DATE_TRUNC('week', e.timestamp) as activity_week,
                COUNT(*) as weekly_plays,
                SUM(duration_played) as weekly_duration
            FROM user_first_session u
            JOIN listening_events e ON u.user_id = e.user_id
            GROUP BY u.user_id, u.first_session_date, DATE_TRUNC('week', e.timestamp)
        )
        SELECT
            first_session_date,
            activity_week,
            COUNT(DISTINCT user_id) as active_users,
            SUM(weekly_plays) as total_plays,
            AVG(weekly_duration) as avg_duration_per_user
        FROM user_weekly_activity
        GROUP BY first_session_date, activity_week
        ORDER BY first_session_date, activity_week
        ''',

        'geographic_insights': '''
        SELECT
            country,
            device_type,
            COUNT(*) as total_sessions,
            COUNT(DISTINCT user_id) as unique_users,
            SUM(duration_played) as total_duration_hours,
            AVG(duration_played) as avg_session_length,
            ROUND(STDDEV(duration_played), 2) as session_length_stddev
        FROM listening_events
        GROUP BY country, device_type
        ORDER BY country, total_sessions DESC
        ''',

        'time_based_patterns': '''
        SELECT
            DATE_TRUNC('hour', timestamp) as hour_of_day,
            COUNT(*) as plays_in_hour,
            COUNT(DISTINCT user_id) as unique_users_in_hour,
            AVG(duration_played) as avg_duration_in_hour
        FROM listening_events
        WHERE timestamp >= CURRENT_DATE - INTERVAL '30 days'
        GROUP BY DATE_TRUNC('hour', timestamp)
        ORDER BY hour_of_day
        ''',

        'advanced_segmentation': '''
        WITH user_features AS (
            SELECT
                user_id,
                COUNT(*) as total_plays,
                SUM(duration_played) as total_duration,
                COUNT(DISTINCT song_id) as unique_songs,
                COUNT(DISTINCT DATE(timestamp)) as active_days,
                AVG(completion_rate) as avg_completion,
                MAX(timestamp) as last_activity,
                MIN(timestamp) as first_activity
            FROM listening_events
            GROUP BY user_id
        ),
        user_segments AS (
            SELECT
                *,
                CASE
                    WHEN total_plays >= 100 AND active_days >= 20 THEN 'Power User'
                    WHEN total_plays >= 50 AND active_days >= 10 THEN 'Regular User'
                    WHEN total_plays >= 10 THEN 'Casual User'
                    ELSE 'New User'
                END as user_segment,
                CASE
                    WHEN avg_completion >= 0.8 THEN 'High Engagement'
                    WHEN avg_completion >= 0.5 THEN 'Medium Engagement'
                    ELSE 'Low Engagement'
                END as engagement_level
            FROM user_features
        )
        SELECT
            user_segment,
            engagement_level,
            COUNT(*) as user_count,
            AVG(total_plays) as avg_plays,
            AVG(total_duration) as avg_duration,
            AVG(unique_songs) as avg_unique_songs
        FROM user_segments
        GROUP BY user_segment, engagement_level
        ORDER BY user_count DESC
        '''
    }

    for query_name, query in redshift_queries.items():
        print(f"{query_name.replace('_', ' ').title()}:")
        print(query.strip())
        print("-" * 50)

    print("Performance Optimization Tips:")
    print("1. Use DISTKEY on frequently joined columns")
    print("2. Use SORTKEY on frequently filtered columns")
    print("3. Distribute data evenly across nodes")
    print("4. Use appropriate compression encodings")
    print("5. Monitor query performance with EXPLAIN")
    print()

def create_analysis_pipeline():
    """Create complete analysis pipeline"""

    pipeline_code = '''
from bigquery_analyzer import BigQueryAnalyzer
from redshift_analyzer import RedshiftAnalyzer
import pandas as pd
import json
from datetime import datetime

def run_complete_analysis():
    """
    Run complete analysis pipeline on both BigQuery and Redshift
    """

    print("Starting comprehensive data analysis...")

    # BigQuery Analysis
    print("\\n=== BigQuery Analysis ===")

    bq_config = {
        'project_id': 'your-gcp-project',
        'credentials_file': '/path/to/service-account.json'
    }

    bq_analyzer = BigQueryAnalyzer(**bq_config)

    # Create dataset and load data
    bq_analyzer.create_dataset('music_streaming_analysis')

    # Load sample data (in practice, use actual data)
    # bq_analyzer.create_table_from_csv('music_streaming_analysis', 'events', 'events.csv')
    # bq_analyzer.create_table_from_csv('music_streaming_analysis', 'users', 'users.csv')

    # Run key analyses
    analyses = {
        'top_songs': """
        SELECT song_id, COUNT(*) as plays
        FROM `music_streaming_analysis.events`
        GROUP BY song_id
        ORDER BY plays DESC
        LIMIT 10
        """,

        'user_engagement': """
        SELECT
            user_id,
            COUNT(*) as total_plays,
            SUM(duration_played)/3600 as total_hours
        FROM `music_streaming_analysis.events`
        GROUP BY user_id
        HAVING total_plays > 10
        ORDER BY total_hours DESC
        LIMIT 10
        """
    }

    bq_results = {}
    for analysis_name, query in analyses.items():
        print(f"Running {analysis_name} analysis...")
        result = bq_analyzer.run_query(query)
        bq_results[analysis_name] = result

        # Estimate cost
        cost_estimate = bq_analyzer.get_query_cost_estimate(query)
        print(f"Estimated cost: ${cost_estimate.get('estimated_cost_usd', 0):.4f}")

    # Redshift Analysis
    print("\\n=== Redshift Analysis ===")

    rs_config = {
        'host': 'your-cluster.endpoint.amazonaws.com',
        'port': 5439,
        'database': 'music_streaming',
        'user': 'your_username',
        'password': 'your_password'
    }

    rs_analyzer = RedshiftAnalyzer(**rs_config)

    # Load data into Redshift (in practice, use COPY command)
    # rs_analyzer.create_table_from_dataframe(events_df, 'listening_events')
    # rs_analyzer.create_table_from_dataframe(users_df, 'users')

    # Run analyses
    rs_analyses = {
        'geographic_distribution': """
        SELECT country, COUNT(*) as total_plays,
               COUNT(DISTINCT user_id) as unique_users
        FROM listening_events
        GROUP BY country
        ORDER BY total_plays DESC
        """,

        'device_preferences': """
        SELECT device_type, COUNT(*) as usage_count,
               ROUND(COUNT(*) * 100.0 / SUM(COUNT(*)) OVER (), 2) as percentage
        FROM listening_events
        GROUP BY device_type
        ORDER BY usage_count DESC
        """
    }

    rs_results = {}
    for analysis_name, query in rs_analyses.items():
        print(f"Running {analysis_name} analysis...")
        result = rs_analyzer.run_query(query)
        rs_results[analysis_name] = result

    # Generate comprehensive report
    report = {
        'analysis_timestamp': datetime.now().isoformat(),
        'bigquery_results': {
            name: df.to_dict('records')[:5]  # First 5 records
            for name, df in bq_results.items()
        },
        'redshift_results': {
            name: df.to_dict('records')[:5]  # First 5 records
            for name, df in rs_results.items()
        },
        'performance_insights': {
            'bigquery_advantages': [
                'Serverless - no infrastructure management',
                'Automatic scaling',
                'Integrated with GCP ecosystem',
                'Strong SQL support with extensions'
            ],
            'redshift_advantages': [
                'High performance for complex queries',
                'Flexible schema evolution',
                'Advanced analytics functions',
                'Integration with AWS ecosystem'
            ],
            'use_cases': {
                'bigquery_best_for': [
                    'Ad-hoc analytics',
                    'Data exploration',
                    'Machine learning integration',
                    'Real-time dashboards'
                ],
                'redshift_best_for': [
                    'Complex ETL pipelines',
                    'Historical data analysis',
                    'Large-scale reporting',
                    'Advanced analytics workloads'
                ]
            }
        }
    }

    # Save report
    with open('analysis_report.json', 'w') as f:
        json.dump(report, f, indent=2, default=str)

    print("\\nAnalysis completed. Report saved to analysis_report.json")

    return report

def compare_performance():
    """
    Compare performance characteristics of BigQuery vs Redshift
    """

    comparison = {
        'query_performance': {
            'bigquery': {
                'strengths': ['Fast for ad-hoc queries', 'Global network', 'Automatic optimization'],
                'limitations': ['Cost for large scans', 'Limited concurrent queries on free tier']
            },
            'redshift': {
                'strengths': ['Predictable performance', 'High concurrency', 'Advanced query optimization'],
                'limitations': ['Infrastructure management', 'Scaling complexity']
            }
        },

        'cost_structure': {
            'bigquery': {
                'model': 'Pay per query (bytes processed)',
                'advantages': ['No upfront costs', 'Automatic scaling'],
                'considerations': ['Cost can scale with usage', 'Storage costs separate']
            },
            'redshift': {
                'model': 'Pay for provisioned capacity',
                'advantages': ['Predictable costs', 'Reserved instance discounts'],
                'considerations': ['Upfront provisioning', 'Potential over-provisioning']
            }
        },

        'scalability': {
            'bigquery': {
                'automatic': True,
                'max_concurrent_queries': 'Unlimited (with quotas)',
                'data_size': 'Petabytes+'
            },
            'redshift': {
                'automatic': False,
                'max_concurrent_queries': 'Depends on cluster size',
                'data_size': 'Up to ~128 PB with RA3'
            }
        },

        'ecosystem_integration': {
            'bigquery': ['GCP services', 'Data Studio', 'AI Platform', 'Cloud Storage'],
            'redshift': ['AWS services', 'QuickSight', 'SageMaker', 'S3']
        },

        'recommended_use_cases': {
            'bigquery': [
                'Interactive analytics',
                'Data science workflows',
                'Real-time dashboards',
                'Machine learning pipelines'
            ],
            'redshift': [
                'Enterprise data warehousing',
                'Complex ETL processes',
                'Historical reporting',
                'High-concurrency applications'
            ]
        }
    }

    return comparison

if __name__ == "__main__":
    # Run complete analysis
    report = run_complete_analysis()

    # Performance comparison
    perf_comparison = compare_performance()

    with open('performance_comparison.json', 'w') as f:
        json.dump(perf_comparison, f, indent=2)

    print("Performance comparison saved to performance_comparison.json")
'''

    with open('complete_analysis_pipeline.py', 'w') as f:
        f.write(pipeline_code.strip())

    print("Created complete analysis pipeline: complete_analysis_pipeline.py")

if __name__ == "__main__":
    demonstrate_bigquery_analysis()
    demonstrate_redshift_analysis()
    create_analysis_pipeline()

    print("\n=== Key Takeaways ===")
    print("1. BigQuery: Best for serverless analytics, fast ad-hoc queries, GCP integration")
    print("2. Redshift: Best for high-performance warehousing, complex ETL, AWS integration")
    print("3. Choose based on:")
    print("   - Query patterns (ad-hoc vs. complex)")
    print("   - Cost preferences (pay-per-use vs. provisioned)")
    print("   - Ecosystem requirements")
    print("   - Scalability needs")
    print("   - Team expertise")
    print("4. Both support standard SQL with extensions")
    print("5. Consider data transfer costs and network performance")
    print("6. Monitor query performance and costs regularly")