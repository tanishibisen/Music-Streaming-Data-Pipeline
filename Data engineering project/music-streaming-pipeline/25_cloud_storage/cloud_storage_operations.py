"""
Cloud Storage Operations: S3, GCS, and Azure Blob Storage
"""

import boto3
import os
import json
import pandas as pd
from datetime import datetime, timedelta
import logging
from typing import Dict, List, Optional, Any
import time

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class CloudStorageManager:
    """Unified interface for cloud storage operations across AWS S3, GCP GCS, and Azure Blob"""

    def __init__(self, cloud_provider: str, config: Dict[str, Any]):
        """
        Initialize cloud storage manager

        Args:
            cloud_provider: 'aws', 'gcp', or 'azure'
            config: Configuration dictionary with credentials and settings
        """
        self.cloud_provider = cloud_provider
        self.config = config
        self.client = None
        self._initialize_client()

    def _initialize_client(self):
        """Initialize the appropriate cloud storage client"""
        try:
            if self.cloud_provider == 'aws':
                self.client = boto3.client(
                    's3',
                    aws_access_key_id=self.config.get('aws_access_key_id'),
                    aws_secret_access_key=self.config.get('aws_secret_access_key'),
                    region_name=self.config.get('region', 'us-east-1')
                )
                self.bucket_name = self.config.get('bucket_name')

            elif self.cloud_provider == 'gcp':
                from google.cloud import storage
                os.environ['GOOGLE_APPLICATION_CREDENTIALS'] = self.config.get('credentials_file')
                self.client = storage.Client()
                self.bucket_name = self.config.get('bucket_name')
                self.bucket = self.client.bucket(self.bucket_name)

            elif self.cloud_provider == 'azure':
                from azure.storage.blob import BlobServiceClient
                account_url = f"https://{self.config['account_name']}.blob.core.windows.net"
                self.client = BlobServiceClient(
                    account_url=account_url,
                    credential=self.config['account_key']
                )
                self.container_name = self.config.get('container_name')

            else:
                raise ValueError(f"Unsupported cloud provider: {self.cloud_provider}")

            logger.info(f"Initialized {self.cloud_provider.upper()} storage client")

        except Exception as e:
            logger.error(f"Failed to initialize {self.cloud_provider} client: {e}")
            raise

    def upload_file(self, local_path: str, remote_path: str, metadata: Optional[Dict] = None) -> bool:
        """Upload a file to cloud storage"""
        try:
            if self.cloud_provider == 'aws':
                extra_args = {}
                if metadata:
                    extra_args['Metadata'] = metadata

                # Determine content type
                content_type = self._get_content_type(local_path)
                if content_type:
                    extra_args['ContentType'] = content_type

                self.client.upload_file(local_path, self.bucket_name, remote_path, ExtraArgs=extra_args)

            elif self.cloud_provider == 'gcp':
                blob = self.bucket.blob(remote_path)
                blob.metadata = metadata or {}
                blob.upload_from_filename(local_path)
                blob.content_type = self._get_content_type(local_path)

            elif self.cloud_provider == 'azure':
                blob_client = self.client.get_blob_client(
                    container=self.container_name,
                    blob=remote_path
                )

                with open(local_path, 'rb') as data:
                    blob_client.upload_blob(
                        data,
                        overwrite=True,
                        metadata=metadata,
                        content_type=self._get_content_type(local_path)
                    )

            logger.info(f"Successfully uploaded {local_path} to {remote_path}")
            return True

        except Exception as e:
            logger.error(f"Failed to upload {local_path}: {e}")
            return False

    def download_file(self, remote_path: str, local_path: str) -> bool:
        """Download a file from cloud storage"""
        try:
            if self.cloud_provider == 'aws':
                self.client.download_file(self.bucket_name, remote_path, local_path)

            elif self.cloud_provider == 'gcp':
                blob = self.bucket.blob(remote_path)
                blob.download_to_filename(local_path)

            elif self.cloud_provider == 'azure':
                blob_client = self.client.get_blob_client(
                    container=self.container_name,
                    blob=remote_path
                )

                with open(local_path, 'wb') as download_file:
                    download_stream = blob_client.download_blob()
                    download_file.write(download_stream.readall())

            logger.info(f"Successfully downloaded {remote_path} to {local_path}")
            return True

        except Exception as e:
            logger.error(f"Failed to download {remote_path}: {e}")
            return False

    def list_files(self, prefix: str = "", max_results: int = 100) -> List[Dict]:
        """List files in the storage bucket/container"""
        try:
            files = []

            if self.cloud_provider == 'aws':
                response = self.client.list_objects_v2(
                    Bucket=self.bucket_name,
                    Prefix=prefix,
                    MaxKeys=max_results
                )

                if 'Contents' in response:
                    for obj in response['Contents']:
                        files.append({
                            'name': obj['Key'],
                            'size': obj['Size'],
                            'last_modified': obj['LastModified'].isoformat(),
                            'etag': obj.get('ETag', '').strip('"')
                        })

            elif self.cloud_provider == 'gcp':
                blobs = self.bucket.list_blobs(prefix=prefix, max_results=max_results)
                for blob in blobs:
                    files.append({
                        'name': blob.name,
                        'size': blob.size,
                        'last_modified': blob.updated.isoformat(),
                        'etag': blob.etag
                    })

            elif self.cloud_provider == 'azure':
                container_client = self.client.get_container_client(self.container_name)
                blobs = container_client.list_blobs(name_starts_with=prefix, max_results=max_results)

                for blob in blobs:
                    files.append({
                        'name': blob.name,
                        'size': blob.size,
                        'last_modified': blob.last_modified.isoformat(),
                        'etag': blob.etag.strip('"')
                    })

            logger.info(f"Listed {len(files)} files with prefix '{prefix}'")
            return files

        except Exception as e:
            logger.error(f"Failed to list files: {e}")
            return []

    def delete_file(self, remote_path: str) -> bool:
        """Delete a file from cloud storage"""
        try:
            if self.cloud_provider == 'aws':
                self.client.delete_object(Bucket=self.bucket_name, Key=remote_path)

            elif self.cloud_provider == 'gcp':
                blob = self.bucket.blob(remote_path)
                blob.delete()

            elif self.cloud_provider == 'azure':
                blob_client = self.client.get_blob_client(
                    container=self.container_name,
                    blob=remote_path
                )
                blob_client.delete_blob()

            logger.info(f"Successfully deleted {remote_path}")
            return True

        except Exception as e:
            logger.error(f"Failed to delete {remote_path}: {e}")
            return False

    def get_file_metadata(self, remote_path: str) -> Optional[Dict]:
        """Get metadata for a file"""
        try:
            if self.cloud_provider == 'aws':
                response = self.client.head_object(Bucket=self.bucket_name, Key=remote_path)
                return {
                    'size': response.get('ContentLength'),
                    'content_type': response.get('ContentType'),
                    'last_modified': response.get('LastModified').isoformat(),
                    'metadata': response.get('Metadata', {}),
                    'etag': response.get('ETag', '').strip('"')
                }

            elif self.cloud_provider == 'gcp':
                blob = self.bucket.blob(remote_path)
                blob.reload()
                return {
                    'size': blob.size,
                    'content_type': blob.content_type,
                    'last_modified': blob.updated.isoformat(),
                    'metadata': blob.metadata or {},
                    'etag': blob.etag
                }

            elif self.cloud_provider == 'azure':
                blob_client = self.client.get_blob_client(
                    container=self.container_name,
                    blob=remote_path
                )
                properties = blob_client.get_blob_properties()
                return {
                    'size': properties.size,
                    'content_type': properties.content_type,
                    'last_modified': properties.last_modified.isoformat(),
                    'metadata': properties.metadata or {},
                    'etag': properties.etag.strip('"')
                }

        except Exception as e:
            logger.error(f"Failed to get metadata for {remote_path}: {e}")
            return None

    def create_presigned_url(self, remote_path: str, expiration: int = 3600) -> Optional[str]:
        """Create a presigned URL for temporary access"""
        try:
            if self.cloud_provider == 'aws':
                url = self.client.generate_presigned_url(
                    'get_object',
                    Params={'Bucket': self.bucket_name, 'Key': remote_path},
                    ExpiresIn=expiration
                )
                return url

            elif self.cloud_provider == 'gcp':
                blob = self.bucket.blob(remote_path)
                url = blob.generate_signed_url(expiration=expiration)
                return url

            elif self.cloud_provider == 'azure':
                blob_client = self.client.get_blob_client(
                    container=self.container_name,
                    blob=remote_path
                )
                url = blob_client.url  # Azure doesn't have built-in presigned URLs like S3
                return url

        except Exception as e:
            logger.error(f"Failed to create presigned URL for {remote_path}: {e}")
            return None

    def _get_content_type(self, file_path: str) -> str:
        """Determine content type based on file extension"""
        import mimetypes
        content_type, _ = mimetypes.guess_type(file_path)
        return content_type or 'application/octet-stream'

def create_sample_data():
    """Create sample data files for demonstration"""
    os.makedirs('/tmp/cloud_storage_demo', exist_ok=True)

    # Create sample CSV data
    users_data = {
        'user_id': range(1, 101),
        'username': [f'user_{i}' for i in range(1, 101)],
        'email': [f'user_{i}@example.com' for i in range(1, 101)],
        'country': ['USA', 'UK', 'Canada', 'Australia', 'Germany'] * 20,
        'registration_date': pd.date_range('2023-01-01', periods=100, freq='D').strftime('%Y-%m-%d')
    }

    users_df = pd.DataFrame(users_data)
    users_df.to_csv('/tmp/cloud_storage_demo/users.csv', index=False)

    # Create sample JSON data
    songs_data = [
        {'song_id': 1, 'title': 'Bohemian Rhapsody', 'artist': 'Queen', 'duration': 355},
        {'song_id': 2, 'title': 'Stairway to Heaven', 'artist': 'Led Zeppelin', 'duration': 482},
        {'song_id': 3, 'title': 'Hotel California', 'artist': 'Eagles', 'duration': 391}
    ]

    with open('/tmp/cloud_storage_demo/songs.json', 'w') as f:
        json.dump(songs_data, f, indent=2)

    # Create sample text file
    with open('/tmp/cloud_storage_demo/readme.txt', 'w') as f:
        f.write("Sample data for cloud storage demonstration\n")
        f.write("Generated on: " + datetime.now().isoformat() + "\n")

    logger.info("Created sample data files")

def demonstrate_cloud_storage():
    """Demonstrate cloud storage operations"""

    print("=== Cloud Storage Operations Demonstration ===\n")

    # Note: In a real scenario, you would configure actual credentials
    # For this demo, we'll show the code structure

    print("Available Cloud Providers:")
    print("- AWS S3")
    print("- Google Cloud Storage (GCS)")
    print("- Azure Blob Storage")
    print()

    # Create sample data
    create_sample_data()

    # Example configurations (replace with actual credentials)
    configs = {
        'aws': {
            'aws_access_key_id': 'your_access_key',
            'aws_secret_access_key': 'your_secret_key',
            'region': 'us-east-1',
            'bucket_name': 'music-streaming-data'
        },
        'gcp': {
            'credentials_file': '/path/to/service-account.json',
            'bucket_name': 'music-streaming-data'
        },
        'azure': {
            'account_name': 'your_storage_account',
            'account_key': 'your_account_key',
            'container_name': 'music-data'
        }
    }

    print("Example Operations:")
    print("1. Upload files to cloud storage")
    print("2. List files in storage")
    print("3. Download files from storage")
    print("4. Get file metadata")
    print("5. Create presigned URLs")
    print("6. Delete files from storage")
    print()

    print("Sample Code Structure:")
    print("""
# Initialize storage manager
storage = CloudStorageManager('aws', configs['aws'])

# Upload files
storage.upload_file('/tmp/cloud_storage_demo/users.csv', 'data/users.csv')
storage.upload_file('/tmp/cloud_storage_demo/songs.json', 'data/songs.json')

# List files
files = storage.list_files('data/')
for file in files:
    print(f"File: {file['name']}, Size: {file['size']} bytes")

# Get metadata
metadata = storage.get_file_metadata('data/users.csv')
print(f"Content Type: {metadata['content_type']}")

# Create presigned URL
url = storage.create_presigned_url('data/users.csv', expiration=3600)
print(f"Presigned URL: {url}")

# Download file
storage.download_file('data/users.csv', '/tmp/downloaded_users.csv')

# Clean up
storage.delete_file('data/users.csv')
""")

def create_cloud_storage_pipeline():
    """Create a complete cloud storage pipeline example"""

    print("\n=== Cloud Storage Pipeline Example ===\n")

    pipeline_code = '''
from cloud_storage_manager import CloudStorageManager
import pandas as pd
import json
from datetime import datetime

def etl_pipeline_to_cloud():
    """
    Complete ETL pipeline that processes data and stores in cloud storage
    """

    # Initialize cloud storage (choose your provider)
    storage_config = {
        'aws_access_key_id': 'your_key',
        'aws_secret_access_key': 'your_secret',
        'region': 'us-east-1',
        'bucket_name': 'music-streaming-etl'
    }

    storage = CloudStorageManager('aws', storage_config)

    # Extract: Load raw data
    print("Extracting data...")
    users_df = pd.read_csv('raw_data/users.csv')
    events_df = pd.read_csv('raw_data/listening_events.csv')

    # Transform: Process data
    print("Transforming data...")

    # Clean and enrich user data
    users_df['registration_date'] = pd.to_datetime(users_df['registration_date'])
    users_df['account_age_days'] = (pd.Timestamp.now() - users_df['registration_date']).dt.days

    # Aggregate listening events
    user_stats = events_df.groupby('user_id').agg({
        'duration_played': ['sum', 'mean', 'count'],
        'song_id': 'nunique'
    }).round(2)

    user_stats.columns = ['total_duration', 'avg_duration', 'total_plays', 'unique_songs']
    user_stats = user_stats.reset_index()

    # Load: Save to cloud storage
    print("Loading to cloud storage...")

    # Save processed data
    timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')

    # Upload user data
    users_file = f"processed/users_{timestamp}.parquet"
    users_df.to_parquet('/tmp/temp_users.parquet', index=False)
    storage.upload_file('/tmp/temp_users.parquet', users_file,
                       metadata={'processed_at': timestamp, 'record_count': str(len(users_df))})

    # Upload user statistics
    stats_file = f"processed/user_stats_{timestamp}.json"
    with open('/tmp/temp_stats.json', 'w') as f:
        json.dump(user_stats.to_dict('records'), f, indent=2)
    storage.upload_file('/tmp/temp_stats.json', stats_file,
                       metadata={'processed_at': timestamp, 'metric_type': 'user_engagement'})

    # Create data catalog
    catalog = {
        'dataset': 'music_streaming_analytics',
        'version': timestamp,
        'files': [
            {
                'name': users_file,
                'type': 'user_data',
                'format': 'parquet',
                'record_count': len(users_df),
                'columns': list(users_df.columns)
            },
            {
                'name': stats_file,
                'type': 'user_statistics',
                'format': 'json',
                'record_count': len(user_stats),
                'metrics': list(user_stats.columns)
            }
        ]
    }

    # Upload catalog
    catalog_file = f"catalog/{timestamp}.json"
    with open('/tmp/temp_catalog.json', 'w') as f:
        json.dump(catalog, f, indent=2)
    storage.upload_file('/tmp/temp_catalog.json', catalog_file,
                       metadata={'type': 'data_catalog', 'version': timestamp})

    print(f"Pipeline completed. Files uploaded to cloud storage with timestamp {timestamp}")

    # Return catalog for downstream processing
    return catalog

def retrieve_data_from_cloud(storage_config, catalog_file):
    """
    Retrieve and process data from cloud storage
    """

    storage = CloudStorageManager('aws', storage_config)

    # Download catalog
    storage.download_file(catalog_file, '/tmp/catalog.json')
    with open('/tmp/catalog.json', 'r') as f:
        catalog = json.load(f)

    print(f"Retrieved catalog for dataset: {catalog['dataset']}")

    # Download and process each file
    for file_info in catalog['files']:
        remote_path = file_info['name']
        local_path = f"/tmp/{remote_path.replace('/', '_')}"

        storage.download_file(remote_path, local_path)

        if file_info['format'] == 'parquet':
            df = pd.read_parquet(local_path)
            print(f"Loaded {len(df)} records from {remote_path}")
        elif file_info['format'] == 'json':
            with open(local_path, 'r') as f:
                data = json.load(f)
            print(f"Loaded {len(data)} records from {remote_path}")

    return catalog

# Usage example
if __name__ == "__main__":
    # Run ETL pipeline
    catalog = etl_pipeline_to_cloud()

    # Later, retrieve data for analysis
    catalog_file = catalog['files'][2]['name']  # catalog file
    retrieved_catalog = retrieve_data_from_cloud(storage_config, catalog_file)
'''

    print("Complete ETL Pipeline Code:")
    print(pipeline_code)

    # Save the pipeline code
    with open('cloud_storage_pipeline.py', 'w') as f:
        f.write(pipeline_code.strip())

    print("Pipeline code saved to 'cloud_storage_pipeline.py'")

if __name__ == "__main__":
    demonstrate_cloud_storage()
    create_cloud_storage_pipeline()

    print("\n=== Key Features Demonstrated ===")
    print("1. Unified interface for AWS S3, GCP Cloud Storage, and Azure Blob Storage")
    print("2. File upload/download with metadata support")
    print("3. File listing and metadata retrieval")
    print("4. Presigned URL generation for temporary access")
    print("5. Complete ETL pipeline example")
    print("6. Data catalog management")
    print("7. Error handling and logging")
    print("8. Content type detection")
    print("9. Cross-cloud compatibility")