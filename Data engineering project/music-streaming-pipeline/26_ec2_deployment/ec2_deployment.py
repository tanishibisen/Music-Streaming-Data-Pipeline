"""
AWS EC2 Deployment: Launch Instance and Deploy Data Pipeline
"""

import boto3
import json
import time
import logging
from typing import Dict, List, Optional, Any
import paramiko
import os

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class EC2DataPipelineDeployer:
    """Deploy data pipeline on AWS EC2"""

    def __init__(self, region: str = 'us-east-1'):
        """
        Initialize EC2 deployer

        Args:
            region: AWS region for deployment
        """
        self.region = region
        self.ec2_client = boto3.client('ec2', region_name=region)
        self.ec2_resource = boto3.resource('ec2', region_name=region)
        self.ssm_client = boto3.client('ssm', region_name=region)

        # Instance configuration
        self.instance_config = {
            'ImageId': 'ami-0c55b159cbfafe1d0',  # Amazon Linux 2 AMI
            'InstanceType': 't3.medium',
            'MinCount': 1,
            'MaxCount': 1,
            'KeyName': 'data-pipeline-key',  # Will be created if doesn't exist
            'SecurityGroupIds': [],
            'UserData': self._get_user_data_script(),
            'TagSpecifications': [{
                'ResourceType': 'instance',
                'Tags': [
                    {'Key': 'Name', 'Value': 'music-streaming-pipeline'},
                    {'Key': 'Environment', 'Value': 'development'},
                    {'Key': 'Project', 'Value': 'data-engineering'}
                ]
            }]
        }

    def _get_user_data_script(self) -> str:
        """Generate user data script for EC2 instance initialization"""
        user_data = """#!/bin/bash
# Update system
yum update -y

# Install required packages
yum install -y python3 python3-pip git java-11-amazon-corretto-headless wget

# Install Python packages
pip3 install pandas pyspark boto3 kafka-python sqlalchemy sqlite3

# Install Apache Spark
wget https://downloads.apache.org/spark/spark-3.3.2/spark-3.3.2-bin-hadoop3.tgz
tar -xzf spark-3.3.2-bin-hadoop3.tgz
mv spark-3.3.2-bin-hadoop3 /opt/spark
echo 'export SPARK_HOME=/opt/spark' >> /home/ec2-user/.bashrc
echo 'export PATH=$PATH:$SPARK_HOME/bin:$SPARK_HOME/sbin' >> /home/ec2-user/.bashrc

# Install Apache Kafka
wget https://downloads.apache.org/kafka/3.4.0/kafka_2.12-3.4.0.tgz
tar -xzf kafka_2.12-3.4.0.tgz
mv kafka_2.12-3.4.0 /opt/kafka
echo 'export KAFKA_HOME=/opt/kafka' >> /home/ec2-user/.bashrc
echo 'export PATH=$PATH:$KAFKA_HOME/bin' >> /home/ec2-user/.bashrc

# Create application directory
mkdir -p /home/ec2-user/data-pipeline
cd /home/ec2-user/data-pipeline

# Clone or create pipeline code (would be replaced with actual repo)
cat > requirements.txt << EOF
pandas==1.5.3
pyspark==3.3.2
boto3==1.26.0
kafka-python==2.0.2
sqlalchemy==1.4.46
fastapi==0.95.0
uvicorn==0.21.1
EOF

pip3 install -r requirements.txt

# Create data directory
mkdir -p /home/ec2-user/data-pipeline/data
mkdir -p /home/ec2-user/data-pipeline/logs
mkdir -p /home/ec2-user/data-pipeline/checkpoints

# Set permissions
chown -R ec2-user:ec2-user /home/ec2-user/data-pipeline
chown -R ec2-user:ec2-user /opt/spark
chown -R ec2-user:ec2-user /opt/kafka

# Create startup script
cat > /home/ec2-user/start_pipeline.sh << 'EOF'
#!/bin/bash
cd /home/ec2-user/data-pipeline

# Start Zookeeper (for Kafka)
$KAFKA_HOME/bin/zookeeper-server-start.sh -daemon $KAFKA_HOME/config/zookeeper.properties

# Wait for Zookeeper
sleep 10

# Start Kafka
$KAFKA_HOME/bin/kafka-server-start.sh -daemon $KAFKA_HOME/config/server.properties

# Wait for Kafka
sleep 10

# Start the data pipeline
python3 pipeline_service.py &
echo $! > pipeline.pid

echo "Data pipeline started with PID $(cat pipeline.pid)"
EOF

chmod +x /home/ec2-user/start_pipeline.sh

# Auto-start pipeline on boot
echo '/home/ec2-user/start_pipeline.sh' >> /etc/rc.local
chmod +x /etc/rc.d/rc.local

echo "EC2 instance initialization completed"
"""
        return user_data

    def create_security_group(self) -> str:
        """Create security group for the EC2 instance"""
        try:
            response = self.ec2_client.create_security_group(
                GroupName='data-pipeline-sg',
                Description='Security group for music streaming data pipeline',
                TagSpecifications=[{
                    'ResourceType': 'security-group',
                    'Tags': [
                        {'Key': 'Name', 'Value': 'data-pipeline-sg'},
                        {'Key': 'Project', 'Value': 'music-streaming'}
                    ]
                }]
            )

            security_group_id = response['GroupId']

            # Add inbound rules
            self.ec2_client.authorize_security_group_ingress(
                GroupId=security_group_id,
                IpPermissions=[
                    {
                        'IpProtocol': 'tcp',
                        'FromPort': 22,
                        'ToPort': 22,
                        'IpRanges': [{'CidrIp': '0.0.0.0/0'}]  # SSH - restrict in production
                    },
                    {
                        'IpProtocol': 'tcp',
                        'FromPort': 9092,
                        'ToPort': 9092,
                        'IpRanges': [{'CidrIp': '0.0.0.0/0'}]  # Kafka
                    },
                    {
                        'IpProtocol': 'tcp',
                        'FromPort': 8080,
                        'ToPort': 8080,
                        'IpRanges': [{'CidrIp': '0.0.0.0/0'}]  # API
                    }
                ]
            )

            logger.info(f"Created security group: {security_group_id}")
            return security_group_id

        except Exception as e:
            logger.error(f"Failed to create security group: {e}")
            raise

    def create_key_pair(self, key_name: str) -> str:
        """Create EC2 key pair"""
        try:
            response = self.ec2_client.create_key_pair(KeyName=key_name)
            private_key = response['KeyMaterial']

            # Save private key
            key_file = f"{key_name}.pem"
            with open(key_file, 'w') as f:
                f.write(private_key)
            os.chmod(key_file, 0o400)

            logger.info(f"Created key pair: {key_name}")
            return key_file

        except self.ec2_client.exceptions.ClientError as e:
            if 'InvalidKeyPair.Duplicate' in str(e):
                logger.info(f"Key pair {key_name} already exists")
                return f"{key_name}.pem"
            else:
                raise

    def launch_instance(self) -> Dict[str, Any]:
        """Launch EC2 instance with data pipeline"""
        try:
            # Create security group
            sg_id = self.create_security_group()
            self.instance_config['SecurityGroupIds'] = [sg_id]

            # Create key pair
            key_file = self.create_key_pair(self.instance_config['KeyName'])

            # Launch instance
            response = self.ec2_client.run_instances(**self.instance_config)

            instance_id = response['Instances'][0]['InstanceId']
            instance = self.ec2_resource.Instance(instance_id)

            logger.info(f"Launched EC2 instance: {instance_id}")

            # Wait for instance to be running
            logger.info("Waiting for instance to be running...")
            instance.wait_until_running()

            # Get instance details
            instance.reload()
            public_ip = instance.public_ip_address

            instance_info = {
                'instance_id': instance_id,
                'public_ip': public_ip,
                'private_ip': instance.private_ip_address,
                'state': instance.state['Name'],
                'key_file': key_file,
                'security_group': sg_id,
                'launch_time': instance.launch_time.isoformat()
            }

            logger.info(f"Instance running at: {public_ip}")
            return instance_info

        except Exception as e:
            logger.error(f"Failed to launch instance: {e}")
            raise

    def wait_for_instance_ready(self, instance_id: str, timeout: int = 600) -> bool:
        """Wait for instance to be fully initialized"""
        start_time = time.time()

        while time.time() - start_time < timeout:
            try:
                # Check if SSH is available
                instance = self.ec2_resource.Instance(instance_id)
                if instance.state['Name'] == 'running':
                    # Try to connect via SSM (if SSM agent is running)
                    response = self.ssm_client.describe_instance_information(
                        Filters=[{'Key': 'InstanceIds', 'Values': [instance_id]}]
                    )

                    if response['InstanceInformationList']:
                        logger.info("Instance is ready and SSM agent is running")
                        return True

                time.sleep(30)

            except Exception as e:
                logger.debug(f"Waiting for instance readiness: {e}")
                time.sleep(30)

        logger.warning("Timeout waiting for instance to be ready")
        return False

    def deploy_pipeline_code(self, instance_info: Dict[str, Any], pipeline_files: List[str]):
        """Deploy pipeline code to the instance"""
        try:
            # Establish SSH connection
            ssh = paramiko.SSHClient()
            ssh.set_missing_host_key_policy(paramiko.AutoAddPolicy())

            key = paramiko.RSAKey.from_private_key_file(instance_info['key_file'])
            ssh.connect(
                hostname=instance_info['public_ip'],
                username='ec2-user',
                pkey=key,
                timeout=60
            )

            # Create pipeline directory
            stdin, stdout, stderr = ssh.exec_command('mkdir -p /home/ec2-user/data-pipeline')
            if stderr.read():
                logger.warning("Directory creation warning")

            # Upload pipeline files
            sftp = ssh.open_sftp()
            for local_file in pipeline_files:
                if os.path.exists(local_file):
                    remote_file = f"/home/ec2-user/data-pipeline/{os.path.basename(local_file)}"
                    sftp.put(local_file, remote_file)
                    logger.info(f"Uploaded {local_file} to {remote_file}")
                else:
                    logger.warning(f"Local file not found: {local_file}")

            sftp.close()
            ssh.close()

            logger.info("Pipeline code deployment completed")

        except Exception as e:
            logger.error(f"Failed to deploy pipeline code: {e}")
            raise

    def start_pipeline_service(self, instance_info: Dict[str, Any]):
        """Start the data pipeline service on the instance"""
        try:
            ssh = paramiko.SSHClient()
            ssh.set_missing_host_key_policy(paramiko.AutoAddPolicy())

            key = paramiko.RSAKey.from_private_key_file(instance_info['key_file'])
            ssh.connect(
                hostname=instance_info['public_ip'],
                username='ec2-user',
                pkey=key,
                timeout=60
            )

            # Start the pipeline
            stdin, stdout, stderr = ssh.exec_command('/home/ec2-user/start_pipeline.sh')
            output = stdout.read().decode()
            error = stderr.read().decode()

            if error:
                logger.warning(f"Pipeline start warnings: {error}")

            logger.info(f"Pipeline start output: {output}")

            # Check if pipeline is running
            stdin, stdout, stderr = ssh.exec_command('ps aux | grep python3')
            process_list = stdout.read().decode()
            if 'pipeline_service.py' in process_list:
                logger.info("Data pipeline service is running")
            else:
                logger.warning("Data pipeline service may not be running")

            ssh.close()

        except Exception as e:
            logger.error(f"Failed to start pipeline service: {e}")
            raise

    def create_pipeline_service_code(self):
        """Create the main pipeline service code"""
        service_code = '''
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
import pandas as pd
import json
import uvicorn
import logging
from datetime import datetime
import threading
import time
from kafka import KafkaProducer, KafkaConsumer
from pyspark.sql import SparkSession
import boto3

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

app = FastAPI(title="Music Streaming Data Pipeline API")

# Initialize Spark
spark = SparkSession.builder \\
    .appName("MusicStreamingPipeline") \\
    .config("spark.sql.streaming.checkpointLocation", "/home/ec2-user/data-pipeline/checkpoints") \\
    .getOrCreate()

# Initialize Kafka producer
producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

# Data models
class ListeningEvent(BaseModel):
    user_id: int
    song_id: int
    duration: float
    timestamp: str
    device: str = "unknown"

class UserData(BaseModel):
    user_id: int
    username: str
    email: str
    country: str

# In-memory storage (use database in production)
events_store = []
users_store = []

@app.post("/events")
async def ingest_listening_event(event: ListeningEvent):
    """Ingest a listening event"""
    try:
        event_dict = event.dict()
        event_dict['ingested_at'] = datetime.now().isoformat()

        # Store locally
        events_store.append(event_dict)

        # Send to Kafka
        producer.send('listening_events', event_dict)
        producer.flush()

        logger.info(f"Ingested event: {event_dict}")
        return {"status": "success", "event_id": len(events_store)}

    except Exception as e:
        logger.error(f"Failed to ingest event: {e}")
        raise HTTPException(status_code=500, detail=str(e))

@app.post("/users")
async def register_user(user: UserData):
    """Register a new user"""
    try:
        user_dict = user.dict()
        user_dict['registered_at'] = datetime.now().isoformat()

        users_store.append(user_dict)

        logger.info(f"Registered user: {user_dict}")
        return {"status": "success", "user_id": user.user_id}

    except Exception as e:
        logger.error(f"Failed to register user: {e}")
        raise HTTPException(status_code=500, detail=str(e))

@app.get("/stats")
async def get_pipeline_stats():
    """Get pipeline statistics"""
    try:
        stats = {
            "total_events": len(events_store),
            "total_users": len(users_store),
            "pipeline_status": "running",
            "timestamp": datetime.now().isoformat()
        }

        # Calculate some basic metrics
        if events_store:
            events_df = pd.DataFrame(events_store)
            stats["avg_duration"] = events_df["duration"].mean()
            stats["total_duration"] = events_df["duration"].sum()
            stats["unique_users"] = events_df["user_id"].nunique()

        return stats

    except Exception as e:
        logger.error(f"Failed to get stats: {e}")
        raise HTTPException(status_code=500, detail=str(e))

@app.post("/batch_process")
async def trigger_batch_processing():
    """Trigger batch processing of accumulated data"""
    try:
        if not events_store:
            return {"status": "no_data", "message": "No events to process"}

        # Convert to DataFrame
        events_df = pd.DataFrame(events_store)
        users_df = pd.DataFrame(users_store)

        # Basic processing
        user_stats = events_df.groupby('user_id').agg({
            'duration': ['sum', 'mean', 'count'],
            'song_id': 'nunique'
        }).round(2)

        user_stats.columns = ['total_duration', 'avg_duration', 'total_plays', 'unique_songs']
        user_stats = user_stats.reset_index()

        # Save processed data
        timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
        events_df.to_csv(f'/home/ec2-user/data-pipeline/data/events_{timestamp}.csv', index=False)
        user_stats.to_csv(f'/home/ec2-user/data-pipeline/data/user_stats_{timestamp}.csv', index=False)

        # Clear processed data
        events_store.clear()

        logger.info(f"Batch processing completed for {len(events_df)} events")
        return {
            "status": "success",
            "processed_events": len(events_df),
            "processed_users": len(user_stats),
            "output_files": [
                f"events_{timestamp}.csv",
                f"user_stats_{timestamp}.csv"
            ]
        }

    except Exception as e:
        logger.error(f"Failed to process batch: {e}")
        raise HTTPException(status_code=500, detail=str(e))

@app.get("/health")
async def health_check():
    """Health check endpoint"""
    return {
        "status": "healthy",
        "timestamp": datetime.now().isoformat(),
        "services": {
            "spark": "running" if spark else "stopped",
            "kafka": "running",  # Would check actual status
            "api": "running"
        }
    }

def kafka_consumer_thread():
    """Background thread to consume Kafka messages"""
    try:
        consumer = KafkaConsumer(
            'listening_events',
            bootstrap_servers=['localhost:9092'],
            auto_offset_reset='earliest',
            enable_auto_commit=True,
            value_deserializer=lambda x: json.loads(x.decode('utf-8'))
        )

        logger.info("Kafka consumer started")

        for message in consumer:
            event = message.value
            logger.info(f"Consumed event: {event}")

            # Could add additional processing here
            # e.g., real-time aggregations, anomaly detection, etc.

    except Exception as e:
        logger.error(f"Kafka consumer error: {e}")

if __name__ == "__main__":
    # Start Kafka consumer in background
    consumer_thread = threading.Thread(target=kafka_consumer_thread, daemon=True)
    consumer_thread.start()

    # Start FastAPI server
    logger.info("Starting Music Streaming Data Pipeline API")
    uvicorn.run(app, host="0.0.0.0", port=8080)
'''

        with open('pipeline_service.py', 'w') as f:
            f.write(service_code.strip())

        logger.info("Created pipeline service code")

def demonstrate_ec2_deployment():
    """Demonstrate EC2 deployment process"""

    print("=== AWS EC2 Data Pipeline Deployment ===\n")

    deployer = EC2DataPipelineDeployer()

    try:
        print("1. Creating pipeline service code...")
        deployer.create_pipeline_service_code()

        print("2. Launching EC2 instance...")
        # Note: This would require actual AWS credentials and would incur costs
        # instance_info = deployer.launch_instance()

        print("   Instance configuration:")
        print("   - AMI: Amazon Linux 2")
        print("   - Instance Type: t3.medium")
        print("   - Security Group: Allows SSH (22), Kafka (9092), API (8080)")
        print("   - User Data: Installs Python, Spark, Kafka, and pipeline code")

        print("\n3. Deployment steps (would run with actual AWS credentials):")
        print("   - Wait for instance to be running")
        print("   - Deploy pipeline code via SCP")
        print("   - Start pipeline services (Zookeeper, Kafka, API)")
        print("   - Configure auto-start on reboot")

        print("\n4. Pipeline services:")
        print("   - FastAPI REST API (port 8080)")
        print("   - Apache Kafka (port 9092)")
        print("   - Apache Spark for processing")
        print("   - Background data ingestion and processing")

        print("\n5. API Endpoints:")
        print("   POST /events - Ingest listening events")
        print("   POST /users - Register users")
        print("   GET /stats - Get pipeline statistics")
        print("   POST /batch_process - Trigger batch processing")
        print("   GET /health - Health check")

        # Create deployment script
        deployment_script = '''
#!/bin/bash
# EC2 Data Pipeline Deployment Script

echo "Starting EC2 deployment..."

# Install dependencies
pip install boto3 paramiko

# Run deployment
python ec2_deployment.py

echo "Deployment completed!"
echo "Access your pipeline at: http://<instance-public-ip>:8080"
echo "Kafka broker at: <instance-public-ip>:9092"
'''

        with open('deploy_to_ec2.sh', 'w') as f:
            f.write(deployment_script.strip())

        print("\n6. Created deployment script: deploy_to_ec2.sh")

        # Create Terraform configuration for infrastructure as code
        terraform_config = '''
# Terraform configuration for data pipeline infrastructure

terraform {
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 4.0"
    }
  }
}

provider "aws" {
  region = "us-east-1"
}

# VPC and networking
resource "aws_vpc" "pipeline_vpc" {
  cidr_block = "10.0.0.0/16"

  tags = {
    Name = "music-streaming-pipeline-vpc"
  }
}

resource "aws_subnet" "pipeline_subnet" {
  vpc_id     = aws_vpc.pipeline_vpc.id
  cidr_block = "10.0.1.0/24"

  tags = {
    Name = "music-streaming-pipeline-subnet"
  }
}

# Security group
resource "aws_security_group" "pipeline_sg" {
  name_prefix = "data-pipeline-"
  vpc_id      = aws_vpc.pipeline_vpc.id

  ingress {
    from_port   = 22
    to_port     = 22
    protocol    = "tcp"
    cidr_blocks = ["0.0.0.0/0"]
  }

  ingress {
    from_port   = 8080
    to_port     = 8080
    protocol    = "tcp"
    cidr_blocks = ["0.0.0.0/0"]
  }

  ingress {
    from_port   = 9092
    to_port     = 9092
    protocol    = "tcp"
    cidr_blocks = ["0.0.0.0/0"]
  }

  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }
}

# EC2 instance
resource "aws_instance" "pipeline_instance" {
  ami           = "ami-0c55b159cbfafe1d0"  # Amazon Linux 2
  instance_type = "t3.medium"

  vpc_security_group_ids = [aws_security_group.pipeline_sg.id]
  subnet_id              = aws_subnet.pipeline_subnet.id

  user_data = <<-EOF
    #!/bin/bash
    yum update -y
    yum install -y python3 python3-pip git java-11-amazon-corretto-headless

    # Install pipeline dependencies
    pip3 install pandas pyspark boto3 kafka-python fastapi uvicorn

    # Install Spark and Kafka
    # (Installation commands here)

    echo "Infrastructure setup completed"
  EOF

  tags = {
    Name = "music-streaming-pipeline"
  }
}

# S3 bucket for data storage
resource "aws_s3_bucket" "pipeline_data" {
  bucket = "music-streaming-pipeline-data-${random_id.bucket_suffix.hex}"

  tags = {
    Name = "Music Streaming Pipeline Data"
  }
}

resource "random_id" "bucket_suffix" {
  byte_length = 4
}

# Outputs
output "instance_public_ip" {
  value = aws_instance.pipeline_instance.public_ip
}

output "s3_bucket_name" {
  value = aws_s3_bucket.pipeline_data.bucket
}
'''

        with open('infrastructure.tf', 'w') as f:
            f.write(terraform_config.strip())

        print("7. Created Terraform configuration: infrastructure.tf")

    except Exception as e:
        logger.error(f"Deployment demonstration failed: {e}")

if __name__ == "__main__":
    demonstrate_ec2_deployment()

    print("\n=== Deployment Summary ===")
    print("1. EC2 instance with Amazon Linux 2")
    print("2. Pre-installed: Python, Spark, Kafka, required libraries")
    print("3. FastAPI service for data ingestion")
    print("4. Kafka for event streaming")
    print("5. Spark for data processing")
    print("6. Automated deployment scripts")
    print("7. Infrastructure as Code with Terraform")
    print("8. Security groups and key pairs")
    print("9. Monitoring and health checks")
    print("10. Auto-start configuration")

    print("\n=== Cost Estimation (approximate, us-east-1) ===")
    print("- EC2 t3.medium: ~$30/month")
    print("- EBS storage: ~$5/month")
    print("- Data transfer: Variable")
    print("- Total: ~$35-50/month for development")

    print("\n=== Next Steps ===")
    print("1. Set up AWS credentials (aws configure)")
    print("2. Run: terraform init && terraform apply")
    print("3. Deploy code: ./deploy_to_ec2.sh")
    print("4. Access API at: http://<instance-ip>:8080/docs")
    print("5. Monitor with: aws ec2 describe-instances --instance-ids <id>")