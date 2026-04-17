"""
Kafka Advanced: Partitioning and Offset Management
"""

from kafka import KafkaProducer, KafkaConsumer, KafkaAdminClient
from kafka.admin import NewTopic
import json
import time
import random
from datetime import datetime
from collections import defaultdict

class AdvancedKafkaManager:
    def __init__(self, bootstrap_servers=['localhost:9092']):
        self.bootstrap_servers = bootstrap_servers
        self.admin_client = KafkaAdminClient(bootstrap_servers=bootstrap_servers)

    def create_topic(self, topic_name, num_partitions=3, replication_factor=1):
        """Create a Kafka topic with specified partitions"""
        try:
            topic = NewTopic(
                name=topic_name,
                num_partitions=num_partitions,
                replication_factor=replication_factor
            )

            self.admin_client.create_topics([topic])
            print(f"Created topic: {topic_name} with {num_partitions} partitions")

        except Exception as e:
            print(f"Error creating topic: {e}")

    def list_topics(self):
        """List all topics"""
        try:
            topics = self.admin_client.list_topics()
            print("Available topics:")
            for topic in topics:
                print(f"  - {topic}")
            return topics
        except Exception as e:
            print(f"Error listing topics: {e}")
            return []

    def describe_topic(self, topic_name):
        """Describe topic partitions and configuration"""
        try:
            topic_description = self.admin_client.describe_topics([topic_name])
            for topic_info in topic_description:
                print(f"\nTopic: {topic_info['topic']}")
                print(f"Partitions: {len(topic_info['partitions'])}")
                for partition in topic_info['partitions']:
                    print(f"  Partition {partition['partition']}: "
                          f"Leader={partition['leader']}, "
                          f"Replicas={partition['replicas']}, "
                          f"ISR={partition['isr']}")
        except Exception as e:
            print(f"Error describing topic: {e}")

class PartitionedProducer:
    """Producer that demonstrates partitioning strategies"""

    def __init__(self, bootstrap_servers=['localhost:9092']):
        self.producer = KafkaProducer(
            bootstrap_servers=bootstrap_servers,
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            key_serializer=self.custom_key_serializer
        )

    def custom_key_serializer(self, key):
        """Custom key serializer for partitioning"""
        if isinstance(key, dict):
            # For user-based partitioning
            if 'user_id' in key:
                return str(key['user_id']).encode('utf-8')
            # For country-based partitioning
            elif 'country' in key:
                return key['country'].encode('utf-8')
        return str(key).encode('utf-8') if key else None

    def send_with_user_partitioning(self, topic, events):
        """Send events with user-based partitioning"""
        print(f"\nSending {len(events)} events with user-based partitioning...")

        for event in events:
            key = {'user_id': event['user_id']}
            future = self.producer.send(topic, value=event, key=key)
            record_metadata = future.get(timeout=10)

            print(f"Sent to partition {record_metadata.partition}: "
                  f"User {event['user_id']} -> {event['song_title']}")

    def send_with_country_partitioning(self, topic, events):
        """Send events with country-based partitioning"""
        print(f"\nSending {len(events)} events with country-based partitioning...")

        for event in events:
            key = {'country': event['user_country']}
            future = self.producer.send(topic, value=event, key=key)
            record_metadata = future.get(timeout=10)

            print(f"Sent to partition {record_metadata.partition}: "
                  f"{event['user_country']} -> {event['song_title']}")

    def flush(self):
        """Flush all pending messages"""
        self.producer.flush()

    def close(self):
        """Close the producer"""
        self.producer.close()

class OffsetManager:
    """Demonstrates offset management strategies"""

    def __init__(self, bootstrap_servers=['localhost:9092']):
        self.bootstrap_servers = bootstrap_servers

    def create_manual_commit_consumer(self, topic, group_id, partition_assignment=None):
        """Create consumer with manual offset management"""
        consumer = KafkaConsumer(
            topic,
            bootstrap_servers=self.bootstrap_servers,
            group_id=group_id,
            auto_offset_reset='earliest',
            enable_auto_commit=False,  # Manual commits
            value_deserializer=lambda x: json.loads(x.decode('utf-8')),
            consumer_timeout_ms=1000
        )

        if partition_assignment:
            # Manual partition assignment
            from kafka import TopicPartition
            partitions = [TopicPartition(topic, p) for p in partition_assignment]
            consumer.assign(partitions)

        return consumer

    def consume_with_manual_commit(self, consumer, max_events=10):
        """Consume events with manual offset commits"""
        print("Consuming with manual offset management...")

        events_processed = 0
        batch_size = 5

        try:
            while events_processed < max_events:
                message_batch = []

                # Poll for messages
                for message in consumer:
                    if message is None:
                        break

                    event = message.value
                    print(f"Processed: {event['song_title']} by {event['user_name']} "
                          f"(Partition: {message.partition}, Offset: {message.offset})")

                    message_batch.append(message)
                    events_processed += 1

                    # Commit in batches
                    if len(message_batch) >= batch_size:
                        # Manual commit
                        offsets = {message.topic_partition: message.offset + 1 for message in message_batch}
                        consumer.commit(offsets)
                        print(f"Committed offsets for {len(message_batch)} messages")
                        message_batch = []

                    if events_processed >= max_events:
                        break

                # Commit remaining messages
                if message_batch:
                    offsets = {message.topic_partition: message.offset + 1 for message in message_batch}
                    consumer.commit(offsets)
                    print(f"Committed final batch of {len(message_batch)} messages")

        except Exception as e:
            print(f"Error in manual commit consumer: {e}")

        finally:
            consumer.close()

    def demonstrate_offset_reset(self, topic, group_id):
        """Demonstrate different offset reset strategies"""
        print("\nDemonstrating offset reset strategies...")

        # Earliest offset
        print("1. earliest - Start from beginning:")
        consumer_earliest = KafkaConsumer(
            topic,
            bootstrap_servers=self.bootstrap_servers,
            group_id=f"{group_id}_earliest",
            auto_offset_reset='earliest',
            value_deserializer=lambda x: json.loads(x.decode('utf-8')),
            consumer_timeout_ms=5000
        )

        count = 0
        for message in consumer_earliest:
            print(f"Earliest: {message.value['song_title']} (offset: {message.offset})")
            count += 1
            if count >= 3:
                break
        consumer_earliest.close()

        # Latest offset
        print("\n2. latest - Start from end:")
        consumer_latest = KafkaConsumer(
            topic,
            bootstrap_servers=self.bootstrap_servers,
            group_id=f"{group_id}_latest",
            auto_offset_reset='latest',
            value_deserializer=lambda x: json.loads(x.decode('utf-8')),
            consumer_timeout_ms=2000
        )

        messages_found = False
        for message in consumer_latest:
            print(f"Latest: {message.value['song_title']} (offset: {message.offset})")
            messages_found = True
            break

        if not messages_found:
            print("No new messages (as expected with latest offset)")

        consumer_latest.close()

def generate_sample_events(num_events=20):
    """Generate sample music streaming events"""
    songs = [
        {"song_id": 1, "title": "Bohemian Rhapsody", "artist": "Queen"},
        {"song_id": 2, "title": "Stairway to Heaven", "artist": "Led Zeppelin"},
        {"song_id": 3, "title": "Hotel California", "artist": "Eagles"}
    ]

    users = [
        {"user_id": 1, "name": "Alice", "country": "USA"},
        {"user_id": 2, "name": "Bob", "country": "UK"},
        {"user_id": 3, "name": "Charlie", "country": "Canada"},
        {"user_id": 4, "name": "Diana", "country": "Australia"}
    ]

    events = []
    for i in range(num_events):
        user = random.choice(users)
        song = random.choice(songs)

        event = {
            "event_id": i + 1,
            "user_id": user["user_id"],
            "user_name": user["name"],
            "user_country": user["country"],
            "song_id": song["song_id"],
            "song_title": song["title"],
            "song_artist": song["artist"],
            "timestamp": datetime.now().isoformat(),
            "play_duration": random.uniform(30, 300)
        }
        events.append(event)

    return events

def main():
    """Main demonstration"""
    print("Kafka Advanced: Partitioning and Offset Management")

    # Initialize components
    kafka_manager = AdvancedKafkaManager()
    producer = PartitionedProducer()
    offset_manager = OffsetManager()

    topic_name = "music-events-partitioned"

    try:
        # Create topic with multiple partitions
        print("Setting up Kafka topic...")
        kafka_manager.create_topic(topic_name, num_partitions=4, replication_factor=1)
        time.sleep(2)  # Wait for topic creation

        kafka_manager.describe_topic(topic_name)

        # Generate sample events
        events = generate_sample_events(20)
        print(f"\nGenerated {len(events)} sample events")

        # Demonstrate user-based partitioning
        producer.send_with_user_partitioning(topic_name, events[:10])

        # Demonstrate country-based partitioning
        producer.send_with_country_partitioning(topic_name, events[10:])

        producer.flush()

        print("\nWaiting for messages to be available...")
        time.sleep(3)

        # Demonstrate offset management
        print("\n" + "="*50)
        print("OFFSET MANAGEMENT DEMONSTRATION")
        print("="*50)

        # Manual commit consumer
        manual_consumer = offset_manager.create_manual_commit_consumer(
            topic_name, "manual_commit_group", partition_assignment=[0, 1]
        )
        offset_manager.consume_with_manual_commit(manual_consumer, max_events=8)

        # Offset reset strategies
        offset_manager.demonstrate_offset_reset(topic_name, "reset_demo_group")

        print("\n" + "="*50)
        print("DEMONSTRATION COMPLETED")
        print("="*50)
        print("Key concepts demonstrated:")
        print("- Topic creation with multiple partitions")
        print("- Custom partitioning strategies (user-based, country-based)")
        print("- Manual offset commits")
        print("- Offset reset strategies (earliest, latest)")
        print("- Partition assignment and management")

    except Exception as e:
        print(f"Error in demonstration: {e}")
        raise

    finally:
        producer.close()

if __name__ == "__main__":
    main()