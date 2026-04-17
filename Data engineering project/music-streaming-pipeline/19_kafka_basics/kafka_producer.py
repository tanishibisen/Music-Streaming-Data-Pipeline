"""
Kafka Producer: Music Streaming Events
"""

from kafka import KafkaProducer
import json
import time
import random
from datetime import datetime

class MusicStreamingProducer:
    def __init__(self, bootstrap_servers=['localhost:9092']):
        self.producer = KafkaProducer(
            bootstrap_servers=bootstrap_servers,
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            key_serializer=lambda k: str(k).encode('utf-8') if k else None
        )

        # Sample data
        self.songs = [
            {"song_id": 1, "title": "Bohemian Rhapsody", "artist": "Queen", "duration": 355},
            {"song_id": 2, "title": "Stairway to Heaven", "artist": "Led Zeppelin", "duration": 482},
            {"song_id": 3, "title": "Hotel California", "artist": "Eagles", "duration": 391},
            {"song_id": 4, "title": "Billie Jean", "artist": "Michael Jackson", "duration": 294},
            {"song_id": 5, "title": "Imagine", "artist": "John Lennon", "duration": 183}
        ]

        self.users = [
            {"user_id": 1, "name": "Alice", "country": "USA"},
            {"user_id": 2, "name": "Bob", "country": "UK"},
            {"user_id": 3, "name": "Charlie", "country": "Canada"},
            {"user_id": 4, "name": "Diana", "country": "Australia"},
            {"user_id": 5, "name": "Eve", "country": "Germany"}
        ]

    def generate_listening_event(self):
        """Generate a music streaming event"""
        user = random.choice(self.users)
        song = random.choice(self.songs)

        event = {
            "event_type": "song_play",
            "user_id": user["user_id"],
            "user_name": user["name"],
            "user_country": user["country"],
            "song_id": song["song_id"],
            "song_title": song["title"],
            "song_artist": song["artist"],
            "song_duration": song["duration"],
            "play_duration": random.uniform(10, song["duration"]),
            "timestamp": datetime.now().isoformat(),
            "device_type": random.choice(["mobile", "desktop", "tablet", "smart_tv"]),
            "user_agent": random.choice([
                "iPhone Safari",
                "Android Chrome",
                "Windows Edge",
                "macOS Safari"
            ]),
            "session_id": f"session_{random.randint(1000, 9999)}"
        }

        return event

    def send_event(self, topic, event):
        """Send event to Kafka topic"""
        try:
            # Use user_id as key for partitioning
            key = event["user_id"]

            future = self.producer.send(topic, value=event, key=key)

            # Wait for confirmation (optional, for debugging)
            record_metadata = future.get(timeout=10)

            print(f"Sent event: User {event['user_id']} played '{event['song_title']}' "
                  f"to topic {record_metadata.topic} partition {record_metadata.partition} "
                  f"offset {record_metadata.offset}")

        except Exception as e:
            print(f"Error sending event: {e}")

    def produce_events(self, topic="music-streaming-events", duration_seconds=60, events_per_second=2):
        """Produce events for a specified duration"""
        print(f"Starting Kafka producer for topic: {topic}")
        print(f"Duration: {duration_seconds} seconds, Rate: {events_per_second} events/second")

        start_time = time.time()
        event_count = 0

        try:
            while time.time() - start_time < duration_seconds:
                # Generate and send event
                event = self.generate_listening_event()
                self.send_event(topic, event)
                event_count += 1

                # Control rate
                time.sleep(1.0 / events_per_second)

        except KeyboardInterrupt:
            print("\nProducer interrupted by user")

        finally:
            # Flush any remaining messages
            self.producer.flush()
            self.producer.close()

            print(f"\nProducer finished. Total events sent: {event_count}")

def main():
    """Main function"""
    producer = MusicStreamingProducer()

    # Produce events for 30 seconds at 2 events per second
    producer.produce_events(
        topic="music-streaming-events",
        duration_seconds=30,
        events_per_second=2
    )

if __name__ == "__main__":
    main()