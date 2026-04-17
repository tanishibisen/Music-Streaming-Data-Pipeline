"""
Kafka Consumer: Music Streaming Events
"""

from kafka import KafkaConsumer
import json
import time
from collections import defaultdict, Counter
import threading

class MusicStreamingConsumer:
    def __init__(self, bootstrap_servers=['localhost:9092'], group_id='music-analytics'):
        self.consumer = KafkaConsumer(
            bootstrap_servers=bootstrap_servers,
            group_id=group_id,
            auto_offset_reset='earliest',
            enable_auto_commit=True,
            value_deserializer=lambda x: json.loads(x.decode('utf-8')),
            key_deserializer=lambda x: x.decode('utf-8') if x else None
        )

        # Statistics
        self.total_events = 0
        self.song_plays = Counter()
        self.user_activity = Counter()
        self.device_stats = Counter()
        self.country_stats = Counter()
        self.artist_plays = Counter()
        self.hourly_activity = defaultdict(int)

        # Real-time metrics
        self.events_per_minute = 0
        self.last_minute_count = 0
        self.last_minute_time = time.time()

    def subscribe_to_topics(self, topics):
        """Subscribe to Kafka topics"""
        self.consumer.subscribe(topics)
        print(f"Subscribed to topics: {topics}")

    def process_event(self, event):
        """Process a single event"""
        self.total_events += 1

        # Update counters
        self.song_plays[event['song_title']] += 1
        self.user_activity[event['user_name']] += 1
        self.device_stats[event['device_type']] += 1
        self.country_stats[event['user_country']] += 1
        self.artist_plays[event['song_artist']] += 1

        # Hourly activity
        event_time = time.strptime(event['timestamp'][:19], "%Y-%m-%dT%H:%M:%S")
        hour = event_time.tm_hour
        self.hourly_activity[hour] += 1

    def print_statistics(self):
        """Print current statistics"""
        print("\n" + "="*60)
        print("MUSIC STREAMING ANALYTICS DASHBOARD")
        print("="*60)
        print(f"Total Events Processed: {self.total_events}")
        print(f"Events/Minute: {self.events_per_minute}")

        print(f"\nTop 5 Songs:")
        for song, count in self.song_plays.most_common(5):
            print(f"  {song}: {count} plays")

        print(f"\nTop 5 Users:")
        for user, count in self.user_activity.most_common(5):
            print(f"  {user}: {count} plays")

        print(f"\nDevice Distribution:")
        total_devices = sum(self.device_stats.values())
        for device, count in self.device_stats.most_common():
            percentage = (count / total_devices) * 100 if total_devices > 0 else 0
            print(".1f")

        print(f"\nCountry Distribution:")
        for country, count in self.country_stats.most_common():
            print(f"  {country}: {count}")

        print(f"\nArtist Popularity:")
        for artist, count in self.artist_plays.most_common():
            print(f"  {artist}: {count}")

        print(f"\nHourly Activity:")
        for hour in sorted(self.hourly_activity.keys()):
            print(f"  {hour:02d}:00: {self.hourly_activity[hour]} events")

        print("="*60)

    def calculate_events_per_minute(self):
        """Calculate events per minute"""
        current_time = time.time()
        time_diff = current_time - self.last_minute_time

        if time_diff >= 60:
            self.events_per_minute = int((self.total_events - self.last_minute_count) / (time_diff / 60))
            self.last_minute_count = self.total_events
            self.last_minute_time = current_time

    def consume_events(self, topics, duration_seconds=None):
        """Consume events from Kafka topics"""
        self.subscribe_to_topics(topics)

        print("Starting consumer... Press Ctrl+C to stop")

        start_time = time.time()
        last_stats_time = 0

        try:
            for message in self.consumer:
                # Process the event
                event = message.value
                self.process_event(event)

                # Update events per minute
                self.calculate_events_per_minute()

                # Print statistics every 10 seconds
                current_time = time.time()
                if current_time - last_stats_time >= 10:
                    self.print_statistics()
                    last_stats_time = current_time

                # Check duration limit
                if duration_seconds and (current_time - start_time) >= duration_seconds:
                    print(f"\nDuration limit reached ({duration_seconds} seconds)")
                    break

        except KeyboardInterrupt:
            print("\nConsumer interrupted by user")

        finally:
            self.consumer.close()
            print("\nFinal Statistics:")
            self.print_statistics()

def main():
    """Main function"""
    consumer = MusicStreamingConsumer()

    # Consume from music streaming events topic
    consumer.consume_events(
        topics=["music-streaming-events"],
        duration_seconds=60  # Run for 60 seconds
    )

if __name__ == "__main__":
    main()