"""
Streaming Concepts: Real-time Data Processing Simulation
This script simulates real-time data processing using streaming concepts.
"""

import time
import random
import json
import threading
import queue
from datetime import datetime, timedelta
from collections import defaultdict
import matplotlib.pyplot as plt
import pandas as pd

class StreamingDataSimulator:
    """Simulates streaming data generation"""

    def __init__(self, songs, users):
        self.songs = songs
        self.users = users
        self.is_running = False
        self.data_queue = queue.Queue(maxsize=1000)

    def generate_listening_event(self):
        """Generate a simulated listening event"""
        user = random.choice(self.users)
        song = random.choice(self.songs)

        event = {
            "event_type": "song_play",
            "user_id": user["user_id"],
            "song_id": song["song_id"],
            "timestamp": datetime.now().isoformat(),
            "play_duration": random.uniform(10, song["duration"]),
            "device_type": random.choice(["mobile", "desktop", "tablet", "smart_tv"]),
            "location": random.choice(["USA", "UK", "Canada", "Australia", "Germany"]),
            "user_agent": random.choice([
                "iPhone Safari",
                "Android Chrome",
                "Windows Edge",
                "macOS Safari"
            ])
        }
        return event

    def start_streaming(self, events_per_second=10):
        """Start streaming data generation"""
        self.is_running = True
        print(f"Starting data stream: {events_per_second} events/second")

        def stream_worker():
            while self.is_running:
                try:
                    event = self.generate_listening_event()
                    self.data_queue.put(event, timeout=1)
                    time.sleep(1.0 / events_per_second)
                except queue.Full:
                    print("Queue full, dropping event")
                    continue
                except Exception as e:
                    print(f"Streaming error: {e}")
                    break

        self.stream_thread = threading.Thread(target=stream_worker, daemon=True)
        self.stream_thread.start()

    def stop_streaming(self):
        """Stop streaming data generation"""
        self.is_running = False
        if hasattr(self, 'stream_thread'):
            self.stream_thread.join(timeout=5)
        print("Streaming stopped")

    def get_event(self):
        """Get next event from queue"""
        try:
            return self.data_queue.get(timeout=1)
        except queue.Empty:
            return None

class StreamingProcessor:
    """Processes streaming data with various windowing strategies"""

    def __init__(self):
        self.events_processed = 0
        self.window_data = defaultdict(list)
        self.tumbling_windows = defaultdict(int)
        self.sliding_windows = defaultdict(list)
        self.session_windows = defaultdict(list)

        # Statistics
        self.song_plays = defaultdict(int)
        self.user_activity = defaultdict(int)
        self.device_stats = defaultdict(int)
        self.location_stats = defaultdict(int)

    def process_event(self, event):
        """Process a single streaming event"""
        self.events_processed += 1

        # Update basic statistics
        self.song_plays[event["song_id"]] += 1
        self.user_activity[event["user_id"]] += 1
        self.device_stats[event["device_type"]] += 1
        self.location_stats[event["location"]] += 1

        # Tumbling window (5-second windows)
        current_time = datetime.fromisoformat(event["timestamp"])
        window_key = int(current_time.timestamp() // 5) * 5
        self.tumbling_windows[window_key] += 1

        # Sliding window (last 30 seconds, every 10 seconds)
        window_start = int((current_time.timestamp() - 30) // 10) * 10
        self.sliding_windows[window_start].append((current_time.timestamp(), event))

        # Clean old sliding window data
        cutoff_time = current_time.timestamp() - 30
        for window_key in list(self.sliding_windows.keys()):
            self.sliding_windows[window_key] = [
                (ts, evt) for ts, evt in self.sliding_windows[window_key]
                if ts > cutoff_time
            ]
            if not self.sliding_windows[window_key]:
                del self.sliding_windows[window_key]

        # Session window (group events by user with gaps < 30 minutes)
        user_id = event["user_id"]
        current_ts = current_time.timestamp()

        if user_id not in self.session_windows or \
           current_ts - self.session_windows[user_id][-1][0] > 1800:  # 30 minutes
            self.session_windows[user_id].append([])

        self.session_windows[user_id][-1].append((current_ts, event))

    def get_tumbling_window_stats(self, window_size=5):
        """Get statistics for tumbling windows"""
        current_time = int(time.time() // window_size) * window_size
        recent_windows = {}

        for i in range(5):  # Last 5 windows
            window_key = current_time - (i * window_size)
            recent_windows[window_key] = self.tumbling_windows.get(window_key, 0)

        return recent_windows

    def get_sliding_window_stats(self):
        """Get statistics for sliding windows"""
        stats = {}
        for window_start, events in self.sliding_windows.items():
            window_end = window_start + 40  # 30-second window + 10-second slide
            stats[f"{window_start}-{window_end}"] = len(events)
        return stats

    def get_top_songs(self, n=5):
        """Get top N most played songs"""
        return sorted(self.song_plays.items(), key=lambda x: x[1], reverse=True)[:n]

    def get_active_users(self, n=5):
        """Get most active users"""
        return sorted(self.user_activity.items(), key=lambda x: x[1], reverse=True)[:n]

    def detect_anomalies(self):
        """Simple anomaly detection based on sudden spikes"""
        current_window = max(self.tumbling_windows.keys())
        prev_window = current_window - 5

        current_count = self.tumbling_windows.get(current_window, 0)
        prev_count = self.tumbling_windows.get(prev_window, 0)

        if prev_count > 0 and current_count > prev_count * 2:
            return {
                "type": "traffic_spike",
                "current": current_count,
                "previous": prev_count,
                "ratio": current_count / prev_count
            }

        return None

class RealTimeDashboard:
    """Simple real-time dashboard simulation"""

    def __init__(self, processor):
        self.processor = processor
        self.stats_history = []

    def update_dashboard(self):
        """Update dashboard with current statistics"""
        stats = {
            "timestamp": datetime.now(),
            "events_processed": self.processor.events_processed,
            "unique_songs": len(self.processor.song_plays),
            "unique_users": len(self.processor.user_activity),
            "top_song": self.processor.get_top_songs(1)[0] if self.processor.song_plays else None,
            "tumbling_windows": self.processor.get_tumbling_window_stats(),
            "anomaly": self.processor.detect_anomalies()
        }

        self.stats_history.append(stats)

        # Keep only last 100 updates
        if len(self.stats_history) > 100:
            self.stats_history.pop(0)

        return stats

    def display_dashboard(self, stats):
        """Display current dashboard"""
        print("\n" + "="*50)
        print("REAL-TIME MUSIC STREAMING DASHBOARD")
        print("="*50)
        print(f"Time: {stats['timestamp'].strftime('%H:%M:%S')}")
        print(f"Events Processed: {stats['events_processed']:,}")
        print(f"Unique Songs: {stats['unique_songs']}")
        print(f"Unique Users: {stats['unique_users']}")

        if stats['top_song']:
            song_id, plays = stats['top_song']
            print(f"Top Song: Song {song_id} ({plays} plays)")

        print("\nRecent Activity (last 25 seconds):")
        for window_time, count in stats['tumbling_windows'].items():
            window_dt = datetime.fromtimestamp(window_time)
            print(f"  {window_dt.strftime('%H:%M:%S')}: {count} events")

        if stats['anomaly']:
            print(f"\n🚨 ANOMALY DETECTED: {stats['anomaly']['type'].upper()}")
            print(f"   Current: {stats['anomaly']['current']}, Previous: {stats['anomaly']['previous']}")
            print(".2f")

        print("="*50)

def main():
    """Main streaming simulation"""
    print("Streaming Concepts: Real-time Data Processing Simulation")

    # Sample data
    songs = [
        {"song_id": 1, "title": "Bohemian Rhapsody", "duration": 355},
        {"song_id": 2, "title": "Stairway to Heaven", "duration": 482},
        {"song_id": 3, "title": "Hotel California", "duration": 391},
        {"song_id": 4, "title": "Billie Jean", "duration": 294},
        {"song_id": 5, "title": "Imagine", "duration": 183}
    ]

    users = [
        {"user_id": 1, "name": "Alice"},
        {"user_id": 2, "name": "Bob"},
        {"user_id": 3, "name": "Charlie"},
        {"user_id": 4, "name": "Diana"},
        {"user_id": 5, "name": "Eve"}
    ]

    # Initialize components
    simulator = StreamingDataSimulator(songs, users)
    processor = StreamingProcessor()
    dashboard = RealTimeDashboard(processor)

    try:
        # Start streaming
        simulator.start_streaming(events_per_second=5)  # 5 events per second

        print("Streaming simulation started. Press Ctrl+C to stop.")

        # Process events for 60 seconds
        start_time = time.time()
        last_dashboard_update = 0

        while time.time() - start_time < 60:  # Run for 1 minute
            # Get event from stream
            event = simulator.get_event()
            if event:
                processor.process_event(event)

            # Update dashboard every 2 seconds
            if time.time() - last_dashboard_update >= 2:
                stats = dashboard.update_dashboard()
                dashboard.display_dashboard(stats)
                last_dashboard_update = time.time()

            time.sleep(0.1)  # Small delay to prevent busy waiting

    except KeyboardInterrupt:
        print("\nStopping simulation...")

    finally:
        simulator.stop_streaming()

        # Final statistics
        print("\n" + "="*50)
        print("FINAL STATISTICS")
        print("="*50)
        print(f"Total Events Processed: {processor.events_processed}")

        print("\nTop 5 Songs:")
        for song_id, plays in processor.get_top_songs(5):
            print(f"  Song {song_id}: {plays} plays")

        print("\nTop 5 Users:")
        for user_id, activity in processor.get_active_users(5):
            print(f"  User {user_id}: {activity} events")

        print("\nDevice Distribution:")
        for device, count in processor.device_stats.items():
            print(f"  {device}: {count}")

        print("\nSimulation completed!")

if __name__ == "__main__":
    main()