"""
Batch Data Ingestion Pipeline: CSV to Database
"""

import pandas as pd
import sqlite3
import logging
import os
from datetime import datetime

# Configure logging
logging.basicConfig(
    filename='ingestion.log',
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)

class DataIngestionPipeline:
    def __init__(self, db_path='music_streaming.db'):
        self.db_path = db_path
        self.conn = None
        self.setup_database()

    def setup_database(self):
        """Initialize database connection and create tables"""
        self.conn = sqlite3.connect(self.db_path)

        # Create tables
        self.create_tables()

    def create_tables(self):
        """Create database tables for music streaming data"""
        cursor = self.conn.cursor()

        # Songs table
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS songs (
                song_id INTEGER PRIMARY KEY,
                title TEXT NOT NULL,
                artist TEXT NOT NULL,
                album TEXT,
                genre TEXT,
                duration REAL,
                release_date DATE,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        ''')

        # Users table
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS users (
                user_id INTEGER PRIMARY KEY,
                username TEXT UNIQUE NOT NULL,
                email TEXT UNIQUE,
                registration_date DATE,
                country TEXT,
                subscription_type TEXT,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        ''')

        # Listening history table
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS listening_history (
                history_id INTEGER PRIMARY KEY,
                user_id INTEGER,
                song_id INTEGER,
                played_at TIMESTAMP,
                play_duration REAL,
                device_type TEXT,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                FOREIGN KEY (user_id) REFERENCES users(user_id),
                FOREIGN KEY (song_id) REFERENCES songs(song_id)
            )
        ''')

        self.conn.commit()
        logging.info("Database tables created successfully")

    def ingest_csv(self, csv_file, table_name, column_mapping=None):
        """Ingest data from CSV file to database table"""
        try:
            if not os.path.exists(csv_file):
                logging.error(f"CSV file not found: {csv_file}")
                return False

            # Read CSV file
            df = pd.read_csv(csv_file)
            logging.info(f"Read {len(df)} rows from {csv_file}")

            # Apply column mapping if provided
            if column_mapping:
                df = df.rename(columns=column_mapping)

            # Handle data types and cleaning
            df = self.clean_data(df, table_name)

            # Insert data in batches
            self.insert_batch(df, table_name)

            logging.info(f"Successfully ingested {len(df)} rows into {table_name}")
            return True

        except Exception as e:
            logging.error(f"Error ingesting {csv_file}: {str(e)}")
            return False

    def clean_data(self, df, table_name):
        """Clean and validate data based on table requirements"""
        if table_name == 'songs':
            # Convert duration to seconds if it's in MM:SS format
            if 'duration' in df.columns:
                df['duration'] = df['duration'].apply(self.parse_duration)
            # Ensure required fields
            df = df.dropna(subset=['title', 'artist'])

        elif table_name == 'users':
            # Ensure required fields
            df = df.dropna(subset=['username'])
            # Convert dates
            if 'registration_date' in df.columns:
                df['registration_date'] = pd.to_datetime(df['registration_date']).dt.date

        elif table_name == 'listening_history':
            # Convert timestamps
            if 'played_at' in df.columns:
                df['played_at'] = pd.to_datetime(df['played_at'])

        return df

    def parse_duration(self, duration_str):
        """Parse duration string (MM:SS or seconds) to float seconds"""
        if isinstance(duration_str, str):
            if ':' in duration_str:
                parts = duration_str.split(':')
                if len(parts) == 2:
                    return int(parts[0]) * 60 + int(parts[1])
            try:
                return float(duration_str)
            except:
                return None
        return duration_str

    def insert_batch(self, df, table_name, batch_size=1000):
        """Insert data in batches for better performance"""
        cursor = self.conn.cursor()

        # Get column names
        columns = df.columns.tolist()
        placeholders = ','.join(['?' for _ in columns])
        query = f"INSERT OR REPLACE INTO {table_name} ({','.join(columns)}) VALUES ({placeholders})"

        # Insert in batches
        for i in range(0, len(df), batch_size):
            batch = df.iloc[i:i+batch_size]
            values = [tuple(row) for row in batch.values]
            cursor.executemany(query, values)
            self.conn.commit()

    def run_ingestion_pipeline(self, csv_files):
        """Run the complete ingestion pipeline"""
        logging.info("Starting data ingestion pipeline")

        success_count = 0
        total_files = len(csv_files)

        for table_name, csv_file in csv_files.items():
            logging.info(f"Ingesting {csv_file} into {table_name}")
            if self.ingest_csv(csv_file, table_name):
                success_count += 1

        logging.info(f"Pipeline completed: {success_count}/{total_files} files ingested successfully")

        # Generate summary report
        self.generate_summary_report()

        return success_count == total_files

    def generate_summary_report(self):
        """Generate a summary report of ingested data"""
        cursor = self.conn.cursor()

        report = {
            'songs': cursor.execute("SELECT COUNT(*) FROM songs").fetchone()[0],
            'users': cursor.execute("SELECT COUNT(*) FROM users").fetchone()[0],
            'listening_history': cursor.execute("SELECT COUNT(*) FROM listening_history").fetchone()[0]
        }

        with open('ingestion_report.txt', 'w') as f:
            f.write("Data Ingestion Summary Report\n")
            f.write("=" * 30 + "\n")
            f.write(f"Generated at: {datetime.now()}\n\n")
            f.write(f"Songs ingested: {report['songs']}\n")
            f.write(f"Users ingested: {report['users']}\n")
            f.write(f"Listening history records: {report['listening_history']}\n")

        logging.info("Summary report generated")

    def close(self):
        """Close database connection"""
        if self.conn:
            self.conn.close()

if __name__ == "__main__":
    # Example usage
    pipeline = DataIngestionPipeline()

    # Define CSV files to ingest (these would need to be created or provided)
    csv_files = {
        'songs': 'songs.csv',
        'users': 'users.csv',
        'listening_history': 'listening_history.csv'
    }

    success = pipeline.run_ingestion_pipeline(csv_files)
    pipeline.close()

    if success:
        print("Data ingestion completed successfully!")
    else:
        print("Data ingestion completed with errors. Check ingestion.log for details.")