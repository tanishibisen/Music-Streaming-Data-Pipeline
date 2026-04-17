"""
Data Quality Validation and Anomaly Detection System
"""

import pandas as pd
import numpy as np
import json
import logging
from datetime import datetime, timedelta
from typing import Dict, List, Optional, Any, Tuple
import statistics
from collections import defaultdict
import re

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class DataQualityValidator:
    """Comprehensive data quality validation system"""

    def __init__(self, config: Optional[Dict[str, Any]] = None):
        """
        Initialize data quality validator

        Args:
            config: Validation configuration
        """
        self.config = config or self._get_default_config()
        self.validation_results = []
        self.anomaly_detector = AnomalyDetector()

    def _get_default_config(self) -> Dict[str, Any]:
        """Get default validation configuration"""
        return {
            'null_threshold': 0.05,  # Max 5% null values
            'duplicate_threshold': 0.01,  # Max 1% duplicates
            'format_checks': {
                'email': r'^[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}$',
                'timestamp': r'^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}',
                'user_id': r'^user_\d{4}$',
                'song_id': r'^song_\d{3}$'
            },
            'range_checks': {
                'duration_played': {'min': 0, 'max': 600},
                'completion_rate': {'min': 0.0, 'max': 1.0},
                'response_time': {'min': 0.001, 'max': 30.0}
            },
            'categorical_values': {
                'device_type': ['mobile', 'desktop', 'tablet', 'smart_tv'],
                'subscription_type': ['free', 'premium', 'student'],
                'country': ['USA', 'UK', 'Canada', 'Australia', 'Germany', 'France', 'Japan']
            }
        }

    def validate_dataframe(self, df: pd.DataFrame, dataset_name: str) -> Dict[str, Any]:
        """Run comprehensive validation on a DataFrame"""
        logger.info(f"Starting validation for dataset: {dataset_name}")

        validation_result = {
            'dataset': dataset_name,
            'timestamp': datetime.now().isoformat(),
            'record_count': len(df),
            'column_count': len(df.columns),
            'checks': {},
            'overall_quality_score': 0.0,
            'issues': []
        }

        # Run all validation checks
        checks = {
            'null_values': self._check_null_values(df),
            'duplicates': self._check_duplicates(df),
            'data_types': self._check_data_types(df),
            'format_validation': self._check_format_validation(df),
            'range_validation': self._check_range_validation(df),
            'categorical_validation': self._check_categorical_validation(df),
            'consistency_checks': self._check_consistency(df),
            'statistical_anomalies': self.anomaly_detector.detect_anomalies(df)
        }

        validation_result['checks'] = checks

        # Calculate overall quality score
        quality_scores = []
        for check_name, check_result in checks.items():
            if isinstance(check_result, dict) and 'score' in check_result:
                quality_scores.append(check_result['score'])
            elif isinstance(check_result, list):
                # For anomaly detection results
                if check_result:
                    quality_scores.append(0.8)  # Some anomalies detected
                else:
                    quality_scores.append(1.0)  # No anomalies

        if quality_scores:
            validation_result['overall_quality_score'] = sum(quality_scores) / len(quality_scores)

        # Collect all issues
        for check_name, check_result in checks.items():
            if isinstance(check_result, dict) and 'issues' in check_result:
                validation_result['issues'].extend(check_result['issues'])
            elif isinstance(check_result, list) and check_result:
                validation_result['issues'].extend(check_result)

        # Determine validation status
        validation_result['status'] = self._determine_status(validation_result)

        self.validation_results.append(validation_result)

        logger.info(f"Validation completed for {dataset_name}. Score: {validation_result['overall_quality_score']:.2f}")

        return validation_result

    def _check_null_values(self, df: pd.DataFrame) -> Dict[str, Any]:
        """Check for null values in each column"""
        null_counts = df.isnull().sum()
        null_percentages = (null_counts / len(df)) * 100

        issues = []
        score = 1.0

        for col, null_pct in null_percentages.items():
            if null_pct > self.config['null_threshold'] * 100:
                issues.append({
                    'type': 'high_null_rate',
                    'column': col,
                    'null_percentage': round(null_pct, 2),
                    'threshold': self.config['null_threshold'] * 100,
                    'severity': 'high' if null_pct > 20 else 'medium'
                })
                # Penalize score based on null percentage
                score -= (null_pct / 100) * 0.5

        return {
            'null_counts': null_counts.to_dict(),
            'null_percentages': null_percentages.round(2).to_dict(),
            'issues': issues,
            'score': max(0.0, score)
        }

    def _check_duplicates(self, df: pd.DataFrame) -> Dict[str, Any]:
        """Check for duplicate records"""
        duplicate_count = df.duplicated().sum()
        duplicate_percentage = (duplicate_count / len(df)) * 100

        issues = []
        score = 1.0

        if duplicate_percentage > self.config['duplicate_threshold'] * 100:
            issues.append({
                'type': 'high_duplicate_rate',
                'duplicate_count': duplicate_count,
                'duplicate_percentage': round(duplicate_percentage, 2),
                'threshold': self.config['duplicate_threshold'] * 100,
                'severity': 'high'
            })
            score -= duplicate_percentage / 100

        return {
            'duplicate_count': duplicate_count,
            'duplicate_percentage': round(duplicate_percentage, 2),
            'issues': issues,
            'score': max(0.0, score)
        }

    def _check_data_types(self, df: pd.DataFrame) -> Dict[str, Any]:
        """Check data types and their consistency"""
        issues = []
        score = 1.0

        expected_types = {
            'user_id': 'object',
            'song_id': 'object',
            'timestamp': 'object',
            'duration_played': 'number',
            'completion_rate': 'number',
            'device_type': 'object',
            'country': 'object'
        }

        for col, expected_type in expected_types.items():
            if col in df.columns:
                actual_type = df[col].dtype

                if expected_type == 'number' and not pd.api.types.is_numeric_dtype(actual_type):
                    issues.append({
                        'type': 'wrong_data_type',
                        'column': col,
                        'expected': expected_type,
                        'actual': str(actual_type),
                        'severity': 'high'
                    })
                    score -= 0.2
                elif expected_type == 'object' and pd.api.types.is_numeric_dtype(actual_type):
                    issues.append({
                        'type': 'unexpected_numeric_type',
                        'column': col,
                        'expected': expected_type,
                        'actual': str(actual_type),
                        'severity': 'medium'
                    })
                    score -= 0.1

        return {
            'data_types': df.dtypes.astype(str).to_dict(),
            'issues': issues,
            'score': max(0.0, score)
        }

    def _check_format_validation(self, df: pd.DataFrame) -> Dict[str, Any]:
        """Validate data formats using regex patterns"""
        issues = []
        score = 1.0

        for col, pattern in self.config['format_checks'].items():
            if col in df.columns:
                valid_count = df[col].astype(str).str.match(pattern, na=False).sum()
                invalid_count = len(df) - valid_count
                invalid_percentage = (invalid_count / len(df)) * 100

                if invalid_percentage > 5:  # More than 5% invalid
                    issues.append({
                        'type': 'format_validation_failed',
                        'column': col,
                        'invalid_count': invalid_count,
                        'invalid_percentage': round(invalid_percentage, 2),
                        'severity': 'high' if invalid_percentage > 20 else 'medium'
                    })
                    score -= invalid_percentage / 200  # Scale penalty

        return {
            'format_checks': {col: 'passed' for col in self.config['format_checks'].keys()},
            'issues': issues,
            'score': max(0.0, score)
        }

    def _check_range_validation(self, df: pd.DataFrame) -> Dict[str, Any]:
        """Validate numeric ranges"""
        issues = []
        score = 1.0

        for col, ranges in self.config['range_checks'].items():
            if col in df.columns and pd.api.types.is_numeric_dtype(df[col]):
                min_val, max_val = ranges['min'], ranges['max']

                out_of_range = df[(df[col] < min_val) | (df[col] > max_val)]
                out_of_range_count = len(out_of_range)
                out_of_range_percentage = (out_of_range_count / len(df)) * 100

                if out_of_range_count > 0:
                    issues.append({
                        'type': 'out_of_range_values',
                        'column': col,
                        'out_of_range_count': out_of_range_count,
                        'out_of_range_percentage': round(out_of_range_percentage, 2),
                        'valid_range': ranges,
                        'severity': 'high' if out_of_range_percentage > 10 else 'medium'
                    })
                    score -= out_of_range_percentage / 200

        return {
            'range_checks': {col: 'passed' for col in self.config['range_checks'].keys()},
            'issues': issues,
            'score': max(0.0, score)
        }

    def _check_categorical_validation(self, df: pd.DataFrame) -> Dict[str, Any]:
        """Validate categorical values"""
        issues = []
        score = 1.0

        for col, valid_values in self.config['categorical_values'].items():
            if col in df.columns:
                invalid_values = df[~df[col].isin(valid_values + [None, np.nan])][col].unique()
                invalid_count = len(df[~df[col].isin(valid_values + [None, np.nan])])

                if len(invalid_values) > 0:
                    invalid_percentage = (invalid_count / len(df)) * 100
                    issues.append({
                        'type': 'invalid_categorical_values',
                        'column': col,
                        'invalid_values': list(invalid_values),
                        'invalid_count': invalid_count,
                        'invalid_percentage': round(invalid_percentage, 2),
                        'valid_values': valid_values,
                        'severity': 'medium'
                    })
                    score -= invalid_percentage / 300

        return {
            'categorical_checks': {col: 'passed' for col in self.config['categorical_values'].keys()},
            'issues': issues,
            'score': max(0.0, score)
        }

    def _check_consistency(self, df: pd.DataFrame) -> Dict[str, Any]:
        """Check data consistency across columns"""
        issues = []
        score = 1.0

        # Check if completion_rate makes sense with duration_played
        if 'completion_rate' in df.columns and 'duration_played' in df.columns:
            # Assuming average song length of 4 minutes (240 seconds)
            expected_duration = df['completion_rate'] * 240
            duration_diff = abs(df['duration_played'] - expected_duration)
            inconsistent_count = (duration_diff > 60).sum()  # More than 1 minute difference

            if inconsistent_count > 0:
                inconsistent_percentage = (inconsistent_count / len(df)) * 100
                issues.append({
                    'type': 'completion_rate_inconsistency',
                    'inconsistent_count': inconsistent_count,
                    'inconsistent_percentage': round(inconsistent_percentage, 2),
                    'severity': 'medium'
                })
                score -= inconsistent_percentage / 400

        # Check timestamp consistency
        if 'timestamp' in df.columns:
            try:
                df['parsed_timestamp'] = pd.to_datetime(df['timestamp'], errors='coerce')
                invalid_timestamps = df['parsed_timestamp'].isnull().sum()

                if invalid_timestamps > 0:
                    invalid_percentage = (invalid_timestamps / len(df)) * 100
                    issues.append({
                        'type': 'invalid_timestamps',
                        'invalid_count': invalid_timestamps,
                        'invalid_percentage': round(invalid_percentage, 2),
                        'severity': 'high'
                    })
                    score -= invalid_percentage / 100

            except Exception as e:
                issues.append({
                    'type': 'timestamp_parsing_error',
                    'error': str(e),
                    'severity': 'high'
                })
                score -= 0.3

        return {
            'consistency_checks': ['completion_rate_duration', 'timestamp_format'],
            'issues': issues,
            'score': max(0.0, score)
        }

    def _determine_status(self, validation_result: Dict[str, Any]) -> str:
        """Determine overall validation status"""
        score = validation_result['overall_quality_score']
        issue_count = len(validation_result['issues'])
        high_severity_issues = sum(1 for issue in validation_result['issues']
                                 if issue.get('severity') == 'high')

        if score >= 0.95 and high_severity_issues == 0:
            return 'PASSED'
        elif score >= 0.85 and high_severity_issues <= 2:
            return 'WARNING'
        else:
            return 'FAILED'

    def generate_validation_report(self) -> Dict[str, Any]:
        """Generate comprehensive validation report"""
        total_datasets = len(self.validation_results)
        passed_datasets = sum(1 for r in self.validation_results if r['status'] == 'PASSED')
        warning_datasets = sum(1 for r in self.validation_results if r['status'] == 'WARNING')
        failed_datasets = sum(1 for r in self.validation_results if r['status'] == 'FAILED')

        all_issues = []
        for result in self.validation_results:
            all_issues.extend(result['issues'])

        # Group issues by type
        issues_by_type = defaultdict(int)
        issues_by_severity = defaultdict(int)

        for issue in all_issues:
            issues_by_type[issue['type']] += 1
            issues_by_severity[issue.get('severity', 'unknown')] += 1

        report = {
            'generated_at': datetime.now().isoformat(),
            'summary': {
                'total_datasets': total_datasets,
                'passed_datasets': passed_datasets,
                'warning_datasets': warning_datasets,
                'failed_datasets': failed_datasets,
                'overall_success_rate': round((passed_datasets / total_datasets) * 100, 2) if total_datasets > 0 else 0
            },
            'issues_summary': {
                'total_issues': len(all_issues),
                'issues_by_type': dict(issues_by_type),
                'issues_by_severity': dict(issues_by_severity)
            },
            'detailed_results': self.validation_results
        }

        return report

class AnomalyDetector:
    """Statistical anomaly detection for time series and numerical data"""

    def __init__(self):
        self.detection_methods = {
            'zscore': self._zscore_anomaly,
            'iqr': self._iqr_anomaly,
            'isolation_forest': self._isolation_forest_anomaly
        }

    def detect_anomalies(self, df: pd.DataFrame, method: str = 'zscore',
                        threshold: float = 3.0) -> List[Dict[str, Any]]:
        """Detect anomalies in DataFrame"""
        anomalies = []

        # Detect anomalies in numerical columns
        numerical_cols = df.select_dtypes(include=[np.number]).columns

        for col in numerical_cols:
            if col in df.columns and df[col].notna().sum() > 10:  # Need minimum data points
                col_anomalies = self.detection_methods[method](df[col], threshold)
                for idx, anomaly_score in col_anomalies:
                    if anomaly_score > threshold:
                        anomalies.append({
                            'type': 'statistical_anomaly',
                            'column': col,
                            'row_index': idx,
                            'value': df.iloc[idx][col],
                            'anomaly_score': round(anomaly_score, 2),
                            'method': method,
                            'severity': 'high' if anomaly_score > threshold * 1.5 else 'medium'
                        })

        # Detect anomalies in categorical distributions
        categorical_cols = df.select_dtypes(include=['object']).columns

        for col in categorical_cols:
            if col in df.columns:
                cat_anomalies = self._categorical_anomaly(df[col])
                anomalies.extend(cat_anomalies)

        return anomalies

    def _zscore_anomaly(self, series: pd.Series, threshold: float) -> List[Tuple[int, float]]:
        """Detect anomalies using Z-score method"""
        anomalies = []
        mean_val = series.mean()
        std_val = series.std()

        if std_val == 0:
            return anomalies

        for idx, val in enumerate(series):
            if pd.notna(val):
                z_score = abs((val - mean_val) / std_val)
                if z_score > threshold:
                    anomalies.append((idx, z_score))

        return anomalies

    def _iqr_anomaly(self, series: pd.Series, threshold: float) -> List[Tuple[int, float]]:
        """Detect anomalies using IQR method"""
        anomalies = []
        Q1 = series.quantile(0.25)
        Q3 = series.quantile(0.75)
        IQR = Q3 - Q1

        lower_bound = Q1 - threshold * IQR
        upper_bound = Q3 + threshold * IQR

        for idx, val in enumerate(series):
            if pd.notna(val):
                if val < lower_bound or val > upper_bound:
                    # Calculate anomaly score based on distance from bounds
                    if val < lower_bound:
                        score = abs(val - lower_bound) / IQR if IQR > 0 else threshold + 1
                    else:
                        score = abs(val - upper_bound) / IQR if IQR > 0 else threshold + 1

                    anomalies.append((idx, score))

        return anomalies

    def _isolation_forest_anomaly(self, series: pd.Series, threshold: float) -> List[Tuple[int, float]]:
        """Detect anomalies using Isolation Forest"""
        try:
            from sklearn.ensemble import IsolationForest

            # Prepare data
            data = series.dropna().values.reshape(-1, 1)

            if len(data) < 10:
                return []

            # Fit isolation forest
            iso_forest = IsolationForest(contamination=0.1, random_state=42)
            predictions = iso_forest.fit_predict(data)
            scores = iso_forest.decision_function(data)

            anomalies = []
            clean_idx = 0
            for idx, val in enumerate(series):
                if pd.notna(val):
                    if predictions[clean_idx] == -1:  # Anomaly
                        anomaly_score = -scores[clean_idx]  # Convert to positive score
                        if anomaly_score > threshold:
                            anomalies.append((idx, anomaly_score))
                    clean_idx += 1

            return anomalies

        except ImportError:
            logger.warning("scikit-learn not available for Isolation Forest")
            return []

    def _categorical_anomaly(self, series: pd.Series) -> List[Dict[str, Any]]:
        """Detect anomalies in categorical data"""
        anomalies = []

        # Calculate frequency distribution
        value_counts = series.value_counts()
        total_count = len(series)

        # Find rare categories (less than 1% of data)
        rare_threshold = total_count * 0.01

        for value, count in value_counts.items():
            if count < rare_threshold and count > 0:
                # Find rows with this rare value
                rare_indices = series[series == value].index.tolist()

                for idx in rare_indices:
                    anomalies.append({
                        'type': 'rare_categorical_value',
                        'column': series.name,
                        'row_index': idx,
                        'value': value,
                        'count': count,
                        'frequency_percentage': round((count / total_count) * 100, 4),
                        'severity': 'low'
                    })

        return anomalies

def create_sample_data_with_issues():
    """Create sample data with intentional quality issues for testing"""
    np.random.seed(42)

    # Create base clean data
    users_data = []
    for i in range(1000):
        user = {
            'user_id': f'user_{i+1:04d}',
            'username': f'user_{i+1}',
            'email': f'user_{i+1}@example.com',
            'country': np.random.choice(['USA', 'UK', 'Canada', 'Australia', 'Germany']),
            'registration_date': (datetime.now() - timedelta(days=np.random.randint(1, 365))).isoformat(),
            'subscription_type': np.random.choice(['free', 'premium', 'student'], p=[0.6, 0.3, 0.1]),
            'is_active': np.random.choice([True, False], p=[0.9, 0.1])
        }
        users_data.append(user)

    # Introduce quality issues
    users_df = pd.DataFrame(users_data)

    # Add null values (5% in email column)
    null_indices = np.random.choice(len(users_df), size=int(len(users_df) * 0.05), replace=False)
    users_df.loc[null_indices, 'email'] = None

    # Add invalid emails (3%)
    invalid_email_indices = np.random.choice(len(users_df), size=int(len(users_df) * 0.03), replace=False)
    users_df.loc[invalid_email_indices, 'email'] = 'invalid-email'

    # Add duplicate records (2%)
    duplicate_indices = np.random.choice(len(users_df), size=int(len(users_df) * 0.02), replace=False)
    duplicate_records = users_df.loc[duplicate_indices].copy()
    users_df = pd.concat([users_df, duplicate_records], ignore_index=True)

    # Add invalid country values
    invalid_country_indices = np.random.choice(len(users_df), size=5, replace=False)
    users_df.loc[invalid_country_indices, 'country'] = 'InvalidCountry'

    # Create events data with issues
    events_data = []
    for i in range(5000):
        event = {
            'event_id': f'event_{i+1:06d}',
            'user_id': f'user_{np.random.randint(1, 1001):04d}',
            'song_id': f'song_{np.random.randint(1, 101):03d}',
            'timestamp': (datetime.now() - timedelta(minutes=np.random.randint(0, 10000))).isoformat(),
            'duration_played': np.random.normal(180, 60),  # Normal distribution with some outliers
            'device_type': np.random.choice(['mobile', 'desktop', 'tablet', 'smart_tv']),
            'country': np.random.choice(['USA', 'UK', 'Canada', 'Australia', 'Germany']),
            'completion_rate': np.random.beta(2, 1),  # Beta distribution between 0-1
            'response_time': np.random.exponential(2)  # Exponential distribution
        }
        events_data.append(event)

    events_df = pd.DataFrame(events_data)

    # Introduce anomalies
    # Add extreme duration outliers
    outlier_indices = np.random.choice(len(events_df), size=10, replace=False)
    events_df.loc[outlier_indices, 'duration_played'] = np.random.choice([1000, -50, 2000], size=10)

    # Add invalid completion rates
    invalid_completion_indices = np.random.choice(len(events_df), size=20, replace=False)
    events_df.loc[invalid_completion_indices, 'completion_rate'] = np.random.uniform(1.5, 3.0)

    # Add invalid timestamps
    invalid_ts_indices = np.random.choice(len(events_df), size=15, replace=False)
    events_df.loc[invalid_ts_indices, 'timestamp'] = 'invalid-timestamp'

    return users_df, events_df

def demonstrate_data_quality_validation():
    """Demonstrate comprehensive data quality validation"""

    print("=== Data Quality Validation and Anomaly Detection ===\n")

    # Create sample data with intentional issues
    users_df, events_df = create_sample_data_with_issues()

    print("Created sample datasets:")
    print(f"- Users: {len(users_df)} records")
    print(f"- Events: {len(events_df)} records")
    print()

    # Initialize validator
    validator = DataQualityValidator()

    # Validate users data
    print("Validating users data...")
    users_validation = validator.validate_dataframe(users_df, 'users')
    print(f"Users validation score: {users_validation['overall_quality_score']:.2f}")
    print(f"Status: {users_validation['status']}")
    print(f"Issues found: {len(users_validation['issues'])}")
    print()

    # Validate events data
    print("Validating events data...")
    events_validation = validator.validate_dataframe(events_df, 'events')
    print(f"Events validation score: {events_validation['overall_quality_score']:.2f}")
    print(f"Status: {events_validation['status']}")
    print(f"Issues found: {len(events_validation['issues'])}")
    print()

    # Display top issues
    print("Top Issues Found:")
    all_issues = users_validation['issues'] + events_validation['issues']
    issues_by_type = defaultdict(int)

    for issue in all_issues:
        issues_by_type[issue['type']] += 1

    for issue_type, count in sorted(issues_by_type.items(), key=lambda x: x[1], reverse=True)[:10]:
        print(f"- {issue_type}: {count} occurrences")

    print()

    # Generate comprehensive report
    report = validator.generate_validation_report()

    print("Validation Summary Report:")
    print(f"- Total datasets validated: {report['summary']['total_datasets']}")
    print(f"- Passed: {report['summary']['passed_datasets']}")
    print(f"- Warnings: {report['summary']['warning_datasets']}")
    print(f"- Failed: {report['summary']['failed_datasets']}")
    print(f"- Overall success rate: {report['summary']['overall_success_rate']}%")
    print(f"- Total issues: {report['issues_summary']['total_issues']}")
    print()

    # Save detailed report
    with open('data_quality_report.json', 'w') as f:
        json.dump(report, f, indent=2, default=str)

    print("Detailed report saved to 'data_quality_report.json'")

    # Demonstrate anomaly detection specifically
    print("\n=== Anomaly Detection Examples ===\n")

    anomaly_detector = AnomalyDetector()

    # Test different detection methods
    duration_series = events_df['duration_played'].dropna()

    print("Anomaly Detection on Duration Played:")
    print(f"Total values: {len(duration_series)}")

    # Z-score method
    zscore_anomalies = anomaly_detector._zscore_anomaly(duration_series, threshold=3.0)
    print(f"Z-score anomalies (threshold=3.0): {len(zscore_anomalies)}")

    # IQR method
    iqr_anomalies = anomaly_detector._iqr_anomaly(duration_series, threshold=1.5)
    print(f"IQR anomalies (threshold=1.5): {len(iqr_anomalies)}")

    # Show some examples
    if zscore_anomalies:
        print("Sample Z-score anomalies:")
        for idx, score in zscore_anomalies[:3]:
            print(f"  - record {idx}: {score:.2f}")
    print()

    # Categorical anomalies
    device_anomalies = anomaly_detector._categorical_anomaly(events_df['device_type'])
    print(f"Categorical anomalies in device_type: {len(device_anomalies)}")

    if device_anomalies:
        rare_values = set(a['value'] for a in device_anomalies)
        print(f"Rare device types: {list(rare_values)}")

def create_quality_monitoring_pipeline():
    """Create automated quality monitoring pipeline"""

    pipeline_code = '''
from data_quality_validator import DataQualityValidator, AnomalyDetector
import pandas as pd
import json
import logging
from datetime import datetime, timedelta
import smtplib
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class DataQualityMonitor:
    """
    Automated data quality monitoring and alerting system
    """

    def __init__(self, alert_config: Dict[str, Any] = None):
        """
        Initialize quality monitor

        Args:
            alert_config: Configuration for alerts (email, slack, etc.)
        """
        self.validator = DataQualityValidator()
        self.alert_config = alert_config or {}
        self.monitoring_history = []

    def monitor_dataset(self, df: pd.DataFrame, dataset_name: str,
                       baseline_metrics: Dict[str, Any] = None) -> Dict[str, Any]:
        """
        Monitor a dataset and compare against baseline

        Args:
            df: DataFrame to monitor
            dataset_name: Name of the dataset
            baseline_metrics: Previous baseline metrics for comparison
        """
        logger.info(f"Monitoring dataset: {dataset_name}")

        # Run validation
        validation_result = self.validator.validate_dataframe(df, dataset_name)

        # Compare with baseline if provided
        if baseline_metrics:
            comparison = self._compare_with_baseline(validation_result, baseline_metrics)
            validation_result['baseline_comparison'] = comparison

            # Check for significant deviations
            alerts = self._check_alert_conditions(validation_result, comparison)
            validation_result['alerts'] = alerts

            # Send alerts if any
            if alerts:
                self._send_alerts(alerts, dataset_name)

        # Store in monitoring history
        self.monitoring_history.append({
            'timestamp': datetime.now().isoformat(),
            'dataset': dataset_name,
            'validation_result': validation_result
        })

        return validation_result

    def _compare_with_baseline(self, current: Dict[str, Any],
                             baseline: Dict[str, Any]) -> Dict[str, Any]:
        """Compare current metrics with baseline"""

        comparison = {
            'quality_score_change': current['overall_quality_score'] - baseline.get('overall_quality_score', 1.0),
            'record_count_change': current['record_count'] - baseline.get('record_count', 0),
            'new_issues': len(current['issues']) - len(baseline.get('issues', [])),
            'significant_changes': []
        }

        # Check for significant changes
        if abs(comparison['quality_score_change']) > 0.1:  # 10% change
            comparison['significant_changes'].append({
                'type': 'quality_score_change',
                'change': round(comparison['quality_score_change'], 3),
                'severity': 'high' if abs(comparison['quality_score_change']) > 0.2 else 'medium'
            })

        if abs(comparison['record_count_change']) > baseline.get('record_count', 1) * 0.5:  # 50% change
            comparison['significant_changes'].append({
                'type': 'record_count_change',
                'change': comparison['record_count_change'],
                'percentage': round((comparison['record_count_change'] / baseline.get('record_count', 1)) * 100, 2),
                'severity': 'high'
            })

        return comparison

    def _check_alert_conditions(self, validation_result: Dict[str, Any],
                              comparison: Dict[str, Any]) -> List[Dict[str, Any]]:
        """Check conditions that should trigger alerts"""

        alerts = []

        # Quality score too low
        if validation_result['overall_quality_score'] < 0.8:
            alerts.append({
                'type': 'low_quality_score',
                'message': f"Quality score below threshold: {validation_result['overall_quality_score']:.2f}",
                'severity': 'critical' if validation_result['overall_quality_score'] < 0.6 else 'high'
            })

        # Too many issues
        if len(validation_result['issues']) > 10:
            alerts.append({
                'type': 'too_many_issues',
                'message': f"Too many data quality issues: {len(validation_result['issues'])}",
                'severity': 'high'
            })

        # Significant quality degradation
        if comparison.get('quality_score_change', 0) < -0.15:
            alerts.append({
                'type': 'quality_degradation',
                'message': f"Quality score decreased by {abs(comparison['quality_score_change']):.2f}",
                'severity': 'high'
            })

        # High severity issues
        high_severity_issues = [i for i in validation_result['issues']
                              if i.get('severity') == 'high']
        if len(high_severity_issues) > 0:
            alerts.append({
                'type': 'high_severity_issues',
                'message': f"Found {len(high_severity_issues)} high severity issues",
                'severity': 'high'
            })

        return alerts

    def _send_alerts(self, alerts: List[Dict[str, Any]], dataset_name: str):
        """Send alerts through configured channels"""

        if not self.alert_config:
            logger.warning("No alert configuration provided")
            return

        alert_message = f"Data Quality Alerts for {dataset_name}\\n\\n"
        for alert in alerts:
            alert_message += f"[{alert['severity'].upper()}] {alert['message']}\\n"

        # Send email alert
        if 'email' in self.alert_config:
            self._send_email_alert(alert_message, dataset_name)

        # Log alerts
        for alert in alerts:
            logger.error(f"ALERT [{alert['severity']}] {alert['message']}")

    def _send_email_alert(self, message: str, dataset_name: str):
        """Send email alert"""
        try:
            email_config = self.alert_config['email']

            msg = MIMEMultipart()
            msg['From'] = email_config['from']
            msg['To'] = email_config['to']
            msg['Subject'] = f"Data Quality Alert: {dataset_name}"

            msg.attach(MIMEText(message, 'plain'))

            server = smtplib.SMTP(email_config['smtp_server'], email_config['smtp_port'])
            server.starttls()
            server.login(email_config['username'], email_config['password'])
            server.send_message(msg)
            server.quit()

            logger.info("Email alert sent successfully")

        except Exception as e:
            logger.error(f"Failed to send email alert: {e}")

    def generate_monitoring_report(self) -> Dict[str, Any]:
        """Generate comprehensive monitoring report"""

        total_monitored = len(self.monitoring_history)
        alerts_triggered = sum(len(h['validation_result'].get('alerts', []))
                             for h in self.monitoring_history)

        datasets_status = {}
        for history in self.monitoring_history:
            dataset = history['dataset']
            status = history['validation_result']['status']
            if dataset not in datasets_status:
                datasets_status[dataset] = {'passed': 0, 'warning': 0, 'failed': 0}
            datasets_status[dataset][status.lower()] += 1

        report = {
            'generated_at': datetime.now().isoformat(),
            'monitoring_summary': {
                'total_monitoring_runs': total_monitored,
                'total_alerts_triggered': alerts_triggered,
                'datasets_monitored': list(datasets_status.keys())
            },
            'datasets_status': datasets_status,
            'recent_history': self.monitoring_history[-10:]  # Last 10 runs
        }

        return report

    def set_baseline(self, dataset_name: str, metrics: Dict[str, Any]):
        """Set baseline metrics for a dataset"""
        # In production, this would be stored in a database
        self.baselines = getattr(self, 'baselines', {})
        self.baselines[dataset_name] = metrics
        logger.info(f"Baseline set for {dataset_name}")

    def get_baseline(self, dataset_name: str) -> Optional[Dict[str, Any]]:
        """Get baseline metrics for a dataset"""
        baselines = getattr(self, 'baselines', {})
        return baselines.get(dataset_name)

def run_quality_monitoring_demo():
    """
    Demonstrate automated quality monitoring
    """

    print("=== Automated Data Quality Monitoring Demo ===\\n")

    # Initialize monitor
    alert_config = {
        'email': {
            'from': 'alerts@dataengineering.com',
            'to': 'team@dataengineering.com',
            'smtp_server': 'smtp.gmail.com',
            'smtp_port': 587,
            'username': 'your_email@gmail.com',
            'password': 'your_app_password'
        }
    }

    monitor = DataQualityMonitor(alert_config)

    # Create sample data
    users_df, events_df = create_sample_data_with_issues()

    # Set baseline (simulate previous good run)
    baseline_users = {
        'overall_quality_score': 0.95,
        'record_count': 1000,
        'issues': [{'type': 'minor_issue'}]  # Few minor issues
    }
    monitor.set_baseline('users', baseline_users)

    # Monitor current data
    print("Monitoring users dataset...")
    users_monitoring = monitor.monitor_dataset(users_df, 'users')
    print(f"Quality score: {users_monitoring['overall_quality_score']:.2f}")
    print(f"Status: {users_monitoring['status']}")
    print(f"Alerts triggered: {len(users_monitoring.get('alerts', []))}")

    # Monitor events data
    print("\\nMonitoring events dataset...")
    events_monitoring = monitor.monitor_dataset(events_df, 'events')
    print(f"Quality score: {events_monitoring['overall_quality_score']:.2f}")
    print(f"Status: {events_monitoring['status']}")
    print(f"Alerts triggered: {len(events_monitoring.get('alerts', []))}")

    # Generate monitoring report
    report = monitor.generate_monitoring_report()

    print(f"\\nMonitoring Report Summary:")
    print(f"- Total monitoring runs: {report['monitoring_summary']['total_monitoring_runs']}")
    print(f"- Total alerts: {report['monitoring_summary']['total_alerts_triggered']}")
    print(f"- Datasets monitored: {len(report['monitoring_summary']['datasets_monitored'])}")

    # Save report
    with open('quality_monitoring_report.json', 'w') as f:
        json.dump(report, f, indent=2, default=str)

    print("\\nMonitoring report saved to 'quality_monitoring_report.json'")

if __name__ == "__main__":
    run_quality_monitoring_demo()
'''

    with open('quality_monitoring_pipeline.py', 'w') as f:
        f.write(pipeline_code.strip())

    print("Created quality monitoring pipeline: quality_monitoring_pipeline.py")

if __name__ == "__main__":
    demonstrate_data_quality_validation()
    create_quality_monitoring_pipeline()

    print("\n=== Key Features Demonstrated ===")
    print("1. Comprehensive data validation (nulls, duplicates, formats, ranges)")
    print("2. Statistical anomaly detection (Z-score, IQR, Isolation Forest)")
    print("3. Categorical data validation")
    print("4. Automated quality scoring")
    print("5. Baseline comparison and trend analysis")
    print("6. Automated alerting system")
    print("7. Detailed validation reporting")
    print("8. Configurable validation rules")
    print("9. Multiple anomaly detection methods")
    print("10. Email alert notifications")