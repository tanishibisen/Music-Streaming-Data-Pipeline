"""
Cloud Services Comparison: AWS vs GCP vs Azure for Data Engineering
"""

import json
import pandas as pd
from typing import Dict, List, Any

class CloudServicesComparison:
    """Compare cloud services across AWS, GCP, and Azure"""

    def __init__(self):
        self.services = {
            'data_storage': {
                'name': 'Data Storage',
                'aws': 'S3',
                'gcp': 'Cloud Storage',
                'azure': 'Blob Storage'
            },
            'data_warehouse': {
                'name': 'Data Warehouse',
                'aws': 'Redshift',
                'gcp': 'BigQuery',
                'azure': 'Synapse Analytics'
            },
            'data_lake': {
                'name': 'Data Lake',
                'aws': 'S3 + Glue',
                'gcp': 'Cloud Storage + Dataproc',
                'azure': 'Data Lake Storage + Data Factory'
            },
            'batch_processing': {
                'name': 'Batch Processing',
                'aws': 'EMR (Spark)',
                'gcp': 'Dataproc (Spark)',
                'azure': 'HDInsight (Spark)'
            },
            'stream_processing': {
                'name': 'Stream Processing',
                'aws': 'Kinesis',
                'gcp': 'Dataflow',
                'azure': 'Stream Analytics'
            },
            'message_queue': {
                'name': 'Message Queue',
                'aws': 'SQS/SNS',
                'gcp': 'Pub/Sub',
                'azure': 'Service Bus/Event Grid'
            },
            'serverless_functions': {
                'name': 'Serverless Functions',
                'aws': 'Lambda',
                'gcp': 'Cloud Functions',
                'azure': 'Functions'
            },
            'workflow_orchestration': {
                'name': 'Workflow Orchestration',
                'aws': 'Step Functions',
                'gcp': 'Cloud Composer (Airflow)',
                'azure': 'Data Factory'
            },
            'managed_database': {
                'name': 'Managed Database',
                'aws': 'RDS/Aurora',
                'gcp': 'Cloud SQL/Spanner',
                'azure': 'SQL Database/Cosmos DB'
            },
            'ml_platform': {
                'name': 'ML Platform',
                'aws': 'SageMaker',
                'gcp': 'AI Platform',
                'azure': 'Machine Learning'
            }
        }

        self.pricing_comparison = {
            'storage_cost_per_gb_month': {
                'aws': 0.023,
                'gcp': 0.020,
                'azure': 0.018
            },
            'data_transfer_out_per_gb': {
                'aws': 0.09,
                'gcp': 0.12,
                'azure': 0.087
            },
            'compute_cost_per_hour': {
                'aws': 0.096,  # t3.medium
                'gcp': 0.076,  # n1-standard-1
                'azure': 0.078   # B2s
            }
        }

        self.performance_benchmarks = {
            'bigquery_vs_redshift_vs_synapse': {
                'query_performance': {
                    'gcp_bigquery': 95,
                    'aws_redshift': 85,
                    'azure_synapse': 80
                },
                'scalability': {
                    'gcp_bigquery': 98,
                    'aws_redshift': 90,
                    'azure_synapse': 88
                },
                'ease_of_use': {
                    'gcp_bigquery': 92,
                    'aws_redshift': 78,
                    'azure_synapse': 82
                }
            }
        }

    def compare_services(self) -> pd.DataFrame:
        """Create service comparison table"""
        comparison_data = []

        for service_key, service_info in self.services.items():
            row = {
                'Service Category': service_info['name'],
                'AWS': service_info['aws'],
                'GCP': service_info['gcp'],
                'Azure': service_info['azure']
            }
            comparison_data.append(row)

        return pd.DataFrame(comparison_data)

    def compare_pricing(self) -> Dict[str, Any]:
        """Compare pricing across services"""
        return {
            'storage_comparison': self.pricing_comparison,
            'cost_analysis': {
                'lowest_storage_cost': min(self.pricing_comparison['storage_cost_per_gb_month'].items(),
                                         key=lambda x: x[1]),
                'lowest_transfer_cost': min(self.pricing_comparison['data_transfer_out_per_gb'].items(),
                                          key=lambda x: x[1]),
                'lowest_compute_cost': min(self.pricing_comparison['compute_cost_per_hour'].items(),
                                         key=lambda x: x[1])
            }
        }

    def get_recommendations(self, use_case: str) -> Dict[str, Any]:
        """Get recommendations based on use case"""

        recommendations = {
            'data_warehouse': {
                'best_for': 'BigQuery (GCP) - Serverless, fast queries, zero maintenance',
                'alternatives': {
                    'aws': 'Redshift - Good for existing AWS users, Spectrum for data lake integration',
                    'azure': 'Synapse - Good for Azure ecosystem, T-SQL support'
                }
            },
            'data_lake': {
                'best_for': 'Cloud Storage (GCP) - Simple, reliable, strong consistency',
                'alternatives': {
                    'aws': 'S3 - Most mature, extensive ecosystem',
                    'azure': 'Data Lake Storage - Good integration with analytics services'
                }
            },
            'streaming': {
                'best_for': 'Kinesis (AWS) - Low latency, high throughput',
                'alternatives': {
                    'gcp': 'Dataflow - Unified batch/stream processing',
                    'azure': 'Stream Analytics - SQL-based stream processing'
                }
            },
            'ml_pipeline': {
                'best_for': 'SageMaker (AWS) - Most comprehensive ML platform',
                'alternatives': {
                    'gcp': 'AI Platform - Strong in AutoML and pre-trained models',
                    'azure': 'Machine Learning - Good integration with Power BI'
                }
            },
            'cost_optimization': {
                'best_for': 'Azure - Generally lowest costs for compute and storage',
                'alternatives': {
                    'gcp': 'Competitive pricing, especially for BigQuery',
                    'aws': 'Best for reserved instances and spot instances'
                }
            }
        }

        return recommendations.get(use_case, {'error': 'Use case not found'})

    def create_migration_guide(self, from_cloud: str, to_cloud: str) -> Dict[str, Any]:
        """Create migration guide between clouds"""

        migration_paths = {
            'aws_to_gcp': {
                'storage': 'S3 → Cloud Storage (use Storage Transfer Service)',
                'database': 'RDS → Cloud SQL, Redshift → BigQuery',
                'compute': 'EC2 → Compute Engine, Lambda → Cloud Functions',
                'data_pipeline': 'Glue → Dataflow, Step Functions → Cloud Composer'
            },
            'aws_to_azure': {
                'storage': 'S3 → Blob Storage (use AzCopy)',
                'database': 'RDS → SQL Database, Redshift → Synapse Analytics',
                'compute': 'EC2 → Virtual Machines, Lambda → Functions',
                'data_pipeline': 'Glue → Data Factory, Step Functions → Logic Apps'
            },
            'gcp_to_aws': {
                'storage': 'Cloud Storage → S3 (use Storage Transfer Service)',
                'database': 'Cloud SQL → RDS, BigQuery → Redshift',
                'compute': 'Compute Engine → EC2, Cloud Functions → Lambda',
                'data_pipeline': 'Dataflow → Glue, Cloud Composer → Step Functions'
            },
            'gcp_to_azure': {
                'storage': 'Cloud Storage → Blob Storage',
                'database': 'Cloud SQL → SQL Database, BigQuery → Synapse Analytics',
                'compute': 'Compute Engine → Virtual Machines, Cloud Functions → Functions',
                'data_pipeline': 'Dataflow → Data Factory, Cloud Composer → Logic Apps'
            },
            'azure_to_aws': {
                'storage': 'Blob Storage → S3 (use AWS CLI)',
                'database': 'SQL Database → RDS, Synapse → Redshift',
                'compute': 'Virtual Machines → EC2, Functions → Lambda',
                'data_pipeline': 'Data Factory → Glue, Logic Apps → Step Functions'
            },
            'azure_to_gcp': {
                'storage': 'Blob Storage → Cloud Storage',
                'database': 'SQL Database → Cloud SQL, Synapse → BigQuery',
                'compute': 'Virtual Machines → Compute Engine, Functions → Cloud Functions',
                'data_pipeline': 'Data Factory → Dataflow, Logic Apps → Cloud Composer'
            }
        }

        key = f"{from_cloud}_to_{to_cloud}"
        return migration_paths.get(key, {'error': 'Migration path not available'})

def demonstrate_comparison():
    """Demonstrate cloud services comparison"""

    print("=== Cloud Services Comparison: AWS vs GCP vs Azure ===\n")

    comparator = CloudServicesComparison()

    # Service comparison
    print("1. Service Mapping:")
    service_df = comparator.compare_services()
    print(service_df.to_string(index=False))
    print()

    # Pricing comparison
    print("2. Pricing Comparison (USD):")
    pricing = comparator.compare_pricing()
    for category, costs in pricing['storage_comparison'].items():
        print(f"{category}:")
        for cloud, cost in costs.items():
            print(f"    {cloud}: ${cost:.4f}")
    print()

    cost_analysis = pricing['cost_analysis']
    print("Cost Analysis:")
    print(f"Lowest storage cost: {cost_analysis['lowest_storage_cost'][0].upper()} (${cost_analysis['lowest_storage_cost'][1]:.4f}/GB/month)")
    print(f"Lowest transfer cost: {cost_analysis['lowest_transfer_cost'][0].upper()} (${cost_analysis['lowest_transfer_cost'][1]:.4f}/GB)")
    print(f"Lowest compute cost: {cost_analysis['lowest_compute_cost'][0].upper()} (${cost_analysis['lowest_compute_cost'][1]:.4f}/hour)")
    print()

    # Use case recommendations
    print("3. Use Case Recommendations:")
    use_cases = ['data_warehouse', 'data_lake', 'streaming', 'ml_pipeline', 'cost_optimization']

    for use_case in use_cases:
        rec = comparator.get_recommendations(use_case)
        print(f"\n{use_case.replace('_', ' ').title()}:")
        print(f"  Best For: {rec['best_for']}")
        print("  Alternatives:")
        for cloud, desc in rec['alternatives'].items():
            print(f"    {cloud.upper()}: {desc}")
    print()

    # Migration guide example
    print("4. Migration Guide Example (AWS to GCP):")
    migration = comparator.create_migration_guide('aws', 'gcp')
    for component, guidance in migration.items():
        print(f"  {component.title()}: {guidance}")
    print()

    # Performance benchmarks
    print("5. Performance Benchmarks (Data Warehouses):")
    benchmarks = comparator.performance_benchmarks['bigquery_vs_redshift_vs_synapse']
    for metric, scores in benchmarks.items():
        print(f"\n{metric.replace('_', ' ').title()}:")
        for service, score in scores.items():
            cloud_name = service.split('_')[0].upper()
            service_name = service.split('_')[1]
            print(f"  {cloud_name} {service_name}: {score}/100")

def create_comparison_report():
    """Create detailed comparison report"""

    comparator = CloudServicesComparison()

    report = {
        'generated_at': pd.Timestamp.now().isoformat(),
        'services_comparison': comparator.compare_services().to_dict('records'),
        'pricing_comparison': comparator.compare_pricing(),
        'recommendations': {
            use_case: comparator.get_recommendations(use_case)
            for use_case in ['data_warehouse', 'data_lake', 'streaming', 'ml_pipeline', 'cost_optimization']
        },
        'migration_guides': {
            'aws_to_gcp': comparator.create_migration_guide('aws', 'gcp'),
            'aws_to_azure': comparator.create_migration_guide('aws', 'azure'),
            'gcp_to_aws': comparator.create_migration_guide('gcp', 'aws'),
            'gcp_to_azure': comparator.create_migration_guide('gcp', 'azure'),
            'azure_to_aws': comparator.create_migration_guide('azure', 'aws'),
            'azure_to_gcp': comparator.create_migration_guide('azure', 'gcp')
        },
        'performance_benchmarks': comparator.performance_benchmarks
    }

    # Save report
    with open('cloud_services_comparison_report.json', 'w') as f:
        json.dump(report, f, indent=2)

    print("Comparison report saved to 'cloud_services_comparison_report.json'")

if __name__ == "__main__":
    demonstrate_comparison()
    create_comparison_report()

    print("\n=== Key Takeaways ===")
    print("1. GCP BigQuery: Best for data warehousing - serverless, fast, easy to use")
    print("2. AWS: Most mature ecosystem, best for complex architectures")
    print("3. Azure: Often lowest cost, good for Microsoft ecosystem integration")
    print("4. Choose based on:")
    print("   - Existing infrastructure and team skills")
    print("   - Specific service strengths for your use case")
    print("   - Cost optimization opportunities")
    print("   - Compliance and regional requirements")
    print("5. Multi-cloud strategies are increasingly common for resilience and cost optimization")