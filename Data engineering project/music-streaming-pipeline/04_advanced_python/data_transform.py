"""
Reusable modules for data transformation.
"""

import pandas as pd
from sklearn.preprocessing import MinMaxScaler, StandardScaler

def normalize_data(df, columns, method='minmax'):
    """
    Normalize specified columns in the DataFrame.
    
    Parameters:
    - df: pandas DataFrame
    - columns: list of column names to normalize
    - method: 'minmax' or 'standard'
    
    Returns:
    - DataFrame with normalized columns
    """
    if method == 'minmax':
        scaler = MinMaxScaler()
    elif method == 'standard':
        scaler = StandardScaler()
    else:
        raise ValueError("Method must be 'minmax' or 'standard'")
    
    df_normalized = df.copy()
    df_normalized[columns] = scaler.fit_transform(df[columns])
    return df_normalized

def aggregate_data(df, group_by, agg_funcs):
    """
    Aggregate data by specified columns.
    
    Parameters:
    - df: pandas DataFrame
    - group_by: column name or list of column names to group by
    - agg_funcs: dict of column: function pairs for aggregation
    
    Returns:
    - Aggregated DataFrame
    """
    return df.groupby(group_by).agg(agg_funcs).reset_index()

def validate_data(df, rules):
    """
    Validate data based on given rules.
    
    Parameters:
    - df: pandas DataFrame
    - rules: dict of column: validation_function pairs
    
    Returns:
    - dict with validation results
    """
    results = {}
    for column, func in rules.items():
        if column in df.columns:
            results[column] = func(df[column])
        else:
            results[column] = f"Column {column} not found"
    return results

# Example validation functions
def no_nulls(series):
    return series.isnull().sum() == 0

def positive_values(series):
    return (series > 0).all()

# Usage example
if __name__ == "__main__":
    # Sample data
    data = {'A': [1, 2, 3, 4], 'B': [10, 20, 30, 40], 'C': ['x', 'x', 'y', 'y']}
    df = pd.DataFrame(data)
    
    # Normalize
    normalized = normalize_data(df, ['A', 'B'])
    print("Normalized data:")
    print(normalized)
    
    # Aggregate
    aggregated = aggregate_data(df, 'C', {'A': 'mean', 'B': 'sum'})
    print("Aggregated data:")
    print(aggregated)
    
    # Validate
    rules = {'A': no_nulls, 'B': positive_values}
    validation = validate_data(df, rules)
    print("Validation results:")
    print(validation)