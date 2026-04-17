import pandas as pd
import numpy as np
import time
import psutil
import os

def get_memory_usage():
    """Get current memory usage in MB"""
    process = psutil.Process(os.getpid())
    return process.memory_info().rss / 1024 / 1024

def generate_large_dataset(n_rows=1000000):
    """Generate a large dataset with 1M+ rows"""
    np.random.seed(42)
    data = {
        'id': np.arange(n_rows),
        'value1': np.random.randn(n_rows),
        'value2': np.random.randn(n_rows),
        'category': np.random.choice(['A', 'B', 'C', 'D'], n_rows),
        'date': pd.date_range('2020-01-01', periods=n_rows, freq='1min')
    }
    return pd.DataFrame(data)

def analyze_data(df):
    """Perform basic analysis"""
    start_time = time.time()
    initial_memory = get_memory_usage()
    
    # Basic stats
    stats = df.describe()
    
    # Group by operations
    grouped = df.groupby('category').agg({
        'value1': ['mean', 'std'],
        'value2': ['min', 'max']
    })
    
    # Time series analysis
    df['date'] = pd.to_datetime(df['date'])
    df.set_index('date', inplace=True)
    resampled = df.resample('D').mean()
    
    end_time = time.time()
    final_memory = get_memory_usage()
    
    return {
        'stats': stats,
        'grouped': grouped,
        'resampled': resampled,
        'time_taken': end_time - start_time,
        'memory_used': final_memory - initial_memory
    }

def optimize_memory(df):
    """Optimize memory usage"""
    start_memory = get_memory_usage()
    
    # Downcast numeric types
    for col in df.select_dtypes(include=['float64']).columns:
        df[col] = pd.to_numeric(df[col], downcast='float')
    
    for col in df.select_dtypes(include=['int64']).columns:
        df[col] = pd.to_numeric(df[col], downcast='integer')
    
    # Convert object to category if applicable
    for col in df.select_dtypes(include=['object']).columns:
        if df[col].nunique() / len(df) < 0.5:  # Less than 50% unique values
            df[col] = df[col].astype('category')
    
    end_memory = get_memory_usage()
    memory_saved = start_memory - end_memory
    
    return df, memory_saved

def compare_performance():
    """Compare performance with and without optimization"""
    print("Generating large dataset...")
    df = generate_large_dataset(100000)  # Smaller for demo, can increase
    
    print(f"Initial memory usage: {get_memory_usage():.2f} MB")
    print(f"DataFrame memory usage: {df.memory_usage(deep=True).sum() / 1024 / 1024:.2f} MB")
    
    # Analyze without optimization
    print("\nAnalyzing without optimization...")
    results_no_opt = analyze_data(df.copy())
    print(f"Time taken: {results_no_opt['time_taken']:.2f} seconds")
    print(f"Memory used: {results_no_opt['memory_used']:.2f} MB")
    
    # Optimize memory
    print("\nOptimizing memory...")
    df_opt, memory_saved = optimize_memory(df.copy())
    print(f"Memory saved: {memory_saved:.2f} MB")
    print(f"Optimized DataFrame memory usage: {df_opt.memory_usage(deep=True).sum() / 1024 / 1024:.2f} MB")
    
    # Analyze with optimization
    print("\nAnalyzing with optimization...")
    results_opt = analyze_data(df_opt.copy())
    print(f"Time taken: {results_opt['time_taken']:.2f} seconds")
    print(f"Memory used: {results_opt['memory_used']:.2f} MB")
    
    # Performance comparison
    time_improvement = (results_no_opt['time_taken'] - results_opt['time_taken']) / results_no_opt['time_taken'] * 100
    memory_improvement = (results_no_opt['memory_used'] - results_opt['memory_used']) / results_no_opt['memory_used'] * 100
    
    print("\nPerformance Comparison:")
    print(f"Time improvement: {time_improvement:.2f}%")
    print(f"Memory improvement: {memory_improvement:.2f}%")

if __name__ == "__main__":
    compare_performance()