import pandas as pd
import os

def clean_and_merge_csvs(file_paths, output_file):
    """
    Read multiple CSV files, clean missing values, and merge datasets.
    """
    dfs = []
    for file_path in file_paths:
        if os.path.exists(file_path):
            df = pd.read_csv(file_path)
            # Fill missing values with appropriate defaults
            df = df.fillna({
                'age': df['age'].median() if 'age' in df.columns else 0,
                'city': 'Unknown',
                'salary': df['salary'].median() if 'salary' in df.columns else 0,
                'department': 'Unknown'
            })
            dfs.append(df)
        else:
            print(f"File {file_path} not found.")
    
    if dfs:
        # Merge on 'name' column if it exists in all
        merged_df = dfs[0]
        for df in dfs[1:]:
            if 'name' in df.columns and 'name' in merged_df.columns:
                merged_df = pd.merge(merged_df, df, on='name', how='outer')
            else:
                merged_df = pd.concat([merged_df, df], ignore_index=True)
        
        merged_df.to_csv(output_file, index=False)
        print(f"Merged data saved to {output_file}")
        return merged_df
    else:
        print("No data to merge.")
        return None

if __name__ == "__main__":
    files = ['data1.csv', 'data2.csv']
    clean_and_merge_csvs(files, 'merged_data.csv')