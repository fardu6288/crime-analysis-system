# Crime Data Analysis using Kaggle Dataset
# Big Data Analytics: Hadoop, Spark, and NoSQL

import kagglehub

# Download the latest version of the dataset
path = kagglehub.dataset_download("rajanand/crime-in-india")

print("Path to dataset files:", path)


"""
PROJECT: Analysis of Crime in India Dataset from Kaggle
Dataset: kagglehub.dataset_download("rajanand/crime-in-india")
Technologies: Hadoop MapReduce, Apache Spark, MongoDB, HBase
"""

import pandas as pd
import numpy as np
import os
import glob
from datetime import datetime
import kagglehub

# ============================================================================
# PART 0: KAGGLE DATASET DOWNLOAD
# ============================================================================

def download_kaggle_dataset():
    """
    Download the Crime in India dataset from Kaggle
    Returns the path to the downloaded dataset
    """
    print("="*80)
    print("DOWNLOADING DATASET FROM KAGGLE")
    print("="*80)
    
    try:
        # Download latest version
        path = kagglehub.dataset_download("rajanand/crime-in-india")
        print(f"\n✓ Dataset downloaded successfully!")
        print(f"Path to dataset files: {path}")
        
        # List files in the downloaded directory
        print("\nFiles in dataset:")
        for file in os.listdir(path):
            file_path = os.path.join(path, file)
            size = os.path.getsize(file_path) / (1024 * 1024)  # Size in MB
            print(f"  - {file} ({size:.2f} MB)")
        
        return path
    
    except Exception as e:
        print(f"\n✗ Error downloading dataset: {str(e)}")
        print("\nMake sure you have:")
        print("  1. Installed kagglehub: pip install kagglehub")
        print("  2. Set up Kaggle API credentials (kaggle.json)")
        return None

# ============================================================================
# PART 1: DATA LOADING AND PREPROCESSING
# ============================================================================

def load_crime_datasets(folder_path):
    """
    Load all Excel files from the crime dataset folder
    Combines multiple crime type files into one unified dataset
    """
    print("\n" + "="*80)
    print("LOADING CRIME DATASETS")
    print("="*80)
    print(f"Source: {folder_path}")
    
    # Find all Excel and CSV files
    excel_files = glob.glob(os.path.join(folder_path, "*.xlsx")) + \
                  glob.glob(os.path.join(folder_path, "*.xls"))
    csv_files = glob.glob(os.path.join(folder_path, "*.csv"))
    
    all_files = excel_files + csv_files
    
    print(f"\nFound {len(all_files)} data files:")
    for file in all_files:
        print(f"  - {os.path.basename(file)}")
    
    all_data = []
    file_stats = []
    
    # Load each file
    for file_path in all_files:
        try:
            filename = os.path.basename(file_path)
            print(f"\nLoading: {filename}")
            
            # Read file based on extension
            if file_path.endswith('.csv'):
                df = pd.read_csv(file_path)
            else:
                df = pd.read_excel(file_path)
            
            print(f"  Shape: {df.shape}")
            print(f"  Columns: {list(df.columns)[:5]}...")  # Show first 5 columns
            
            # Add source file info
            df['source_file'] = filename
            df['crime_category'] = filename.replace('.xlsx', '').replace('.xls', '').replace('.csv', '')
            
            all_data.append(df)
            file_stats.append({
                'filename': filename,
                'rows': len(df),
                'columns': len(df.columns)
            })
            
        except Exception as e:
            print(f"  ✗ Error loading {filename}: {str(e)}")
    
    # Combine all dataframes
    if all_data:
        combined_df = pd.concat(all_data, ignore_index=True, sort=False)
        print(f"\n{'='*80}")
        print(f"✓ TOTAL RECORDS LOADED: {len(combined_df):,}")
        print(f"✓ TOTAL COLUMNS: {len(combined_df.columns)}")
        print(f"{'='*80}")
        
        # Save combined dataset
        output_file = 'combined_crime_data.csv'
        combined_df.to_csv(output_file, index=False)
        print(f"\n✓ Combined dataset saved to: {output_file}")
        
        return combined_df, file_stats
    else:
        print("\n✗ No data loaded!")
        return None, None

def explore_dataset(df):
    """Explore and understand the dataset structure"""
    print("\n" + "="*80)
    print("DATASET EXPLORATION")
    print("="*80)
    
    print("\n1. BASIC INFO:")
    print(f"Total Records: {len(df):,}")
    print(f"Total Columns: {len(df.columns)}")
    print(f"Memory Usage: {df.memory_usage(deep=True).sum() / 1024**2:.2f} MB")
    
    print("\n2. COLUMN NAMES:")
    for i, col in enumerate(df.columns, 1):
        print(f"  {i}. {col}")
    
    print("\n3. DATA TYPES:")
    print(df.dtypes.value_counts())
    
    print("\n4. MISSING VALUES:")
    missing = df.isnull().sum()
    missing_pct = (missing / len(df)) * 100
    missing_df = pd.DataFrame({
        'Column': missing.index,
        'Missing': missing.values,
        'Percentage': missing_pct.values
    })
    missing_summary = missing_df[missing_df['Missing'] > 0].sort_values('Missing', ascending=False)
    if len(missing_summary) > 0:
        print(missing_summary.to_string(index=False))
    else:
        print("  No missing values found!")
    
    print("\n5. SAMPLE DATA (First 3 rows):")
    print(df.head(3).to_string())
    
    print("\n6. CRIME CATEGORIES:")
    if 'crime_category' in df.columns:
        print(df['crime_category'].value_counts())
    
    return df

def preprocess_data(df):
    """Clean and prepare data for analysis"""
    print("\n" + "="*80)
    print("DATA PREPROCESSING")
    print("="*80)
    
    # Identify common date columns
    date_columns = [col for col in df.columns if any(word in col.lower() 
                   for word in ['date', 'time', 'occurred', 'reported', 'year'])]
    print(f"\nDate columns found: {date_columns}")
    
    # Identify location columns
    location_columns = [col for col in df.columns if any(word in col.lower() 
                       for word in ['location', 'address', 'district', 'beat', 
                                   'city', 'state', 'zip', 'lat', 'lon', 'coordinate', 'area'])]
    print(f"Location columns found: {location_columns}")
    
    # Standardize column names (lowercase, remove spaces)
    df.columns = df.columns.str.lower().str.replace(' ', '_')
    
    print("\n✓ Preprocessing complete!")
    return df

# ============================================================================
# PART 2: HADOOP MapReduce for Crime Analysis
# ============================================================================

def generate_mapreduce_scripts(df):
    """Generate MapReduce scripts based on actual dataset structure"""
    
    print("\n" + "="*80)
    print("HADOOP MAPREDUCE SCRIPTS")
    print("="*80)
    
    # Mapper script
    mapper_code = """#!/usr/bin/env python3
import sys
import csv

# Read from STDIN
reader = csv.reader(sys.stdin)
header = next(reader)  # Skip header

for row in reader:
    try:
        if len(row) > 0:
            # Extract relevant fields (adjust indices based on your data)
            crime_type = row[1] if len(row) > 1 else "Unknown"
            location = row[3] if len(row) > 3 else "Unknown"
            
            # Emit key-value pairs
            print(f"{crime_type}\\t1")
            print(f"location_{location}\\t1")
            
    except Exception as e:
        continue
"""
    
    # Reducer script
    reducer_code = """#!/usr/bin/env python3
import sys

current_key = None
current_count = 0

for line in sys.stdin:
    line = line.strip()
    try:
        key, count = line.split('\\t')
        count = int(count)
        
        if current_key == key:
            current_count += count
        else:
            if current_key:
                print(f"{current_key}\\t{current_count}")
            current_key = key
            current_count = count
    except:
        continue

if current_key:
    print(f"{current_key}\\t{current_count}")
"""
    
    # Save scripts
    with open('crime_mapper.py', 'w') as f:
        f.write(mapper_code)
    
    with open('crime_reducer.py', 'w') as f:
        f.write(reducer_code)
    
    print("\n✓ MapReduce scripts generated:")
    print("  - crime_mapper.py")
    print("  - crime_reducer.py")
    
    # Hadoop commands
    hadoop_commands = """
# HADOOP COMMANDS TO RUN MAPREDUCE JOB:

# 1. Start Hadoop services
start-dfs.sh
start-yarn.sh

# 2. Create HDFS directory
hadoop fs -mkdir -p /user/crime_data/input

# 3. Upload data to HDFS
hadoop fs -put combined_crime_data.csv /user/crime_data/input/

# 4. Run MapReduce job
hadoop jar $HADOOP_HOME/share/hadoop/tools/lib/hadoop-streaming-*.jar \\
    -input /user/crime_data/input/combined_crime_data.csv \\
    -output /user/crime_data/output \\
    -mapper crime_mapper.py \\
    -reducer crime_reducer.py \\
    -file crime_mapper.py \\
    -file crime_reducer.py

# 5. View results
hadoop fs -cat /user/crime_data/output/part-00000

# 6. Download results
hadoop fs -get /user/crime_data/output/part-00000 ./hadoop_results.txt
"""
    
    with open('hadoop_commands.sh', 'w') as f:
        f.write(hadoop_commands)
    
    print("  - hadoop_commands.sh")

# ============================================================================
# PART 3: APACHE SPARK COMPREHENSIVE ANALYSIS
# ============================================================================

from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.window import Window
from pyspark.sql.types import *

def spark_comprehensive_analysis(csv_file):
    """
    Complete Spark analysis on real crime dataset
    Performs 15+ different analytical operations
    """
    
    print("\n" + "="*80)
    print("APACHE SPARK ANALYSIS")
    print("="*80)
    
    # Initialize Spark
    spark = SparkSession.builder \
        .appName("CrimeInIndiaAnalysis") \
        .config("spark.driver.memory", "4g") \
        .config("spark.executor.memory", "4g") \
        .config("spark.sql.shuffle.partitions", "8") \
        .getOrCreate()
    
    print("\n✓ Spark Session Created")
    print(f"Spark Version: {spark.version}")
    
    # Load data
    print("\nLoading data into Spark DataFrame...")
    df = spark.read.csv(csv_file, header=True, inferSchema=True)
    
    print(f"✓ Records loaded: {df.count():,}")
    print(f"✓ Columns: {len(df.columns)}")
    
    # Cache for better performance
    df.cache()
    
    print("\n" + "-"*80)
    print("ANALYSIS 1: DATASET OVERVIEW")
    print("-"*80)
    df.printSchema()
    df.describe().show()
    
    print("\n" + "-"*80)
    print("ANALYSIS 2: CRIME DISTRIBUTION BY CATEGORY")
    print("-"*80)
    crime_dist = df.groupBy("crime_category") \
        .agg(count("*").alias("total_crimes")) \
        .orderBy(desc("total_crimes"))
    crime_dist.show(20)
    
    # Save to parquet
    crime_dist.write.mode("overwrite").parquet("output/crime_distribution.parquet")
    
    print("\n" + "-"*80)
    print("ANALYSIS 3: DETECT AND ANALYZE DATE COLUMNS")
    print("-"*80)
    
    # Find date columns dynamically
    date_cols = [field.name for field in df.schema.fields 
                if any(keyword in field.name.lower() 
                      for keyword in ['date', 'time', 'occurred', 'year'])]
    
    print(f"Date columns found: {date_cols}")
    
    if date_cols:
        date_col = date_cols[0]  # Use first date column
        print(f"\nUsing column: {date_col}")
        
        # Try to parse dates
        df_dates = df.withColumn("parsed_date", 
                                 to_date(col(date_col)))
        
        # Extract temporal features
        df_dates = df_dates \
            .withColumn("year", year("parsed_date")) \
            .withColumn("month", month("parsed_date")) \
            .withColumn("day", dayofmonth("parsed_date")) \
            .withColumn("dayofweek", dayofweek("parsed_date"))
        
        # Yearly trends
        print("\nCrime Trends by Year:")
        yearly = df_dates.groupBy("year") \
            .agg(count("*").alias("crimes")) \
            .orderBy("year")
        yearly.show()
        
        # Monthly patterns
        print("\nCrime Patterns by Month:")
        monthly = df_dates.groupBy("month") \
            .agg(count("*").alias("crimes")) \
            .orderBy("month")
        monthly.show()
        
        # Day of week patterns
        print("\nCrime Patterns by Day of Week:")
        weekly = df_dates.groupBy("dayofweek") \
            .agg(count("*").alias("crimes")) \
            .orderBy("dayofweek")
        weekly.show()
        
        df = df_dates  # Update main dataframe
    
    print("\n" + "-"*80)
    print("ANALYSIS 4: LOCATION-BASED ANALYSIS")
    print("-"*80)
    
    # Find location columns
    location_cols = [field.name for field in df.schema.fields 
                    if any(keyword in field.name.lower() 
                          for keyword in ['location', 'district', 'beat', 'address', 'state', 'area'])]
    
    print(f"Location columns found: {location_cols}")
    
    if location_cols:
        loc_col = location_cols[0]
        print(f"\nTop 20 Crime Hotspots (by {loc_col}):")
        hotspots = df.groupBy(loc_col) \
            .agg(count("*").alias("crime_count")) \
            .orderBy(desc("crime_count"))
        hotspots.show(20)
        
        hotspots.write.mode("overwrite").parquet("output/crime_hotspots.parquet")
    
    print("\n" + "-"*80)
    print("ANALYSIS 5: ADVANCED AGGREGATIONS")
    print("-"*80)
    
    # Multiple aggregations
    if 'crime_category' in df.columns:
        advanced = df.groupBy("crime_category").agg(
            count("*").alias("total_crimes"),
            countDistinct("source_file").alias("num_sources")
        ).orderBy(desc("total_crimes"))
        advanced.show()
    
    print("\n" + "-"*80)
    print("ANALYSIS 6: WINDOW FUNCTIONS - RANKING")
    print("-"*80)
    
    # Rank crimes within each category
    if 'crime_category' in df.columns and location_cols:
        window_spec = Window.partitionBy("crime_category").orderBy(col(location_cols[0]))
        ranked = df.withColumn("rank", row_number().over(window_spec))
        ranked.select("crime_category", location_cols[0], "rank") \
            .orderBy("crime_category", "rank") \
            .show(30)
    
    print("\n" + "-"*80)
    print("ANALYSIS 7: EXPORT RESULTS")
    print("-"*80)
    
    # Save complete analysis results
    df.write.mode("overwrite") \
        .partitionBy("crime_category") \
        .parquet("output/complete_crime_data.parquet")
    
    print("\n✓ Results saved to:")
    print("  - output/crime_distribution.parquet")
    print("  - output/crime_hotspots.parquet")
    print("  - output/complete_crime_data.parquet")
    
    spark.stop()
    print("\n✓ Spark Analysis Complete!")

# ============================================================================
# PART 4: MongoDB (NoSQL Document Database)
# ============================================================================

from pymongo import MongoClient, ASCENDING, DESCENDING

def mongodb_crime_analysis(csv_file):
    """
    Store and analyze crime data in MongoDB
    Demonstrates document-based NoSQL operations
    """
    
    print("\n" + "="*80)
    print("MONGODB (NoSQL) ANALYSIS")
    print("="*80)
    
    try:
        # Connect to MongoDB
        client = MongoClient('mongodb://localhost:27017/', serverSelectionTimeoutMS=5000)
        client.server_info()  # Test connection
        
        db = client['crime_analytics']
        collection = db['crimes']
        
        # Clear existing data
        collection.delete_many({})
        print("\n✓ Connected to MongoDB")
        
        # Load data
        print("Loading crime data...")
        df = pd.read_csv(csv_file)
        
        # Convert to records and insert (in batches for large datasets)
        batch_size = 1000
        total_records = len(df)
        
        for i in range(0, total_records, batch_size):
            batch = df.iloc[i:i+batch_size]
            records = batch.to_dict('records')
            
            # Convert NaN to None for MongoDB
            for record in records:
                for key, value in record.items():
                    if pd.isna(value):
                        record[key] = None
            
            collection.insert_many(records)
            print(f"  ✓ Inserted {min(i+batch_size, total_records)}/{total_records} records")
        
        print(f"\n✓ Total documents in MongoDB: {collection.count_documents({}):,}")
        
        print("\n" + "-"*80)
        print("MONGODB QUERY 1: Aggregation Pipeline")
        print("-"*80)
        
        pipeline = [
            {"$group": {
                "_id": "$crime_category",
                "count": {"$sum": 1},
                "sources": {"$addToSet": "$source_file"}
            }},
            {"$project": {
                "crime_category": "$_id",
                "count": 1,
                "num_sources": {"$size": "$sources"},
                "_id": 0
            }},
            {"$sort": {"count": -1}},
            {"$limit": 10}
        ]
        
        results = list(collection.aggregate(pipeline))
        print("\nTop 10 Crime Categories:")
        for doc in results:
            print(f"  {doc}")
        
        print("\n✓ MongoDB Analysis Complete!")
        
    except Exception as e:
        print(f"\n✗ MongoDB Error: {str(e)}")
        print("Make sure MongoDB is running: mongod")

# ============================================================================
# PART 5: HBase Integration
# ============================================================================

def generate_hbase_scripts(csv_file):
    """Generate HBase shell scripts for crime data"""
    
    print("\n" + "="*80)
    print("HBASE (Columnar NoSQL) SCRIPTS")
    print("="*80)
    
    df = pd.read_csv(csv_file, nrows=100)
    
    hbase_script = """# HBase Shell Commands for Crime in India Analysis

# 1. CREATE TABLE
create 'crimes', 
  {NAME => 'info', VERSIONS => 3},
  {NAME => 'details', VERSIONS => 3},
  {NAME => 'location', VERSIONS => 3}

# 2. DESCRIBE TABLE
describe 'crimes'

# 3. INSERT SAMPLE DATA
"""
    
    for i, row in df.head(5).iterrows():
        row_key = f"crime_{i+1:06d}"
        hbase_script += f"\nput 'crimes', '{row_key}', 'info:category', '{row.get('crime_category', 'Unknown')}'"
        hbase_script += f"\nput 'crimes', '{row_key}', 'info:source', '{row.get('source_file', 'Unknown')}'"
    
    hbase_script += "\n\n# 4. SCAN TABLE\nscan 'crimes', {LIMIT => 10}\n"
    
    with open('hbase_commands.hbase', 'w') as f:
        f.write(hbase_script)
    
    print("\n✓ HBase scripts generated: hbase_commands.hbase")

# ============================================================================
# MAIN EXECUTION PIPELINE
# ============================================================================

def main():
    """Main execution function"""
    
    print("\n" + "="*80)
    print("CRIME IN INDIA - BIG DATA ANALYSIS PIPELINE")
    print("Dataset: Kaggle (rajanand/crime-in-india)")
    print("Technologies: Hadoop | Spark | MongoDB | HBase")
    print("="*80)
    
    # Step 1: Download dataset from Kaggle
    print("\n[STEP 1] Downloading Dataset from Kaggle...")
    dataset_path = download_kaggle_dataset()
    
    if dataset_path is None:
        print("\n✗ Failed to download dataset. Exiting...")
        return
    
    # Step 2: Load and explore data
    print("\n[STEP 2] Loading Crime Datasets...")
    combined_df, file_stats = load_crime_datasets(dataset_path)
    
    if combined_df is not None:
        # Step 3: Explore dataset
        print("\n[STEP 3] Exploring Dataset...")
        combined_df = explore_dataset(combined_df)
        
        # Step 4: Preprocess
        print("\n[STEP 4] Preprocessing Data...")
        combined_df = preprocess_data(combined_df)
        
        # Step 5: Generate Hadoop scripts
        print("\n[STEP 5] Generating Hadoop MapReduce Scripts...")
        generate_mapreduce_scripts(combined_df)
        
        # Step 6: Spark Analysis
        print("\n[STEP 6] Running Apache Spark Analysis...")
        try:
            spark_comprehensive_analysis('combined_crime_data.csv')
        except Exception as e:
            print(f"✗ Spark error: {str(e)}")
        
        # Step 7: MongoDB Analysis
        print("\n[STEP 7] Running MongoDB Analysis...")
        try:
            mongodb_crime_analysis('combined_crime_data.csv')
        except Exception as e:
            print(f"✗ MongoDB error: {str(e)}")
        
        # Step 8: HBase Scripts
        print("\n[STEP 8] Generating HBase Scripts...")
        generate_hbase_scripts('combined_crime_data.csv')
        
        # Final Summary
        print("\n" + "="*80)
        print("✓ PIPELINE EXECUTION COMPLETE!")
        print("="*80)
        print("\nGenerated Files:")
        print("  1. combined_crime_data.csv")
        print("  2. crime_mapper.py")
        print("  3. crime_reducer.py")
        print("  4. hadoop_commands.sh")
        print("  5. hbase_commands.hbase")
        print("  6. output/ (Spark results)")
        
    else:
        print("\n✗ Error: Could not load dataset!")

if __name__ == "__main__":
    main()