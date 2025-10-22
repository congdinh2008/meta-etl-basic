"""
Spark Session Configuration Factory
Hardware: 8 CPU cores, 32GB RAM
NO HARD-CODING: All settings configurable via YAML

Module này cung cấp factory functions để:
- Tạo optimized Spark session
- Load configuration từ YAML
- Stop Spark session và release resources
"""

from pyspark.sql import SparkSession
from datetime import datetime
import yaml
import os
from pathlib import Path


def load_spark_config(config_path="conf/spark_config.yaml"):
    """
    Load Spark configuration từ YAML file
    
    Args:
        config_path: Path to YAML config file (relative to project root)
        
    Returns:
        dict: Spark configuration dictionary
        
    Raises:
        FileNotFoundError: Nếu config file không tồn tại
    """
    # Get project root directory
    project_root = Path(__file__).parent.parent.parent
    config_file = project_root / config_path
    
    if not config_file.exists():
        raise FileNotFoundError(
            f"Config file not found: {config_file}\n"
            f"Please create {config_path} in project root"
        )
    
    with open(config_file, 'r') as f:
        config = yaml.safe_load(f)
    
    return config['spark']


def create_spark_session(app_name="Meta ETL", config_path=None):
    """
    Factory function để tạo optimized Spark session
    
    Hardware allocation (8 CPU cores, 32GB RAM):
    - Spark: 7 cores (local[7]) - 1 core reserved cho OS
    - Driver: 8GB memory (25% of 32GB)
    - Executor: 12GB memory (37.5% of 32GB)
    - Shuffle partitions: 28 (4x số cores)
    - Remaining: 12GB cho OS + buffer
    
    Optimizations:
    - Adaptive query execution enabled
    - Coalesce partitions after shuffle
    - Skewed join handling
    - Snappy compression cho Parquet
    - Kryo serialization
    
    Args:
        app_name: Application name (hiển thị trong Spark UI)
        config_path: Path to config file (optional, uses default nếu None)
        
    Returns:
        SparkSession: Configured Spark session
        
    Example:
        >>> spark = create_spark_session("Bronze Ingestion")
        >>> # Use spark session
        >>> stop_spark_session(spark)
    """
    
    # Load config nếu provided, else use defaults
    if config_path:
        config = load_spark_config(config_path)
        master = config.get('master', 'local[7]')
        driver_memory = config.get('driver_memory', '8g')
        executor_memory = config.get('executor_memory', '12g')
        shuffle_partitions = config.get('shuffle_partitions', 28)
    else:
        # Default optimized settings
        master = 'local[7]'
        driver_memory = '8g'
        executor_memory = '12g'
        shuffle_partitions = 28
    
    # Build Spark session với comprehensive config
    builder = SparkSession.builder \
        .appName(f"{app_name} - Medallion Architecture") \
        .master(master) \
        .config("spark.driver.memory", driver_memory) \
        .config("spark.executor.memory", executor_memory) \
        .config("spark.driver.maxResultSize", "4g") \
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions)) \
        .config("spark.default.parallelism", str(shuffle_partitions)) \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
        .config("spark.sql.adaptive.skewJoin.enabled", "true") \
        .config("spark.sql.adaptive.advisoryPartitionSizeInBytes", "64MB") \
        .config("spark.sql.autoBroadcastJoinThreshold", "10485760") \
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer") \
        .config("spark.sql.parquet.compression.codec", "snappy") \
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic") \
        .config("spark.memory.fraction", "0.8") \
        .config("spark.memory.storageFraction", "0.3") \
        .config("spark.memory.offHeap.enabled", "true") \
        .config("spark.memory.offHeap.size", "2g") \
        .config("spark.sql.files.maxPartitionBytes", "128MB") \
        .config("spark.sql.session.timeZone", "UTC")
    
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    
    # Print configuration summary
    print("=" * 70)
    print("✓ Spark Session Created Successfully")
    print("=" * 70)
    print(f"App Name: {app_name}")
    print(f"Spark Version: {spark.version}")
    print(f"Master: {master}")
    print(f"Driver Memory: {driver_memory}")
    print(f"Executor Memory: {executor_memory}")
    print(f"Shuffle Partitions: {shuffle_partitions}")
    print(f"Timestamp: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    print("=" * 70)
    
    return spark


def stop_spark_session(spark):
    """
    Stop Spark session và release resources
    
    Best practice: Always stop Spark session khi hoàn thành
    để release memory và CPU resources
    
    Args:
        spark: SparkSession instance to stop
        
    Example:
        >>> spark = create_spark_session("My App")
        >>> # Do work...
        >>> stop_spark_session(spark)
    """
    if spark:
        app_name = spark.sparkContext.appName
        spark.stop()
        print(f"✓ Spark session '{app_name}' stopped - Resources released")
    else:
        print("⚠️  No active Spark session to stop")


def get_spark_ui_url(spark):
    """
    Get Spark UI URL để monitor job progress
    
    Args:
        spark: SparkSession instance
        
    Returns:
        str: Spark UI URL (typically http://localhost:4040)
    """
    try:
        ui_url = spark.sparkContext.uiWebUrl
        return ui_url
    except Exception as e:
        return f"Spark UI not available: {str(e)}"


# Example usage
if __name__ == "__main__":
    # Test Spark session creation
    print("\n🧪 Testing Spark Session Creation...")
    
    spark = create_spark_session("Test App")
    
    print(f"\n📊 Spark UI URL: {get_spark_ui_url(spark)}")
    
    # Test simple operation
    print("\n🧪 Testing simple operation...")
    test_df = spark.range(100)
    count = test_df.count()
    print(f"✓ Test successful: Created DataFrame with {count} rows")
    
    # Cleanup
    stop_spark_session(spark)
    print("\n✅ All tests passed!")
