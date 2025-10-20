"""
Path Configuration Management
NO HARD-CODING: All paths configurable via YAML

Module này cung cấp:
- PathConfig class để manage paths centrally
- Get paths cho raw/bronze/silver/gold layers
- Singleton pattern để ensure consistency

Best Practice:
- Always use get_path_config() để get PathConfig instance
- Paths được load từ conf/paths.yaml
"""

import os
from pathlib import Path
import yaml


class PathConfig:
    """
    Central path management - NO HARD-CODING!
    
    Class này load tất cả paths từ YAML config và cung cấp
    methods để get paths cho different layers và tables.
    
    Example:
        >>> from src.config.path_config import get_path_config
        >>> path_config = get_path_config()
        >>> csv_path = path_config.get_raw_path("datasets")
        >>> bronze_path = path_config.get_bronze_path("datasets")
    """
    
    def __init__(self, config_path="conf/paths.yaml"):
        """
        Initialize path config từ YAML file
        
        Args:
            config_path: Path to YAML config file (relative to project root)
        """
        # Get project root directory (3 levels up: config -> src -> project_root)
        self.project_root = Path(__file__).parent.parent.parent
        
        # Load config nếu exists
        config_file = self.project_root / config_path
        if config_file.exists():
            with open(config_file, 'r') as f:
                config = yaml.safe_load(f)
                self._paths = config.get('paths', {})
                self._tables = config.get('tables', [])
        else:
            # Fallback to default paths nếu config không tồn tại
            print(f"⚠️  Config file not found: {config_file}")
            print(f"⚠️  Using default paths")
            self._paths = self._get_default_paths()
            self._tables = ['datasets', 'users', 'competitions', 'kernels', 'tags']
    
    def _get_default_paths(self):
        """
        Get default path configuration
        
        Returns:
            dict: Default paths
        """
        return {
            'raw': 'data/meta/raw',
            'bronze': 'data/meta/bronze',
            'silver': 'data/meta/silver',
            'gold': 'data/meta/gold'
        }
    
    def get_raw_path(self, table_name=None):
        """
        Get path to raw CSV file hoặc raw directory
        
        Args:
            table_name: Tên table (optional). Nếu None, return base directory
            
        Returns:
            str: Absolute path to CSV file hoặc directory
            
        Example:
            >>> path_config = get_path_config()
            >>> csv_path = path_config.get_raw_path("datasets")
            >>> # Returns: /full/path/to/data/meta/raw/Datasets.csv
        """
        base = self.project_root / self._paths['raw']
        if table_name:
            # Capitalize first letter cho CSV filename (e.g., Datasets.csv)
            filename = f"{table_name.capitalize()}.csv"
            return str(base / filename)
        return str(base)
    
    def get_bronze_path(self, table_name):
        """
        Get path to bronze parquet directory
        
        Args:
            table_name: Tên table
            
        Returns:
            str: Absolute path to bronze parquet directory
            
        Example:
            >>> path = path_config.get_bronze_path("datasets")
            >>> # Returns: /full/path/to/data/meta/bronze/datasets
        """
        base = self.project_root / self._paths['bronze']
        return str(base / table_name.lower())
    
    def get_silver_path(self, table_name):
        """
        Get path to silver parquet directory
        
        Args:
            table_name: Tên table
            
        Returns:
            str: Absolute path to silver parquet directory
            
        Example:
            >>> path = path_config.get_silver_path("datasets")
            >>> # Returns: /full/path/to/data/meta/silver/datasets_cleaned
        """
        base = self.project_root / self._paths['silver']
        return str(base / f"{table_name.lower()}_cleaned")
    
    def get_gold_path(self, table_name):
        """
        Get path to gold parquet directory
        
        Args:
            table_name: Tên KPI table hoặc curated table
            
        Returns:
            str: Absolute path to gold parquet directory
            
        Example:
            >>> path = path_config.get_gold_path("user_360_view")
            >>> # Returns: /full/path/to/data/meta/gold/user_360_view
        """
        base = self.project_root / self._paths['gold']
        return str(base / table_name.lower())
    
    def get_all_tables(self):
        """
        Get list of all table names từ config
        
        Returns:
            list: List of table names
            
        Example:
            >>> tables = path_config.get_all_tables()
            >>> print(tables)  # ['datasets', 'users', 'competitions', 'kernels', 'tags']
        """
        return self._tables
    
    def validate_raw_files(self):
        """
        Validate rằng tất cả CSV files tồn tại trong raw directory
        
        Returns:
            dict: Validation results {table_name: exists (bool)}
            
        Example:
            >>> results = path_config.validate_raw_files()
            >>> print(results)  # {'datasets': True, 'users': True, ...}
        """
        results = {}
        for table in self._tables:
            csv_path = Path(self.get_raw_path(table))
            results[table] = csv_path.exists()
        
        return results
    
    def print_paths_summary(self):
        """
        Print summary của all configured paths
        
        Useful để debug và verify paths
        """
        print("\n" + "=" * 70)
        print("PATH CONFIGURATION SUMMARY")
        print("=" * 70)
        print(f"Project Root: {self.project_root}")
        print(f"\nLayers:")
        for layer, path in self._paths.items():
            full_path = self.project_root / path
            exists = "✓" if full_path.exists() else "✗"
            print(f"  {exists} {layer:10} : {full_path}")
        
        print(f"\nTables ({len(self._tables)}):")
        for table in self._tables:
            print(f"  - {table}")
        
        print("\n" + "=" * 70 + "\n")


# ============================================================================
# Singleton Pattern
# Ensure only one PathConfig instance exists
# ============================================================================

_path_config = None


def get_path_config():
    """
    Get or create PathConfig singleton instance
    
    Singleton pattern ensures rằng tất cả code đều dùng
    cùng một PathConfig instance với consistent settings.
    
    Returns:
        PathConfig: Singleton PathConfig instance
        
    Example:
        >>> from src.config.path_config import get_path_config
        >>> path_config = get_path_config()
        >>> raw_path = path_config.get_raw_path("datasets")
    """
    global _path_config
    if _path_config is None:
        _path_config = PathConfig()
    return _path_config


# ============================================================================
# Convenience Functions
# Quick access functions cho common use cases
# ============================================================================

def get_raw_dir():
    """Get raw data directory path"""
    return get_path_config().get_raw_path()


def get_bronze_dir():
    """Get bronze layer directory path"""
    pc = get_path_config()
    return str(Path(pc.project_root) / pc._paths['bronze'])


def get_silver_dir():
    """Get silver layer directory path"""
    pc = get_path_config()
    return str(Path(pc.project_root) / pc._paths['silver'])


def get_gold_dir():
    """Get gold layer directory path"""
    pc = get_path_config()
    return str(Path(pc.project_root) / pc._paths['gold'])


# ============================================================================
# Module Test
# ============================================================================

if __name__ == "__main__":
    print("\n🧪 Testing Path Config Module...")
    
    # Test 1: Get singleton instance
    print("\n🧪 Test: Get PathConfig singleton")
    pc1 = get_path_config()
    pc2 = get_path_config()
    assert pc1 is pc2, "Should be same instance (singleton)"
    print("✓ Singleton pattern works correctly")
    
    # Test 2: Print summary
    pc1.print_paths_summary()
    
    # Test 3: Get specific paths
    print("🧪 Test: Get specific paths")
    print(f"✓ Raw CSV (datasets): {pc1.get_raw_path('datasets')}")
    print(f"✓ Bronze (users): {pc1.get_bronze_path('users')}")
    print(f"✓ Silver (competitions): {pc1.get_silver_path('competitions')}")
    print(f"✓ Gold (user_360): {pc1.get_gold_path('user_360_view')}")
    
    # Test 4: Validate raw files
    print("\n🧪 Test: Validate raw CSV files")
    validation = pc1.validate_raw_files()
    for table, exists in validation.items():
        status = "✓" if exists else "✗"
        print(f"{status} {table}.csv: {'Found' if exists else 'NOT FOUND'}")
    
    # Test 5: Get all tables
    print("\n🧪 Test: Get all tables")
    tables = pc1.get_all_tables()
    print(f"✓ Found {len(tables)} tables: {', '.join(tables)}")
    
    print("\n✅ All tests passed!")
