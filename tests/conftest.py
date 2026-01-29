import sys
from pathlib import Path

import pytest
from unittest.mock import Mock, MagicMock

# Add the src directory to the Python path for test imports
src_path = Path(__file__).parent.parent / "src"
sys.path.insert(0, str(src_path))


# -------------------------
# Helper Functions
# -------------------------

def create_mock_df_with_write_chain(use_magic_mock=False):
    """Create a mock DataFrame with standard write chain."""
    MockClass = MagicMock if use_magic_mock else Mock
    df = MockClass()
    df.select.return_value = df
    df.withColumn.return_value = df
    df.join.return_value = df
    
    # write chain
    writer = MockClass()
    df.write = writer
    writer.format.return_value = writer
    writer.mode.return_value = writer
    writer.option.return_value = writer
    writer.save = MockClass()
    
    return df


def create_mock_spark_with_reader_chain():
    """Create a mock Spark session with reader/writer chain."""
    spark = MagicMock()
    spark.sql = MagicMock()
    
    # reader chain
    reader = MagicMock()
    spark.read.format.return_value = reader
    spark.read.table.return_value = MagicMock(name="table_df")
    reader.option.return_value = reader
    
    return spark, reader


# -------------------------
# Common Fixtures
# -------------------------

@pytest.fixture
def mock_spark():
    """Generic mock Spark session for data pipeline tests."""
    spark, _ = create_mock_spark_with_reader_chain()
    return spark


@pytest.fixture
def mock_spark_with_reader():
    """Mock Spark session with reader chain for ingestion tests.
    Returns: (spark, reader, df, writer) tuple
    """
    spark, reader = create_mock_spark_with_reader_chain()
    
    df = create_mock_df_with_write_chain(use_magic_mock=True)
    reader.load.return_value = df
    
    return spark, reader, df, df.write


@pytest.fixture
def mock_metadata_df():
    """Mock metadata DataFrame with unpersist capability."""
    df = Mock()
    df.unpersist = Mock()
    return df


@pytest.fixture
def mock_df():
    """Mock DataFrame with transformation and write chains."""
    df = create_mock_df_with_write_chain(use_magic_mock=True)
    df.columns = ["col1", "col2", "_ingestion_date", "_source_file"]
    return df


@pytest.fixture
def mock_silver_df(mock_df):
    """Mock silver DataFrame - alias for mock_df for backward compatibility."""
    return mock_df


@pytest.fixture
def mock_bronze_df(mock_df):
    """Mock bronze DataFrame - alias for mock_df for backward compatibility."""
    return mock_df


@pytest.fixture
def mock_spark_bronze(mock_spark):
    """Mock Spark session for bronze tests - alias for backward compatibility."""
    return mock_spark


@pytest.fixture
def mock_spark_ingestion(mock_spark_with_reader):
    """Mock Spark session for ingestion tests - alias for backward compatibility."""
    return mock_spark_ingestion


@pytest.fixture
def base_metadata_returns():
    """Base metadata configuration for enriched silver tests."""
    return {
        "load_type": "full",
        "key_column": "id",
        "num_cols": ["amount"],
        "space_cols": ["name"],
        "date_cols": ["created_date"],
        "col_map": [
            ("src1", "tgt1", "int"),
            ("src2", "tgt2", "string"),
        ],
    }

