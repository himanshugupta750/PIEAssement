import pytest
from unittest.mock import Mock, MagicMock, patch

from data_pipeline import DataPipeline


# -------------------------
# Parametrized Tests
# -------------------------

@pytest.mark.parametrize(
    "load_type, delta_exists",
    [
        ("full", False),
        ("incremental", True),
        ("incremental", False),
    ],
)
def test_enriched_silver_load_paths(
    load_type,
    delta_exists,
    mock_spark,
    mock_metadata_df,
    mock_silver_df,
    base_metadata_returns,
):
    base_metadata_returns["load_type"] = load_type

    with patch.object(DataPipeline, "get_spark", return_value=mock_spark, create=True), \
         patch.object(DataPipeline, "fetchSourceMetadata", return_value=mock_metadata_df), \
         patch.object(DataPipeline, "getLoadType", return_value=base_metadata_returns["load_type"]), \
         patch.object(DataPipeline, "getKeyColumn", return_value=base_metadata_returns["key_column"]), \
         patch.object(DataPipeline, "getNumericColumns", return_value=base_metadata_returns["num_cols"]), \
         patch.object(DataPipeline, "getSpaceTrimColumns", return_value=base_metadata_returns["space_cols"]), \
         patch.object(DataPipeline, "getDateColumns", return_value=base_metadata_returns["date_cols"]), \
         patch.object(DataPipeline, "getColumnMappings", return_value=base_metadata_returns["col_map"]), \
         patch.object(DataPipeline, "cleanseKeyColumn", return_value=mock_silver_df), \
         patch.object(DataPipeline, "removeSpaces", return_value=mock_silver_df), \
         patch.object(DataPipeline, "checkNumeric", return_value=mock_silver_df), \
         patch.object(DataPipeline, "castStringToDate", return_value=mock_silver_df), \
         patch.object(DataPipeline, "spark_type", return_value="int"), \
         patch("data_pipeline.col") as mock_col, \
         patch("data_pipeline.DeltaTable.isDeltaTable", return_value=delta_exists), \
         patch("data_pipeline.DeltaTable.forPath") as mock_for_path:

        # Setup mock col to return a chainable mock
        mock_col.return_value.cast.return_value.alias.return_value = Mock()
        mock_silver_df.select.return_value = mock_silver_df

        if delta_exists:
            mock_delta = Mock()
            mock_for_path.return_value = mock_delta
            mock_delta.alias.return_value.merge.return_value \
                .whenMatchedUpdateAll.return_value \
                .whenNotMatchedInsertAll.return_value \
                .execute = Mock()

        DataPipeline.enrichedSilver("Customers", mock_spark)

        # ---------- Assertions ----------
        mock_spark.read.table.assert_called_once_with("bronze.Customers")
        mock_metadata_df.unpersist.assert_called_once()
        mock_spark.sql.assert_called_once()


def test_enriched_silver_orders_enrichment(
    mock_spark,
    mock_metadata_df,
    mock_silver_df,
    base_metadata_returns,
):
    with patch.object(DataPipeline, "get_spark", return_value=mock_spark, create=True), \
         patch.object(DataPipeline, "fetchSourceMetadata", return_value=mock_metadata_df), \
         patch.object(DataPipeline, "getLoadType", return_value="full"), \
         patch.object(DataPipeline, "getKeyColumn", return_value="order_id"), \
         patch.object(DataPipeline, "getNumericColumns", return_value=[]), \
         patch.object(DataPipeline, "getSpaceTrimColumns", return_value=[]), \
         patch.object(DataPipeline, "getDateColumns", return_value=[]), \
         patch.object(DataPipeline, "getColumnMappings", return_value=[]), \
         patch.object(DataPipeline, "cleanseKeyColumn", return_value=mock_silver_df), \
         patch.object(DataPipeline, "removeSpaces", return_value=mock_silver_df), \
         patch.object(DataPipeline, "checkNumeric", return_value=mock_silver_df), \
         patch.object(DataPipeline, "castStringToDate", return_value=mock_silver_df), \
         patch.object(DataPipeline, "enrichedOrderTable", return_value=mock_silver_df) as mock_orders, \
         patch("data_pipeline.col") as mock_col:

        # Setup mock col to return a chainable mock
        mock_col.return_value.cast.return_value.alias.return_value = Mock()
        mock_silver_df.select.return_value = mock_silver_df

        DataPipeline.enrichedSilver("Orders", mock_spark)

        mock_orders.assert_called_once_with(mock_silver_df, mock_spark)
        mock_metadata_df.unpersist.assert_called_once()


# -------------------------
# ingestBronze Tests
# -------------------------

@pytest.mark.parametrize(
    "file_format, load_type, write_mode",
    [
        ("json", "full", "overwrite"),
        ("csv", "full", "overwrite"),
        ("xlsx", "full", "overwrite"),
        ("json", "incremental", "append"),
        ("csv", "incremental", "append"),
    ],
)
def test_ingest_bronze_load_types(
    file_format,
    load_type,
    write_mode,
    mock_spark_bronze,
    mock_metadata_df,
    mock_bronze_df,
):
    """Test ingestBronze handles different file formats and load types correctly."""
    # Setup reader chain
    reader = MagicMock()
    mock_spark_bronze.read.format.return_value = reader
    reader.option.return_value = reader
    reader.load.return_value = mock_bronze_df

    with patch.object(DataPipeline, "fetchSourceMetadata", return_value=mock_metadata_df), \
         patch.object(DataPipeline, "getFileFormat", return_value=file_format), \
         patch.object(DataPipeline, "getLoadType", return_value=load_type), \
         patch("data_pipeline.col") as mock_col, \
         patch("data_pipeline.current_date") as mock_current_date, \
         patch("data_pipeline.input_file_name") as mock_input_file, \
         patch("data_pipeline.lit") as mock_lit:

        # Setup mocks for PySpark functions
        mock_col.return_value.alias.return_value = MagicMock()
        mock_current_date.return_value = MagicMock()
        mock_input_file.return_value = MagicMock()
        mock_lit.return_value = MagicMock()

        DataPipeline.ingestBronze("test_file", "test_folder", mock_spark_bronze)

        # Verify write mode based on load type
        mock_bronze_df.write.format.assert_called_once_with("delta")
        mock_bronze_df.write.format.return_value.mode.assert_called_once_with(write_mode)
        
        # Verify metadata cleanup
        mock_metadata_df.unpersist.assert_called_once()


def test_ingest_bronze_json_options(
    mock_spark_bronze,
    mock_metadata_df,
    mock_bronze_df,
):
    """Test ingestBronze sets correct options for JSON format."""
    reader = MagicMock()
    mock_spark_bronze.read.format.return_value = reader
    reader.option.return_value = reader
    reader.load.return_value = mock_bronze_df

    with patch.object(DataPipeline, "fetchSourceMetadata", return_value=mock_metadata_df), \
         patch.object(DataPipeline, "getFileFormat", return_value="json"), \
         patch.object(DataPipeline, "getLoadType", return_value="full"), \
         patch("data_pipeline.col") as mock_col, \
         patch("data_pipeline.current_date"), \
         patch("data_pipeline.input_file_name"):

        mock_col.return_value.alias.return_value = MagicMock()

        DataPipeline.ingestBronze("test_file", "test_folder", mock_spark_bronze, is_multiline=True)

        # Verify JSON-specific options
        mock_spark_bronze.read.format.assert_called_once_with("json")
        reader.option.assert_any_call("inferSchema", "true")
        reader.option.assert_any_call("multiline", "true")


def test_ingest_bronze_csv_options(
    mock_spark_bronze,
    mock_metadata_df,
    mock_bronze_df,
):
    """Test ingestBronze sets correct options for CSV format."""
    reader = MagicMock()
    mock_spark_bronze.read.format.return_value = reader
    reader.option.return_value = reader
    reader.load.return_value = mock_bronze_df

    with patch.object(DataPipeline, "fetchSourceMetadata", return_value=mock_metadata_df), \
         patch.object(DataPipeline, "getFileFormat", return_value="csv"), \
         patch.object(DataPipeline, "getLoadType", return_value="full"), \
         patch("data_pipeline.col") as mock_col, \
         patch("data_pipeline.current_date"), \
         patch("data_pipeline.input_file_name"):

        mock_col.return_value.alias.return_value = MagicMock()

        DataPipeline.ingestBronze("test_file", "test_folder", mock_spark_bronze)

        # Verify CSV-specific options
        mock_spark_bronze.read.format.assert_called_once_with("csv")
        reader.option.assert_any_call("header", "true")


def test_ingest_bronze_excel_format(
    mock_spark_bronze,
    mock_metadata_df,
    mock_bronze_df,
):
    """Test ingestBronze handles Excel format correctly."""
    reader = MagicMock()
    mock_spark_bronze.read.format.return_value = reader
    reader.option.return_value = reader
    reader.load.return_value = mock_bronze_df

    with patch.object(DataPipeline, "fetchSourceMetadata", return_value=mock_metadata_df), \
         patch.object(DataPipeline, "getFileFormat", return_value="xlsx"), \
         patch.object(DataPipeline, "getLoadType", return_value="full"), \
         patch("data_pipeline.col") as mock_col, \
         patch("data_pipeline.current_date"), \
         patch("data_pipeline.lit") as mock_lit:

        mock_col.return_value.alias.return_value = MagicMock()
        mock_lit.return_value = MagicMock()

        DataPipeline.ingestBronze("test_file", "test_folder", mock_spark_bronze)

        # Verify Excel uses crealytics format
        mock_spark_bronze.read.format.assert_called_once_with("com.crealytics.spark.excel")
        # Verify correct source path for Excel
        reader.load.assert_called_once_with("/FileStore/raw/test_folder/test_file.xlsx")


def test_ingest_bronze_paths(
    mock_spark_bronze,
    mock_metadata_df,
    mock_bronze_df,
):
    """Test ingestBronze uses correct source and bronze paths."""
    reader = MagicMock()
    mock_spark_bronze.read.format.return_value = reader
    reader.option.return_value = reader
    reader.load.return_value = mock_bronze_df

    with patch.object(DataPipeline, "fetchSourceMetadata", return_value=mock_metadata_df), \
         patch.object(DataPipeline, "getFileFormat", return_value="json"), \
         patch.object(DataPipeline, "getLoadType", return_value="full"), \
         patch("data_pipeline.col") as mock_col, \
         patch("data_pipeline.current_date"), \
         patch("data_pipeline.input_file_name"):

        mock_col.return_value.alias.return_value = MagicMock()

        DataPipeline.ingestBronze("orders", "sales", mock_spark_bronze)

        # Verify source path
        reader.load.assert_called_once_with("/FileStore/raw/sales")
        # Verify bronze path
        mock_bronze_df.write.format.return_value.mode.return_value.option.return_value.save.assert_called_once_with(
            "/FileStore/bronze/sales"
        )


def test_ingest_bronze_creates_delta_table(
    mock_spark_bronze,
    mock_metadata_df,
    mock_bronze_df,
):
    """Test ingestBronze creates Delta table registration."""
    reader = MagicMock()
    mock_spark_bronze.read.format.return_value = reader
    reader.option.return_value = reader
    reader.load.return_value = mock_bronze_df

    with patch.object(DataPipeline, "fetchSourceMetadata", return_value=mock_metadata_df), \
         patch.object(DataPipeline, "getFileFormat", return_value="json"), \
         patch.object(DataPipeline, "getLoadType", return_value="full"), \
         patch("data_pipeline.col") as mock_col, \
         patch("data_pipeline.current_date"), \
         patch("data_pipeline.input_file_name"):

        mock_col.return_value.alias.return_value = MagicMock()

        DataPipeline.ingestBronze("data", "analytics", mock_spark_bronze)

        # Verify SQL called to create table
        mock_spark_bronze.sql.assert_called_once()
        sql_call = mock_spark_bronze.sql.call_args.args[0]
        assert "CREATE TABLE IF NOT EXISTS bronze.analytics" in sql_call
        assert "USING DELTA" in sql_call
        assert "/FileStore/bronze/analytics" in sql_call


def test_ingest_bronze_adds_metadata_columns(
    mock_spark_bronze,
    mock_metadata_df,
    mock_bronze_df,
):
    """Test ingestBronze adds ingestion metadata columns."""
    reader = MagicMock()
    mock_spark_bronze.read.format.return_value = reader
    reader.option.return_value = reader
    reader.load.return_value = mock_bronze_df

    with patch.object(DataPipeline, "fetchSourceMetadata", return_value=mock_metadata_df), \
         patch.object(DataPipeline, "getFileFormat", return_value="json"), \
         patch.object(DataPipeline, "getLoadType", return_value="full"), \
         patch("data_pipeline.col") as mock_col, \
         patch("data_pipeline.current_date") as mock_current_date, \
         patch("data_pipeline.input_file_name") as mock_input_file:

        mock_col.return_value.alias.return_value = MagicMock()

        DataPipeline.ingestBronze("test_file", "test_folder", mock_spark_bronze)

        # Verify metadata columns added
        withColumn_calls = [call.args[0] for call in mock_bronze_df.withColumn.call_args_list]
        assert "_ingestion_date" in withColumn_calls
        assert "_source_file" in withColumn_calls
