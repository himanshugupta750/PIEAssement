import pytest
from unittest.mock import Mock, MagicMock, patch

from data_pipeline import DataPipeline


@pytest.mark.parametrize(
    "input_col, expected",
    [
        # basic cases
        ("Order Date", "order_date"),
        ("Customer-Name", "customer_name"),
        ("Total,Amount", "total_amount"),

        # multiple special characters
        ("Order  Date--Value", "order_date_value"),
        ("A(B){C}", "a_b_c"),

        # leading / trailing junk
        ("__Order__", "order"),
        ("--Order--", "order"),

        # mixed whitespace
        ("  Order \n Date \t ", "order_date"),

        # already normalized
        ("order_date", "order_date"),

        # edge cases
        ("___", ""),
        ("", ""),
    ],
)
def test_normalize_column_name(input_col, expected):
    assert DataPipeline.normalize_column_name(input_col) == expected

def test_cleanseKeyColumn_valid_key_applies_filter_and_dedup():
    df = MagicMock()
    df.columns = ["order_id", "amount"]

    # chaining behavior
    df.filter.return_value = df
    df.dropDuplicates.return_value = df

    with patch("data_pipeline.col") as mock_col:
        # Setup mock col to return chainable mock for filter expressions
        mock_col.return_value.isNotNull.return_value = MagicMock()
        mock_col.return_value.cast.return_value.__ne__ = MagicMock(return_value=MagicMock())
        
        result = DataPipeline.cleanseKeyColumn(df, "order_id")

    df.filter.assert_called_once()
    df.dropDuplicates.assert_called_once_with(["order_id"])
    assert result is df

def test_cleanseKeyColumn_none_key_returns_df():
    df = MagicMock()

    result = DataPipeline.cleanseKeyColumn(df, None)

    assert result is df
    df.filter.assert_not_called()
    df.dropDuplicates.assert_not_called()

def test_cleanseKeyColumn_missing_column_raises():
    df = MagicMock()
    df.columns = ["id", "name"]

    with pytest.raises(ValueError, match="does not exist in DataFrame"):
        DataPipeline.cleanseKeyColumn(df, "order_id")