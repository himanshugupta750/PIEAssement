#------AssumptionWe are making the below assumptions 
#- Data is available in the DBFS location. (Code can be updated to point to any cloud location)
#- Order transactions are loaded incrementaly. 
#- Customer and Product will be a full Load. 
#- We will be mainting a audit table (metadata.filedetails) which contains details related to all pipelines along with watermark value in case of incremental load.
#- create schema bronze,gold,silver

import re
import logging

from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
from pyspark.sql.utils import AnalysisException
from delta.tables import DeltaTable

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class DataPipeline:

    @staticmethod
    def get_spark():
        """Get or create a SparkSession. Use for standalone execution only."""
        return SparkSession.builder.getOrCreate()

    @staticmethod
    def normalize_column_name(col_name):
        col_name = col_name.lower()
        col_name = re.sub(r"[ ,;{}()\n\t=\-]", "_", col_name)
        col_name = re.sub(r"_+", "_", col_name)
        return col_name.strip("_")
    
    @staticmethod
    def ingestBronze(
    source_file: str,
    source_folder: str,
    spark: SparkSession,
    is_multiline: bool = False ):
    # ---------- Metadata ----------
        metadata_df = DataPipeline.fetchSourceMetadata(source_file, spark)
        
        try:
            file_format = DataPipeline.getFileFormat(metadata_df).lower()
            load_type = DataPipeline.getLoadType(metadata_df)  # Full / Incremental

            # ---------- Paths ----------
            raw_base_path = f"/FileStore/raw/{source_folder}"
            bronze_path = f"/FileStore/bronze/{source_folder}"

            is_excel = file_format == "xlsx"

            if is_excel:
                source_path = f"{raw_base_path}/{source_file}.xlsx"
                spark_format = "com.crealytics.spark.excel"
            else:
                source_path = raw_base_path
                spark_format = file_format

            # ---------- Reader ----------
            reader = (
                spark.read
                .format(spark_format)
                .option("inferSchema", "true")
            )

            if spark_format == "json":
                reader = reader.option("multiline", str(is_multiline).lower())

            if spark_format in ["csv", "com.crealytics.spark.excel"]:
                reader = reader.option("header", "true").option("quote", '"').option("escape", '"')

            df = reader.load(source_path)

            # ---------- Source File Column ----------
            source_file_col = (
                lit(source_path) if is_excel else input_file_name()
            )

            df = (
                df.withColumn("_ingestion_date", current_date())
                  .withColumn("_source_file", source_file_col)
            )

            # ---------- Normalize Columns ----------
            df = df.select([
                col(c).alias(DataPipeline.normalize_column_name(c))
                for c in df.columns
            ])

            # ---------- Incremental Filter ----------
            if load_type.lower() == "incremental":
                try:
                    existing_files_df = (
                        spark.read
                        .format("delta")
                        .load(bronze_path)
                        .select("_source_file")
                        .distinct()
                    )

                    df = df.join(
                        existing_files_df,
                        on="_source_file",
                        how="left_anti"  # keep only new files
                    )

                except AnalysisException:
                    # Bronze table doesn't exist yet
                    pass

            # ---------- Write ----------
            write_mode = "overwrite" if load_type.lower() == "full" else "append"

            (
                df.write
                .format("delta")
                .mode(write_mode)
                .option("mergeSchema", "true")
                .save(bronze_path)
            )

            # ---------- Register Delta Table ----------
            spark.sql(f"""
                CREATE TABLE IF NOT EXISTS bronze.{source_folder}
                USING DELTA
                LOCATION '{bronze_path}'
            """)
            logger.info(f"Successfully ingested {source_file} to bronze layer")
        finally:
            metadata_df.unpersist()

    @staticmethod
    def cleanseKeyColumn(df, key_column):
        """Remove null/empty key values and duplicates."""
        if key_column is None:
            return df 
        if key_column not in df.columns:
            raise ValueError(f"Key column '{key_column}' does not exist in DataFrame")
        return (
            df
            .filter(
                col(key_column).isNotNull() &
                (col(key_column).cast("string") != "")
            )
            .dropDuplicates([key_column])
        )

    @staticmethod
    def removeSpaces(df, columnList):
        """Remove extra whitespace from specified columns."""
        for column in columnList:
            if column not in df.columns:
                raise ValueError(f"Column '{column}' does not exist in DataFrame")
            df = df.withColumn(
            column,
            regexp_replace(trim(col(column)), r"\s+", " ")
            )          
        return df

    @staticmethod
    def checkNumeric(df, columnList):
        """Filter rows where specified columns contain valid numeric values."""
        for column in columnList:
            if column not in df.columns:
                raise ValueError(f"Column '{column}' does not exist in DataFrame")
            df = df.filter(
                        (col(column).isNull()) |
                        (col(column).rlike(r'^-?\d+(\.\d+)?$')))
        return df

    @staticmethod
    def fetchSourceMetadata(source_file, spark: SparkSession):
        """Fetch metadata for a source file from the metadata table."""
        df = (
            spark.read.table("metadata.filedetails")
            .filter(col("sourceFile") == source_file)
        )
        if df.head(1) is None or len(df.head(1)) == 0:
            raise ValueError(f"No metadata found for source_file = {source_file}")
        return df.cache()
    
    @staticmethod
    def getLoadType(metadata_df):
        return metadata_df.select("loadType").first()["loadType"]

    @staticmethod
    def getKeyColumn(metadata_df):
        row = metadata_df \
                    .filter(col("isKeyColumn") == True)\
                    .select("sourceColumnName")\
                    .first()  

        return  row["sourceColumnName"] if row else None

    @staticmethod
    def getNumericColumns(metadata_df):
        return [
            row["sourceColumnName"]
            for row in metadata_df
                .filter(col("isNumericColumn") == True)
                .select("sourceColumnName")
                .collect()
        ]

    @staticmethod
    def getSpaceTrimColumns(metadata_df):
        return [
            row["sourceColumnName"]
            for row in metadata_df
                .filter(col("isSpaceRemove") == True)
                .select("sourceColumnName")
                .collect()
        ]

    @staticmethod
    def getFileFormat(metadata_df):
        """Get file format from metadata."""
        return metadata_df.select("fileFormat").first()["fileFormat"]

    @staticmethod
    def getDateColumns(metadata_df):
        """Get list of date columns from metadata."""
        return [
            row["sourceColumnName"]
            for row in metadata_df
                .filter(col("isDateColumn") == True)
                .select("sourceColumnName")
                .collect()
        ]

    @staticmethod
    def getColumnMappings(metadata_df):
        """Returns list of tuples: (source_column, target_column, data_type)."""
        return [
            (
                row["sourceColumnName"],
                row["targetColumnName"],
                row["ColumnDataType"].lower()
            )
            for row in metadata_df
                .select("sourceColumnName", "targetColumnName", "ColumnDataType")
                .collect()
        ]

    @staticmethod
    def spark_type(data_type):
        """Map string data type to Spark DataType."""
        return {
            "int": IntegerType(),
            "integer": IntegerType(),
            "long": LongType(),
            "double": DoubleType(),
            "decimal": DoubleType(),
            "float": FloatType(),
            "date": DateType(),
            "timestamp": TimestampType(),
            "boolean": BooleanType()
        }.get(data_type)

    @staticmethod
    def enrichedOrderTable(df, spark: SparkSession):
        """Enrich orders with customer and product data."""
        customer_df = spark.read.table("silver.customer")
        product_df = spark.read.table("silver.products")
        customer_sel = customer_df.select(col("customer_id"),col("customer_name"),col("country"))
        product_sel = product_df.select(col("product_id"),col("category"),col("sub_category"))

        enriched_df = (df.join(customer_sel, on="customer_id", how="left")
                       .join(product_sel, on="product_id", how="left"))
        enriched_df = enriched_df.withColumn("profit", round(col("profit"), 2))\
                              
        return enriched_df
    
    @staticmethod
    def castStringToDate(df, column_list):
        """Cast string columns to date type."""
        for column_name in column_list:
            if column_name not in df.columns:
                raise ValueError(f"Column '{column_name}' does not exist in DataFrame")
            df = df.withColumn(column_name, to_date(col(column_name), "d/M/yyyy"))
        return df

    @staticmethod
    def enrichedSilver(source_file: str, spark: SparkSession):
        """Process and enrich data for the silver layer."""
        silver_path = f"/FileStore/silver/{source_file}"
        metadata_df = DataPipeline.fetchSourceMetadata(source_file, spark)
        
        try:
            load_type = DataPipeline.getLoadType(metadata_df)
            key_column = DataPipeline.getKeyColumn(metadata_df)
            num_cols = DataPipeline.getNumericColumns(metadata_df)
            space_cols = DataPipeline.getSpaceTrimColumns(metadata_df)
            col_map = DataPipeline.getColumnMappings(metadata_df)
            date_cols = DataPipeline.getDateColumns(metadata_df)

            bronze_df = spark.read.table(f"bronze.{source_file}")
            silver_df = DataPipeline.cleanseKeyColumn(bronze_df, key_column)
            silver_df = DataPipeline.removeSpaces(silver_df, space_cols)
            silver_df = DataPipeline.checkNumeric(silver_df, num_cols)
            silver_df = DataPipeline.castStringToDate(silver_df, date_cols)
            silver_df = silver_df.select(
                [col(src).cast(DataPipeline.spark_type(dtype)).alias(tgt)
                 if dtype != "string" else col(src).alias(tgt)
                 for src, tgt, dtype in col_map])
            
            if source_file == "Orders":
                silver_df = DataPipeline.enrichedOrderTable(silver_df, spark)

            if load_type.lower() == "full":
                (
                    silver_df.write
                    .format("delta")
                    .mode("overwrite")
                    .option("mergeSchema", "true")
                    .save(silver_path)
                )
            # INCREMENTAL LOAD → MERGE
            else:
                if DeltaTable.isDeltaTable(spark, silver_path):
                    delta_silver = DeltaTable.forPath(spark, silver_path)
                    (
                        delta_silver.alias("target")
                        .merge(
                            silver_df.alias("source"),
                            f"target.{key_column} = source.{key_column}"
                        )
                        .whenMatchedUpdateAll()
                        .whenNotMatchedInsertAll()
                        .execute()
                    )
                else:
                    # First-time incremental load
                    (
                        silver_df.write
                        .format("delta")
                        .mode("overwrite")
                        .option("mergeSchema", "true")
                        .save(silver_path)
                    )

            # Register Delta table (NO data copy)
            spark.sql(f"""
                CREATE TABLE IF NOT EXISTS silver.{source_file}
                USING DELTA
                LOCATION '{silver_path}'
            """)
            logger.info(f"Successfully processed silver layer for {source_file}")
        finally:
            metadata_df.unpersist()

    @staticmethod
    def aggOrderTable(spark: SparkSession):
        """Aggregate orders data for the gold layer."""
        gold_path = "/FileStore/gold/AggOrders"
        orders_df = spark.read.table('silver.Orders')
        orders_df = orders_df.withColumn("order_year", year(col("order_date")))
        agg_df = orders_df.groupBy(
            "order_year", "category", "sub_category", "customer_name"
        ).agg(sum(col("profit")).alias("total_profit"))

        (
            agg_df.write
            .format("delta")
            .mode("overwrite")
            .save(gold_path)
        )

        spark.sql(f"""
            CREATE TABLE IF NOT EXISTS gold.AggOrders
            USING DELTA
            LOCATION '{gold_path}'
        """)
        logger.info("Successfully created gold.AggOrders table")



