# Microsoft Fabric notebook source
from abc import ABC, abstractmethod

from datetime import datetime
from typing import Optional

# import requests
import pyspark
from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import DataFrame
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, LongType,  DecimalType, TimestampType


class WriteDeltaTableLogger(ABC):

    """
    Class responsible for handling the logging information for the data transfer done during transformations.
    """

    def __init__(
            self,  jdbc_url: str, table_name: str, logging_db_schema: str) -> None:
        """
        Args:
            jdbc_url: URL for the JDBC connection to the CDB
            jdbc_user: username for JDBC login
            jdbc_pwd: password for JDBC login
        """
        self.spark = SparkSession.getActiveSession()

        self.db_url = jdbc_url
        self.table_name = f"{logging_db_schema}.{table_name}"

        self.operations = set(["MERGE", "WRITE", "DELETE", "UPDATE"])

    def _extract_history_data(self, delta_table_path: str, start_time: datetime) -> DataFrame:
        """
        Extracts historical data from a Delta table and returns a DataFrame with aggregated metrics.

        Args:
            delta_table_path (str): The path to the Delta table.
            start_time (datetime): The start time for filtering the Delta table history.

        Returns:
            DataFrame: A DataFrame with aggregated metrics.
        """
        metrics_df = (
            DeltaTable.forPath(self.spark, delta_table_path)
            .history()
            .filter(F.col("timestamp") >= start_time)
            .filter(F.col("operation").isin(self.operations))
            .withColumn(
                "num_inserted_rows",
                F.coalesce(
                    F.col("operationMetrics.numTargetRowsInserted"),
                    F.col("operationMetrics.numOutputRows")
                ),
            )
            .withColumn(
                "num_deleted_rows",
                F.coalesce(
                    F.col("operationMetrics.numDeletedRows"),
                    F.col("operationMetrics.numTargetRowsDeleted"),
                ),
            )
            .withColumn(
                "num_updated_rows",
                F.coalesce(
                    F.col("operationMetrics.numUpdatedRows"),
                    F.col("operationMetrics.numTargetRowsUpdated"),
                ),
            )
            .withColumn("rewrite_time_ms", F.col("operationMetrics.executionTimeMs"))
            .withColumn(
                "written_kbytes", F.col("operationMetrics.numOutputBytes") / 1000
            )
            .select(
                "version",
                "timestamp",
                "userName",
                "operation",
                "job",
                "num_inserted_rows",
                "num_deleted_rows",
                "num_updated_rows",
                "rewrite_time_ms",
                "written_kbytes",
                "operationMetrics",
            )
            .agg(
                F.coalesce(F.sum(F.col("written_kbytes")), F.lit(0)).alias("pp_data_written")
            )
            .withColumn('database_name', F.lit(None).cast('string'))
            .withColumn('schema_name', F.lit(None).cast('string'))
            .withColumn('table_name', F.lit(None).cast('string'))
            .withColumn('max_DATETIME', F.lit(None).cast('timestamp'))
            .withColumn('max_integer', F.lit(None).cast('int'))
            .withColumn('max_string', F.lit(None).cast('string'))
            .withColumn('pp_start_dt', F.lit(None).cast('timestamp'))
            .withColumn('pp_data_read', F.lit(None).cast('long'))
            .withColumn('pp_copy_duration', F.lit(None).cast('long'))
            .withColumn('pp_throughput', F.lit(None).cast('decimal(12,4)'))
            .withColumn('exec_details_duration', F.lit(None).cast('long'))
            .withColumn('exec_details_transfer', F.lit(None).cast('long'))
            .drop("job")
        )
        return metrics_df

    def _create_dummy_history(self) -> DataFrame:
        """ Creates a dummy history DataFrame with Null/ Zero values. To be used if there is no access to the DeltaTable history.
        """

        schema = StructType([
            StructField('database_name', StringType(), True),
            StructField('schema_name', StringType(), True),
            StructField('table_name', StringType(), True),
            StructField('max_DATETIME', TimestampType(), True),
            StructField('max_integer', IntegerType(), True),
            StructField('max_string', StringType(), True),
            StructField('pp_start_dt', TimestampType(), True),
            StructField('pp_data_read', LongType(), True),
            StructField('pp_data_written', LongType(), True),
            StructField('pp_copy_duration', LongType(), True),
            StructField('pp_throughput', DecimalType(12, 4), True),
            StructField('exec_details_duration', LongType(), True),
            StructField('exec_details_transfer', LongType(), True),
        ])

        data = [(None, None, None, None, 0, None, None, 0, 0, 0, None, 0, 0)]
        df = self.spark.createDataFrame(data, schema)

        return df

    def prepare_data(self, target_delta: str, start_time: datetime, successful: bool = True):
        """
        Prepares the log data for a given delta table and start time.

        Args:
            target_delta (str): The delta table for which the data is prepared.
            start_time (datetime): The start time of the transform operation.
            successful (bool, optional): Flag indicating whether the data preparation was successful. 
                Defaults to True.

        Returns:
            DataFrame: The prepared data
        """

        if successful and DeltaTable.isDeltaTable(self.spark, target_delta):
            df_with_metrics = self._extract_history_data(target_delta, start_time)
        else:
            df_with_metrics = self._create_dummy_history()

        succ_string = 'Succeeded' if successful else 'Failed'

        df_with_current_data = (
            df_with_metrics
            .withColumn("exec_details_start", F.date_format(F.lit(start_time), "yyyy-MM-dd HH:mm:ss.SSS"))
            .withColumn("exec_details_status", F.lit(succ_string))
        )

        return df_with_current_data

    def write_df(self, df):
        df.write.jdbc(url=self.db_url, table=self.table_name, mode='append')

    @abstractmethod
    def log_metrics(self, target: str, start_time: datetime,  used_filters: dict, successful: bool = True,):
        """ Abstract method for logging metrics to a database table.
          Use this method to add own columns / custom logic to the DataFrame returned by `prepare_data` function.
        """
        pass


class RawToBronzeDeltaTableLogger(WriteDeltaTableLogger):

    def log_metrics(self, target, start_time, used_filters, successful=True):
        if used_filters is None:
            used_filters = {}

        df_with_metrics = self.prepare_data(target, start_time, successful)

        df_with_common_data = (
            df_with_metrics
            .withColumn('processing_type', F.lit('R2B').cast('string'))
            .withColumn('source_name', F.lit(used_filters.get('source_name', None)).cast('string'))
            .withColumn('brand_name', F.lit(used_filters.get('brand_name', None)).cast('string'))
            .withColumn('trigger_name', F.lit("TBD"))
            .withColumn('pipeline_name', F.lit("TBD"))
            .withColumn('pipeline_run_id', F.lit("TBD"))
        )

        self.write_df(df_with_common_data)
