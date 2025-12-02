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
            delta_table_path (str): The path or table name of the Delta table (e.g., "schema.table" or file path).
            start_time (datetime): The start time for filtering the Delta table history.

        Returns:
            DataFrame: A DataFrame with aggregated metrics.
        """
        try:
            # Try to get DeltaTable - first try as table name (for Lakehouse tables), then as path
            delta_table = None
            try:
                # Try as table name first (for Microsoft Fabric Lakehouse tables)
                delta_table = DeltaTable.forName(self.spark, delta_table_path)
            except Exception:
                # If that fails, try as path
                try:
                    delta_table = DeltaTable.forPath(self.spark, delta_table_path)
                except Exception as e:
                    print(f"Warning: Could not access Delta table {delta_table_path}: {str(e)}")
                    return self._create_dummy_history()
            
            # Get history and filter by time and operations
            history_df = delta_table.history()
            
            # Filter by timestamp (use >= to include operations at start_time)
            # Also add a small buffer (1 second before) to catch operations that might have started slightly before
            from datetime import timedelta
            start_time_with_buffer = start_time - timedelta(seconds=1)
            
            metrics_df = (
                history_df
                .filter(F.col("timestamp") >= start_time_with_buffer)
                .filter(F.col("operation").isin(self.operations))
                .withColumn(
                    "num_inserted_rows",
                    F.coalesce(
                        F.col("operationMetrics.numTargetRowsInserted"),
                        F.col("operationMetrics.numOutputRows"),
                        F.lit(0)
                    ).cast("long"),
                )
                .withColumn(
                    "num_deleted_rows",
                    F.coalesce(
                        F.col("operationMetrics.numDeletedRows"),
                        F.col("operationMetrics.numTargetRowsDeleted"),
                        F.lit(0)
                    ).cast("long"),
                )
                .withColumn(
                    "num_updated_rows",
                    F.coalesce(
                        F.col("operationMetrics.numUpdatedRows"),
                        F.col("operationMetrics.numTargetRowsUpdated"),
                        F.lit(0)
                    ).cast("long"),
                )
                .withColumn("rewrite_time_ms", F.coalesce(F.col("operationMetrics.executionTimeMs"), F.lit(0)).cast("long"))
                .withColumn(
                    "written_bytes", F.coalesce(F.col("operationMetrics.numOutputBytes"), F.lit(0)).cast("long")
                )
                .select(
                    "num_inserted_rows",
                    "num_deleted_rows",
                    "num_updated_rows",
                    "rewrite_time_ms",
                    "written_bytes",
                )
            )
            
            # Check if we have any rows
            row_count = metrics_df.count()
            if row_count == 0:
                print(f"Warning: No Delta history found for {delta_table_path} after {start_time}")
                # Try to get the latest history entry to debug
                try:
                    latest_history = history_df.orderBy(F.col("timestamp").desc()).limit(5).collect()
                    if latest_history:
                        print(f"Latest {len(latest_history)} history entries:")
                        for entry in latest_history:
                            op = entry.get('operation', 'N/A')
                            ts = entry.get('timestamp', 'N/A')
                            print(f"  - Operation: {op}, Timestamp: {ts}")
                        latest_time = latest_history[0].get('timestamp', None)
                        if latest_time:
                            print(f"Latest history timestamp: {latest_time}, Start time: {start_time}")
                except Exception as debug_e:
                    print(f"Could not get latest history for debugging: {str(debug_e)}")
                return self._create_dummy_history()
            
            print(f"Found {row_count} Delta history entries for {delta_table_path}")
            
            # Debug: Show what operations we found
            try:
                operations_found = metrics_df.select("num_inserted_rows", "num_deleted_rows", "num_updated_rows").collect()
                if operations_found:
                    for op_row in operations_found:
                        print(f"  Metrics: inserted={op_row['num_inserted_rows']}, updated={op_row['num_updated_rows']}, deleted={op_row['num_deleted_rows']}")
            except Exception as debug_e:
                print(f"Could not show operation metrics: {str(debug_e)}")
            
            # Aggregate the metrics
            aggregated_df = metrics_df.agg(
                F.coalesce(F.sum(F.col("num_inserted_rows")), F.lit(0)).alias("num_inserted_rows"),
                F.coalesce(F.sum(F.col("num_deleted_rows")), F.lit(0)).alias("num_deleted_rows"),
                F.coalesce(F.sum(F.col("num_updated_rows")), F.lit(0)).alias("num_updated_rows"),
                F.coalesce(F.sum(F.col("rewrite_time_ms")), F.lit(0)).alias("duration_ms"),
                F.coalesce(F.sum(F.col("written_bytes")), F.lit(0)).alias("data_written_bytes")
            )
            
            # Add additional columns for compatibility
            result_df = aggregated_df.withColumn('database_name', F.lit(None).cast('string'))\
                .withColumn('schema_name', F.lit(None).cast('string'))\
                .withColumn('table_name', F.lit(None).cast('string'))\
                .withColumn('max_DATETIME', F.lit(None).cast('timestamp'))\
                .withColumn('max_integer', F.lit(None).cast('int'))\
                .withColumn('max_string', F.lit(None).cast('string'))\
                .withColumn('pp_start_dt', F.lit(None).cast('timestamp'))\
                .withColumn('pp_data_read', F.lit(None).cast('long'))\
                .withColumn('pp_data_written', F.col("data_written_bytes") / 1000)\
                .withColumn('pp_copy_duration', F.lit(None).cast('long'))\
                .withColumn('pp_throughput', F.lit(None).cast('decimal(12,4)'))\
                .withColumn('exec_details_duration', F.col("duration_ms"))\
                .withColumn('exec_details_transfer', F.lit(None).cast('long'))
            
            return result_df
            
        except Exception as e:
            print(f"Error extracting Delta history for {delta_table_path}: {str(e)}")
            return self._create_dummy_history()

    def _create_dummy_history(self) -> DataFrame:
        """ Creates a dummy history DataFrame with Null/ Zero values. To be used if there is no access to the DeltaTable history.
        """

        schema = StructType([
            StructField('num_inserted_rows', LongType(), True),
            StructField('num_deleted_rows', LongType(), True),
            StructField('num_updated_rows', LongType(), True),
            StructField('duration_ms', LongType(), True),
            StructField('data_written_bytes', LongType(), True),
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

        data = [(0, 0, 0, 0, 0, None, None, None, None, 0, None, None, 0, 0, 0, None, 0, 0)]
        df = self.spark.createDataFrame(data, schema)

        return df

    def prepare_data(self, target_delta: str, start_time: datetime, successful: bool = True):
        """
        Prepares the log data for a given delta table and start time.

        Args:
            target_delta (str): The delta table name or path for which the data is prepared.
            start_time (datetime): The start time of the transform operation.
            successful (bool, optional): Flag indicating whether the data preparation was successful. 
                Defaults to True.

        Returns:
            DataFrame: The prepared data
        """
        # Check if table exists - try both as table name and as path
        is_delta_table = False
        if successful:
            try:
                # Try checking as table name first (for Lakehouse tables)
                try:
                    self.spark.table(target_delta)
                    is_delta_table = True
                    print(f"Table {target_delta} exists as table name")
                except Exception as table_error:
                    # If that fails, try as path
                    try:
                        is_delta_table = DeltaTable.isDeltaTable(self.spark, target_delta)
                        if is_delta_table:
                            print(f"Table {target_delta} exists as path")
                    except Exception as path_error:
                        print(f"Table {target_delta} not found as table or path: {str(path_error)}")
                        is_delta_table = False
            except Exception as e:
                print(f"Error checking if table exists: {str(e)}")
                is_delta_table = False

        if successful and is_delta_table:
            print(f"Extracting history for {target_delta} from {start_time}")
            df_with_metrics = self._extract_history_data(target_delta, start_time)
        else:
            print(f"Using dummy history for {target_delta} (successful={successful}, is_delta_table={is_delta_table})")
            df_with_metrics = self._create_dummy_history()

        succ_string = 'Succeeded' if successful else 'Failed'
        
        # Calculate duration in milliseconds
        end_time = datetime.now()
        duration_ms = int((end_time - start_time).total_seconds() * 1000)

        df_with_current_data = (
            df_with_metrics
            .withColumn("exec_details_start", F.date_format(F.lit(start_time), "yyyy-MM-dd HH:mm:ss.SSS"))
            .withColumn("exec_details_status", F.lit(succ_string))
            .withColumn("num_inserted_rows", F.coalesce(F.col("num_inserted_rows"), F.lit(0)))
            .withColumn("num_deleted_rows", F.coalesce(F.col("num_deleted_rows"), F.lit(0)))
            .withColumn("num_updated_rows", F.coalesce(F.col("num_updated_rows"), F.lit(0)))
            .withColumn("data_written", F.coalesce(F.col("data_written_bytes"), F.lit(0)))
            .withColumn("duration", F.coalesce(F.col("duration_ms"), F.lit(duration_ms)))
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
            .withColumn('pipeline_run_id', F.lit(used_filters.get('pipeline_run_id', None)).cast('string'))
            .withColumn('pipeline_name', F.lit("R2B").cast('string'))
            .withColumn('trigger_name', F.lit(None).cast('string'))
        )

        self.write_df(df_with_common_data)


class StoredProcedureLogger(WriteDeltaTableLogger):
    """
    Logger that uses the p_LogLoad stored procedure to log metrics.
    This logger calls the stored procedure instead of writing directly to the table.
    """

    def __init__(self, jdbc_url: str, table_name: str = "LogLoad", logging_db_schema: str = "dbo", 
                 procedure_name: str = "p_LogLoad", processing_phase: str = "R2B",
                 pipeline_run_id: Optional[str] = None, timepath: Optional[str] = None):
        """
        Args:
            jdbc_url: URL for the JDBC connection to the Audit database
            table_name: Name of the table (not used for stored procedure, kept for compatibility)
            logging_db_schema: Schema name in Audit warehouse (default: "dbo")
            procedure_name: Name of the stored procedure to call (default: "p_LogLoad")
            processing_phase: Processing phase identifier (default: "R2B")
            pipeline_run_id: Pipeline run ID (if None, will use "TBD")
            timepath: Time path for the processing (optional)
        """
        super().__init__(jdbc_url, table_name, logging_db_schema)
        self.procedure_name = f"{logging_db_schema}.{procedure_name}"
        self.processing_phase = processing_phase
        self.pipeline_run_id = pipeline_run_id or "TBD"
        self.timepath = timepath

    def _parse_table_name(self, target: str) -> tuple:
        """
        Parse target table name to extract schema and table name.
        Expected format: "schema.table" or just "table"
        
        Returns:
            tuple: (schema_name, table_name)
        """
        if '.' in target:
            parts = target.split('.', 1)
            return (parts[0], parts[1])
        return (None, target)

    def _call_stored_procedure(self, row_data: dict):
        """
        Write data directly to the LogLoad table (Spark SQL doesn't support EXEC for stored procedures).
        The table structure matches what the stored procedure expects.
        
        Args:
            row_data: Dictionary with all the parameters for the stored procedure
        """
        # Spark SQL doesn't support EXEC for stored procedures, so we write directly to the table
        # The table structure should match what the stored procedure expects
        self._write_via_dataframe(row_data)
    
    def _write_via_dataframe(self, row_data: dict):
        """
        Fallback method: Write data directly to the table matching stored procedure structure.
        This is used when stored procedure execution is not available.
        """
        from pyspark.sql.types import StructType, StructField, StringType, LongType, TimestampType
        
        schema = StructType([
            StructField('pipeline_run_id', StringType(), True),
            StructField('source_name', StringType(), True),
            StructField('schema_name', StringType(), True),
            StructField('table_name', StringType(), True),
            StructField('processing_phase', StringType(), True),
            StructField('bucket_ids', StringType(), True),
            StructField('timepath', StringType(), True),
            StructField('data_written', LongType(), True),
            StructField('number_copied_rows', LongType(), True),
            StructField('number_inserted_rows', LongType(), True),
            StructField('number_updated_rows', LongType(), True),
            StructField('number_deleted_rows', LongType(), True),
            StructField('duration', LongType(), True),
            StructField('throughput', LongType(), True),
            StructField('last_modified', TimestampType(), True),
            StructField('start_datetime', TimestampType(), True),
        ])
        
        data = [(
            row_data.get('pipeline_run_id'),
            row_data.get('source_name'),
            row_data.get('schema_name'),
            row_data.get('table_name'),
            row_data.get('processing_phase'),
            row_data.get('bucket_ids'),
            row_data.get('timepath'),
            row_data.get('data_written'),
            row_data.get('number_copied_rows'),
            row_data.get('number_inserted_rows'),
            row_data.get('number_updated_rows'),
            row_data.get('number_deleted_rows'),
            row_data.get('duration'),
            row_data.get('throughput'),
            row_data.get('last_modified'),
            row_data.get('start_datetime'),
        )]
        
        df = self.spark.createDataFrame(data, schema)
        df.write.jdbc(url=self.db_url, table=self.table_name, mode='append')

    def log_metrics(self, target: str, start_time: datetime, used_filters: dict, successful: bool = True):
        """
        Log metrics using the stored procedure.
        
        Args:
            target: Target table name (can be "schema.table" or just "table")
            start_time: Start time of the operation
            used_filters: Dictionary with filter values (source_name, etc.)
            successful: Whether the operation was successful
        """
        if used_filters is None:
            used_filters = {}
        
        # Parse schema and table name from target
        schema_name, table_name = self._parse_table_name(target)
        
        # Prepare data to get metrics
        df_with_metrics = self.prepare_data(target, start_time, successful)
        
        # Extract metrics from DataFrame (should be single row)
        row = df_with_metrics.first()
        
        # Calculate throughput (bytes per second, or None if duration is 0)
        duration_ms = row['duration'] if row['duration'] else 0
        data_written = row['data_written'] if row['data_written'] else 0
        throughput = None
        if duration_ms > 0:
            throughput = int((data_written * 1000) / duration_ms)  # bytes per second
        
        # Prepare row data for stored procedure
        row_data = {
            'processing_phase': self.processing_phase,
            'pipeline_run_id': used_filters.get('pipeline_run_id', self.pipeline_run_id),
            'source_name': used_filters.get('source_name', None),
            'schema_name': schema_name,
            'table_name': table_name,
            'bucket_ids': used_filters.get('bucket_ids', None),
            'timepath': used_filters.get('timepath', self.timepath),
            'data_written': data_written,
            'number_copied_rows': None,  # Not available from Delta history
            'number_inserted_rows': row['num_inserted_rows'] if row['num_inserted_rows'] else 0,
            'number_updated_rows': row['num_updated_rows'] if row['num_updated_rows'] else 0,
            'number_deleted_rows': row['num_deleted_rows'] if row['num_deleted_rows'] else 0,
            'duration': duration_ms,
            'throughput': throughput,
            'last_modified': datetime.now(),
            'start_datetime': start_time
        }
        
        # Call stored procedure
        self._call_stored_procedure(row_data)


class LogIssuesLogger:
    """
    Logger that uses the p_LogIssues stored procedure to log errors and issues.
    """

    def __init__(self, jdbc_url: str, logging_db_schema: str = "dbo", 
                 procedure_name: str = "p_LogIssues",
                 pipeline_run_id: Optional[str] = None):
        """
        Args:
            jdbc_url: URL for the JDBC connection to the Audit database
            logging_db_schema: Schema name in Audit warehouse (default: "dbo")
            procedure_name: Name of the stored procedure to call (default: "p_LogIssues")
            pipeline_run_id: Pipeline run ID (if None, will use "TBD")
        """
        self.spark = SparkSession.getActiveSession()
        self.db_url = jdbc_url
        self.procedure_name = f"{logging_db_schema}.{procedure_name}"
        self.pipeline_run_id = pipeline_run_id or "TBD"

    def _parse_table_name(self, target: str) -> tuple:
        """
        Parse target table name to extract schema and table name.
        Expected format: "schema.table" or just "table"
        
        Returns:
            tuple: (schema_name, table_name)
        """
        if '.' in target:
            parts = target.split('.', 1)
            return (parts[0], parts[1])
        return (None, target)

    def _call_stored_procedure(self, row_data: dict):
        """
        Call the stored procedure using Spark SQL.
        
        Args:
            row_data: Dictionary with all the parameters for the stored procedure
        """
        # Helper function to format SQL values
        def format_sql_value(value):
            if value is None:
                return "NULL"
            elif isinstance(value, str):
                # Escape single quotes in strings
                escaped = value.replace("'", "''")
                return f"'{escaped}'"
            elif isinstance(value, datetime):
                # Format for DATETIME2
                return f"CAST('{value.strftime('%Y-%m-%d %H:%M:%S.%f')[:-3]}' AS DATETIME2)"
            else:
                return str(value)
        
        # Build stored procedure call - common parameters for error logging
        # Adjust parameter names based on your actual stored procedure signature
        params = []
        
        # Common error logging parameters
        if 'issue_type' in row_data:
            params.append(f"@issue_type={format_sql_value(row_data['issue_type'])}")
        if 'pipeline_run_id' in row_data:
            params.append(f"@pipeline_run_id={format_sql_value(row_data['pipeline_run_id'])}")
        if 'pipeline_name' in row_data:
            params.append(f"@pipeline_name={format_sql_value(row_data['pipeline_name'])}")
        if 'processing_phase' in row_data:
            params.append(f"@processing_phase={format_sql_value(row_data['processing_phase'])}")
        if 'source_name' in row_data:
            params.append(f"@source_name={format_sql_value(row_data['source_name'])}")
        if 'schema_name' in row_data:
            params.append(f"@schema_name={format_sql_value(row_data['schema_name'])}")
        if 'table_name' in row_data:
            params.append(f"@table_name={format_sql_value(row_data['table_name'])}")
        if 'message' in row_data:
            params.append(f"@message={format_sql_value(row_data['message'])}")
        
        sql = f"EXEC {self.procedure_name} {', '.join(params)}"
        
        try:
            # Try to execute via Spark SQL
            try:
                result = self.spark.sql(sql)
                result.show(truncate=False)
            except Exception as sql_error:
                # If Spark SQL doesn't support EXEC, fall back to direct table write
                print(f"Note: Direct SQL execution not supported for error logging, using alternative method: {str(sql_error)}")
                self._write_via_dataframe(row_data)
        except Exception as e:
            print(f"Error calling stored procedure {self.procedure_name}: {str(e)}")
            print(f"SQL: {sql}")
            # Fallback to direct table write
            try:
                self._write_via_dataframe(row_data)
            except Exception as fallback_error:
                print(f"Error in fallback write: {str(fallback_error)}")
                # Don't raise - we don't want error logging to break the main process
    
    def _write_via_dataframe(self, row_data: dict):
        """
        Fallback method: Write data directly to the LogIssues table.
        This is used when stored procedure execution is not available.
        """
        from pyspark.sql.types import StructType, StructField, StringType, TimestampType
        
        schema = StructType([
            StructField('issue_type', StringType(), True),
            StructField('pipeline_run_id', StringType(), True),
            StructField('pipeline_name', StringType(), True),
            StructField('processing_phase', StringType(), True),
            StructField('source_name', StringType(), True),
            StructField('schema_name', StringType(), True),
            StructField('table_name', StringType(), True),
            StructField('message', StringType(), True),
        ])
        
        data = [(
            'ERROR', # TODO issue_type can handle warnings as well
            row_data.get('pipeline_run_id'),
            row_data.get('pipeline_name'),
            row_data.get('processing_phase'),
            row_data.get('source_name'),
            row_data.get('schema_name'),
            row_data.get('table_name'),
            row_data.get('message'),
        )]
        
        df = self.spark.createDataFrame(data, schema)
        df.write.jdbc(url=self.db_url, table=f"dbo.LogIssues", mode='append')

    def log_error(self, target: str, error: Exception, used_filters: dict = None, 
                  source_name: str = None, pipeline_run_id: str = None):
        """
        Log an error to p_LogIssues stored procedure.
        
        Args:
            target: Target table name (can be "schema.table" or just "table")
            error: Exception object that was raised
            used_filters: Dictionary with filter values (source_name, etc.)
            source_name: Source name (if not in used_filters)
            pipeline_run_id: Pipeline run ID (if not provided, uses default)
        """
        if used_filters is None:
            used_filters = {}
        
        # Parse schema and table name from target
        schema_name, table_name = self._parse_table_name(target)
        
        # Get error message and details
        message = str(error)
        
        # Truncate if too long (SQL Server VARCHAR limits)
        if len(message) > 4000:
            message = message[:3997] + "..."
        
        # Prepare row data for stored procedure
        row_data = {
            'issue_type': 'ERROR', # TODO issue_type can handle warnings as well
            'pipeline_name': 'R2B',
            'processing_phase': 'R2B',
            'pipeline_run_id': pipeline_run_id or used_filters.get('pipeline_run_id', self.pipeline_run_id),
            'source_name': source_name or used_filters.get('source_name', None),
            'schema_name': schema_name,
            'table_name': table_name,
            'message': message
        }
        
        # Call stored procedure (with error handling to not break main process)
        try:
            self._call_stored_procedure(row_data)
        except Exception as log_error:
            print(f"Warning: Failed to log error to p_LogIssues: {str(log_error)}")
            # Don't raise - we don't want error logging to break the main process
