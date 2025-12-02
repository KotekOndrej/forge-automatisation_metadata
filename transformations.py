# Microsoft Fabric notebook source
from datetime import datetime
from typing import Any, Dict, List, Optional

from pyspark.sql import functions as F
from pyspark.sql import DataFrame
from pyspark.sql import SparkSession


from bh_dataproc_tools.feedback_utils import RawToBronzeDeltaTableLogger, WriteDeltaTableLogger, StoredProcedureLogger, LogIssuesLogger
from bh_dataproc_tools.metrics import MetricsHolder, DummyMetricsProvider

from bh_dataproc_tools.dynamic_modules import FormatReader, UploadMode
from bh_dataproc_tools.table_uploader import TableUploader
from bh_dataproc_tools.table_validator import TableValidator
from bh_dataproc_tools.tables_reader import DataSourceEmptyException, TablesReader

# Import in order to load dynamic modules during runtime
import bh_dataproc_tools.basic_readers
import bh_dataproc_tools.basic_uploaders
import bh_dataproc_tools.basic_validators


class Transformer:
    """This class should be used to execute multip transform operations over tables.
        Use as ```Transformer(args).transform_tables()```
    """

    def __init__(self, config_jdbc_url: str, audit_jdbc_url: str, config_schema="R2B", audit_schema="dbo", timepath='', storage_prefix='', merge_schema_flag: bool = False):
        """Constuctor

        Args:
            config_jdbc_url (str): URL of Config warehouse where transformation metadata is stored.
            audit_jdbc_url (str): URL of Audit warehouse where logging information is stored.
            config_schema (str, optional): Name of schema in Config warehouse where metadata is stored. Defaults to "R2B".
            audit_schema (str, optional): Name of schema in Audit warehouse where logging information is stored. Defaults to "dbo".
            timepath (str, optional): Time path suffix for source paths. Defaults to ''.
            storage_prefix (str, optional): Storage prefix for source paths. Defaults to ''.
            merge_schema_flag (bool, optional): If True, enables schema merging when saving to target tables. Defaults to False.

          """
        self.config_jdbc_url = config_jdbc_url
        self.audit_jdbc_url = audit_jdbc_url
        self.config_schema = config_schema
        self.audit_schema = audit_schema
        self.merge_schema_flag = merge_schema_flag

        spark = SparkSession.getActiveSession()

        self.tables_reader = TablesReader(config_jdbc_url, spark, config_schema, timepath, storage_prefix)
        self.table_uploader = TableUploader(config_jdbc_url,  spark, config_schema)
        self.validator = TableValidator(self.config_jdbc_url, config_schema, audit_schema, self.audit_jdbc_url)

        self.writes_logging = False
        self.metrics = DummyMetricsProvider()
        
        # Initialize error logger for p_LogIssues
        self.error_logger = LogIssuesLogger(audit_jdbc_url, audit_schema)

    # Todo maybe move as static method directly to readers
    def add_reader_options(self, reader: type[FormatReader], options: Dict[str, str]) -> 'Transformer':
        """Add a setting for given reader. Applies for all transformations run by this instance.
        The example usage is as such :
        `Transformer(<args>).add_reader_options(StreamReader,StreamReader.create_option_dict(EVENT_HUB_CONNECTION_STRING)).transform_tables()`


        Args:
            reader (type[FormatReader]): Reader to apply setttings to.
            options (Dict[str, str]): Options to apply

        """
        self.tables_reader.add_reader_options(reader, options)
        return self

    def add_tranformation_read_options(self, transformation_id: int, options: Dict[str, str]) -> 'Transformer':
        self.tables_reader.add_transformation_options(transformation_id, options)
        return self

    def add_uploader_options(self, uploader: type[UploadMode], options: Dict[str, str]) -> 'Transformer':
        """Add a setting for given uploader. Applies for all transformations run by this instance.
        The example usage is as such :
          `Transformer(<args>).add_uploader_options(SCD2Uploader,SCD2Uploader.create_option_dict(end_date_col_name="END")).transform_tables()`
        Args:
            uploader (type[UploadMode]): Uploader to apply options to
            options (Dict[str, str]): Options to apply
        """
        self.table_uploader.add_uploader_options(uploader, options)
        return self

    def add_tranformation_upload_options(self, transformation_id: int, options: Dict[str, str]) -> 'Transformer':
        self.table_uploader.add_transformation_options(transformation_id, options)
        return self

    def with_write_logger(self, logger: type[WriteDeltaTableLogger] = RawToBronzeDeltaTableLogger, 
                         table_name: str = "LogLoad", logging_db="dbo",
                         procedure_name: Optional[str] = None,
                         processing_phase: Optional[str] = None,
                         pipeline_run_id: Optional[str] = None,
                         timepath: Optional[str] = None) -> 'Transformer':
        """Turn on logging of inserts/ updates / deletes done to target tables.
        The metrics will be saved to Audit warehouse.

        Args:
            logger (type[WriteDeltaTableLogger]): Class that implements logging of modifications done to tables.
            table_name (str,optional): name of table to save data to. Defaults to "LogLoad".
            logging_db (str, optional): Name of schema in Audit warehouse where logging information is stored. Defaults to "dbo".
            procedure_name (str, optional): Name of stored procedure (only for StoredProcedureLogger). Defaults to None.
            processing_phase (str, optional): Processing phase identifier (only for StoredProcedureLogger). Defaults to None.
            pipeline_run_id (str, optional): Pipeline run ID (only for StoredProcedureLogger). Defaults to None.
            timepath (str, optional): Time path for processing (only for StoredProcedureLogger). Defaults to None.

        Returns:
            Transformer: Class with turned on write logging
        """
        # Check if logger is StoredProcedureLogger and pass additional parameters
        # Use logger name check to be more robust with imports
        if logger.__name__ == 'StoredProcedureLogger' or logger == StoredProcedureLogger:
            # Build kwargs for StoredProcedureLogger
            logger_kwargs = {
                'jdbc_url': self.audit_jdbc_url,
                'table_name': table_name,
                'logging_db_schema': logging_db
            }
            if procedure_name is not None:
                logger_kwargs['procedure_name'] = procedure_name
            if processing_phase is not None:
                logger_kwargs['processing_phase'] = processing_phase
            if pipeline_run_id is not None:
                logger_kwargs['pipeline_run_id'] = pipeline_run_id
            if timepath is not None:
                logger_kwargs['timepath'] = timepath
            
            self.write_logger = logger(**logger_kwargs)
        else:
            # For other loggers, use standard initialization
            self.write_logger = logger(self.audit_jdbc_url, table_name, logging_db)

        self.writes_logging = True
        return self

    def with_metrics(self, connection_string: str, meter_name: str = "framework-metrics") -> 'Transformer':
        """Send metrics about successful and failed transformations to Application Insights. 

        Args:
            connection_string (str): Application Insights connection string
            meter_name (str, optional): Name of the meter. Defaults to "framework-metrics".

        Returns:
            Transformer: Class with metrics sending turned on
        """
        self.metrics = MetricsHolder(connection_string, meter_name=meter_name)
        return self

    def with_error_logger(self, pipeline_run_id: Optional[str] = None) -> 'Transformer':
        """Configure the error logger with pipeline run ID.

        Args:
            pipeline_run_id (str, optional): Pipeline run ID for error logging. Defaults to None (uses "TBD").

        Returns:
            Transformer: Class with configured error logger
        """
        if pipeline_run_id:
            self.error_logger.pipeline_run_id = pipeline_run_id
        return self

    def transform_tables(self, table_filters: Optional[dict[str, Any]] = None, read_options: Optional[dict[str, Any]] = None, upload_options: Optional[dict[str, Any]] = None) -> None:
        """Load, Transform, Validate and upload tables based on operations defined in DB.

        Args:
            table_filters (dict[str, Any], optional): Filters to apply for selecting tables. Defaults to None.
            read_options (dict[str, Any], optional): Options for reading data. Defaults to None.
            upload_options (dict[str, Any], optional): Options for uploading data. Defaults to None.

        """
        print("Loading table definitions from DW_Config")

        spark = SparkSession.getActiveSession()
        
        # Load table definitions with source information
        table_definitions_df = spark.read.jdbc(
            url=self.config_jdbc_url, 
            table=f"{self.config_schema}.TableDefinitions"
        )
        
        source_definitions_df = spark.read.jdbc(
            url=self.config_jdbc_url, 
            table=f"{self.config_schema}.SourceDefinitions"
        )
        
        # Join tables with sources
        tables_with_sources = table_definitions_df.join(
            source_definitions_df,
            table_definitions_df.source_id == source_definitions_df.id,
            "inner"
        )

        if table_filters:
            print(f"Applying filters {table_filters} for selection of tables.")
            for column, value in table_filters.items():
                tables_with_sources = tables_with_sources.filter(F.col(column) == value)

        # FOR EACH TABLE DEFINITION
        selected_tables = tables_with_sources.collect()
        print(f"Tables to process: {[table['table_name'] for table in selected_tables]}.")

        # Track failures to throw exception at the end
        failures = []

        for row in selected_tables:
            table_id = row['id']
            table_name = row['table_name']
            source_name = row['source_name']
            source_short_name = row['short_name']
            format_type = row['format_type']
            write_mode = row['write_mode']
            target_name = row['target_name'] or table_name
            # Get PK columns from TableDefinitions (may be None if not set)
            try:
                pk_columns = row['pk_columns'] if row['pk_columns'] else None
            except (KeyError, AttributeError):
                pk_columns = None
            
            # Construct full table name with schema from short_name
            # Format: schema_name.table_name
            target_table_name = f"{source_short_name}.{target_name}" if source_short_name else target_name

            print(f"Processing table: {table_name} (ID: {table_id})")
            start_time = datetime.now()
            
            try:
                # LOAD
                read_df = self.tables_reader.read_table(table_id, source_name, source_short_name, table_name, format_type, read_options)

                # TRANSFORM
                transformed_df = self.transform(read_df, table_id)
                
                # Make all column names lowercase
                transformed_df = self.lowercase_columns(transformed_df)

                # VALIDATE
                self.validate_df(transformed_df, table_id)

                # UPLOAD
                self.table_uploader.upload_df(transformed_df, target_table_name, write_mode, table_id, upload_options, pk_columns, self.merge_schema_flag)
                
            except DataSourceEmptyException as e:
                print(f"Warning: Source table {e.table_name} is empty, skipping table {table_name}")

            except Exception as e:
                print(f"Error: Failed to process table {table_name}. Exception is {str(e)}")
                self.metrics.up_failed()
                
                # Log error to p_LogIssues with issue_type='ERROR'
                try:
                    log_filters = (table_filters or {}).copy()
                    log_filters['source_name'] = source_name
                    
                    # Use pipeline_run_id from write_logger if available
                    pipeline_run_id = None
                    if self.writes_logging and hasattr(self.write_logger, 'pipeline_run_id'):
                        pipeline_run_id = self.write_logger.pipeline_run_id
                    elif log_filters.get('pipeline_run_id'):
                        pipeline_run_id = log_filters.get('pipeline_run_id')
                    
                    self.error_logger.log_error(
                        target=target_table_name,
                        error=e,
                        used_filters=log_filters,
                        source_name=source_name,
                        pipeline_run_id=pipeline_run_id
                    )
                except Exception as log_error:
                    print(f"Warning: Failed to log error to p_LogIssues: {str(log_error)}")

                if self.writes_logging:
                    # Pass full table name (with schema) and include source_name in filters
                    log_filters = (table_filters or {}).copy()
                    log_filters['source_name'] = source_name
                    self.write_logger.log_metrics(target_table_name, start_time, log_filters, successful=False)
                
                # Collect failure information
                failures.append({
                    'table_name': table_name,
                    'target_table_name': target_table_name,
                    'source_name': source_name,
                    'error': e
                })
                continue

            self.metrics.up_successfull()
            print(f"Finished processing table: {table_name}")

            if self.writes_logging:
                # Pass full table name (with schema) and include source_name in filters
                log_filters = (table_filters or {}).copy()
                log_filters['source_name'] = source_name
                self.write_logger.log_metrics(target_table_name, start_time, log_filters)

        print("Processing completed")
        self.metrics.flush()  # send metrics
        
        # Throw exception at the end if there were any failures
        if failures:
            error_summary = "\n".join([
                f"  - {f['table_name']} ({f['target_table_name']}): {str(f['error'])}"
                for f in failures
            ])
            raise Exception(
                f"Processing completed with {len(failures)} failure(s):\n{error_summary}"
            )

    def transform(self, df, table_id):
        """Transform dataframe based on column definitions for the given table.

        Args:
            df (DataFrame): Input dataframe
            table_id (int): Table ID to get column transformations for

        Returns:
            DataFrame: Transformed dataframe
        """
        transform_operations = self.get_transform_ops(table_id)
        return TableTransformer(df, transform_operations).transform()

    def lowercase_columns(self, dataframe: DataFrame) -> DataFrame:
        """Convert all column names to lowercase.
        
        Args:
            dataframe (DataFrame): Input dataframe
            
        Returns:
            DataFrame: DataFrame with lowercase column names
        """
        # Select all columns with lowercase aliases
        select_exprs = [F.col(col).alias(col.lower()) for col in dataframe.columns]
        return dataframe.select(*select_exprs)
    
    def validate_df(self, dataframe: DataFrame, table_id):
        self.validator.validate_table(dataframe, table_id)

    def get_transform_ops(self, table_id: int) -> List[Dict[str, str]]:
        """Get transformation operations for a specific table from ColumnDefinitions.

        Args:
            table_id (int): Table ID

        Returns:
            List[Dict[str, str]]: List of transformation operations
        """
        spark = SparkSession.getActiveSession()
        
        # Load column definitions for the table
        column_definitions_df = spark.read.jdbc(
            url=self.config_jdbc_url, 
            table=f"{self.config_schema}.ColumnDefinitions"
        )
        
        # Filter for the specific table
        table_columns = column_definitions_df.filter(F.col("table_id") == table_id).collect()
        
        return self.return_list_of_cols(table_columns)

    def return_list_of_cols(self, dic_cols: List[Dict[str, str]]) -> List[Dict[str, str]]:
        """Extract information about transformations from column definitions.

        Args:
            dic_cols (List[Dict[str, str]]): Column definitions from database

        Returns:
            List[Dict[str, str]]: Transform operations
        """
        def wrap(col_name):
            return '`' + col_name + '`'

        return [
            {
                # Use new_col_name if specified, otherwise use col_name
                'new_col_name': row['new_col_name'] if row['new_col_name'] else row['col_name'],
                'new_type': row['col_type'],
                # Use transformation if specified, otherwise just copy the column
                'expression': wrap(row['col_name']) if not row['col_transform'] else row['col_transform']
            }
            for row in dic_cols
        ]


class TableTransformer:
    """Class responsible for transformina a single dataframe and uploading it.

    Use as ```TableTransformer(args).transform()```

    """

    def __init__(self, df: DataFrame, transform_operations: List[Dict[str, str]]):
        """Constructor

        Args:
            df (DataFrame): Dataframe to be transformed
            transform_operations (List[Dict[str, str]]): List describing transformations over columns. See ```Transformer.return_list_of_cols``` for details
            target_path (str): Path where transformed table should be uploaded to. 
            target_table_name (str): Name of the transformed table.
        """

        self.df = df

        self.transform_operations = transform_operations

    def transform(self) -> DataFrame:
        """Execute transformations over table."""

        transformed_df = self.df.select(*[
            F.expr(col['expression']).astype(col['new_type']).alias(col['new_col_name'])
            if col['new_type'] else
            F.expr(col['expression']).alias(col['new_col_name'])
            for col in self.transform_operations
        ])
        # transformed_df._jdf.queryExecution().debug().codegen()
        return transformed_df
