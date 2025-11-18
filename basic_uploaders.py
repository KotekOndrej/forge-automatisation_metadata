# Microsoft Fabric notebook source
from datetime import datetime
from functools import partialmethod
from typing import Any, Callable, Dict, Optional

from delta import DeltaTable
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql import SparkSession

from bh_dataproc_tools.dynamic_modules import UploadMode
from bh_dataproc_tools.table_uploader import TableUploader
from bh_dataproc_tools.utils import add_date_partition_columns


class SCD2Uploader(UploadMode):
    """Class responsible for uploading data and merging them with existing in SCD2 dimension.
    """
    update_table_name = "updates"

    def __init__(self, target_path: str,  options: dict[str, Any]) -> None:
        """Constructor

        Args:
            target_path (str): Path where transformed table should be uploaded to. 
            table_load_options (Dict): Specific load options.
        """
        super().__init__(target_path, options)

        self.start_date_func = self._get_or_default('start_date_func')

        self.start_date_col_name = self._get_or_default('start_date_col_name')
        self.end_date_col_name = self._get_or_default('end_date_col_name')

        self.end_date = F.lit(self._get_or_default('end_date')).cast("timestamp")

        if self._get_or_default('end_date') is None:
            self.sql_end_date_equal = 'IS NULL'
        else:
            # self.sql_end_date_equal = f"= {self.update_table_name}.{self.end_date_col_name}"
            self.sql_end_date_equal = f"= '{self._get_or_default('end_date')}'"

        self.merge_id = self._get_or_default('merge_id')

        self.pk_columns = options.get('pk_columns')
        
        self.merge_keys = [key.strip() for key in self.pk_columns.split(',')]


    def upload(self, dataframe: DataFrame):
        """Merge table to existing table using SCD2.
            A new table is created, if no table with given name exists on given path.

        Args:
            updates (DataFrame): data to be merged

        """
        pivot = F.lit(self.start_date_func()).cast("timestamp")
        spark = SparkSession.getActiveSession()

        # Try to check if table exists using DeltaTable (for path-based checks)
        # For Lakehouse tables, we'll use saveAsTable instead
        
            # If path check fails (e.g., Lakehouse table), try checking as table
        try:
            spark.table(self.sink_path)
            is_delta_table = True
        except Exception:
            is_delta_table = False
        
        if not is_delta_table:  # create table if none exists
            print("is not delta table")
            write_opts = self._get_write_options()
            writer = dataframe \
                .withColumn(self.start_date_col_name, pivot)\
                .withColumn(self.end_date_col_name, self.end_date)\
                .write.mode("overwrite").format("delta")
            for key, value in write_opts.items():
                writer = writer.option(key, value)
            writer.saveAsTable(self.sink_path)
            return

        # Try to get DeltaTable from path first, fallback to table name
        try:
            saved_table = DeltaTable.forPath(spark, self.sink_path)
        except Exception:
            # If path-based DeltaTable fails, try table-based
            saved_table = DeltaTable.forName(spark, self.sink_path)

        id_column = self.merge_id


        merge_conditions = []
        for key in self.merge_keys:
            merge_conditions.append(f"saved.{key} = {self.update_table_name}.{key}")
        merge_condition = " AND ".join(merge_conditions)

        print(self.pk_columns)
        print(merge_condition)

        temp_df = dataframe.withColumn(self.end_date_col_name, self.end_date)

        # update the last value - update only when some value is actually different - there is something to update
        print(f"Merge condition1: {merge_condition} AND saved.{self.end_date_col_name} {self.sql_end_date_equal}")
        (saved_table.alias('saved')
         .merge(
            temp_df.alias(self.update_table_name),
            f'{merge_condition} AND saved.{self.end_date_col_name} {self.sql_end_date_equal}')
         .whenMatchedUpdate(set={
             self.end_date_col_name: pivot
         },
            condition=self.create_any_different_condition(dataframe)
        ).execute())

        # insert new value
        print(f"Merge condition2: {merge_condition} AND {self.create_all_equal_condition(dataframe)}")
        (saved_table.alias('saved')
         .merge(
            dataframe.alias(self.update_table_name),
            f'{merge_condition} AND {self.create_all_equal_condition(dataframe)}')
         .whenNotMatchedInsert(
            values=self.__create_merge_insert_row(dataframe, pivot))
         .execute())

    def upload_streaming(self, dataframe: DataFrame):
        def upload_wrapper(df, _):
            self.upload(df)

        dataframe.writeStream.option(
            "checkpointLocation", f"{self.sink_path}/_checkpoint").foreachBatch(upload_wrapper).start()  # TODO - add trigger

    def __create_merge_insert_row(self, updates: DataFrame, pivot) -> dict:
        """Creates description of how row should be inserted to table as SCD2.

        Args:
            updates (DataFrame): Dataframe with updated data
        Returns:
            dict: dict describing mapping of columns.
        """

        matching: Dict[str, Any] = dict([(col, f"{self.update_table_name}.{col}") for col in updates.columns])

        matching[self.start_date_col_name] = pivot
        matching[self.end_date_col_name] = self.end_date

        return matching

    def __create_condition_string(self, logical_operator: str, equality: str, df: DataFrame, ) -> str:
        """Generate SQL string that checks that all / any pairs of columns are/ are not equal.
        """
        s = ""

        first = True

        for col_name in df.columns:
            if col_name in [self.start_date_col_name, self.end_date_col_name]:
                continue

            if first:
                join = ""
                first = False
            else:
                join = f" {logical_operator} "

            s += join + f"saved.{col_name} {equality} {self.update_table_name}.{col_name}"

        return s

    # create SQL condition that all value pairs must equal (except start and end cols)
    create_all_equal_condition = partialmethod(__create_condition_string, "AND", "=")
    create_any_different_condition = partialmethod(__create_condition_string, "OR", "!=")  # as above, except at least one pair must not be equal

    @staticmethod
    def create_option_dict(start_date_func: Callable[[], datetime] = datetime.now,
                           end_date: Optional[datetime] = '2999-12-31', start_date_col_name: str = "valid_from", end_date_col_name: str = "valid_to", merge_id: str = "id") -> Dict[str, Any]:
        """Generate option dictionary with default values (unless passed as argument) that are shared across all transformations.

        Args:
            start_date_func (Callable[[],datetime], optional): Only applies to SCD2 merge mode. 
            Function that returns date in which new data / updates were created. Defaults to datetime.now.
            end_date (datetime, optional): Only applies to SCD2 merge mode. Current records will have this value as their end_date. Defaults to None.
            start_date_col_name (str, optional): Only applies to SCD2 merge mode. Name of column which holds the active from value. Defaults to "Start_Date".
            end_date_col_name (str, optional): Only applies to SCD2 merge mode. Name of column which holds the active to value. Defaults to "End_Date".
            merge_id (str, optional): Only applies to SCD2 merge mode. Name of column on which equality of rows will be checked. Defaults to "id".

        Returns:
            Dict[str,str]: Option dict
        """

        return {
            'start_date_func': start_date_func,
            'end_date': end_date,
            'start_date_col_name': start_date_col_name,
            'end_date_col_name': end_date_col_name,
            'merge_id': merge_id
        }

    @classmethod
    def _default_options_dict(cls) -> Dict[str, Any]:
        return cls.create_option_dict()

    @staticmethod
    def _module_name():
        return "merge"


class IncrementUploader(UploadMode):
    @staticmethod
    def _module_name() -> str:
        return "increment"

    def upload(self, dataframe: DataFrame):
        spark = SparkSession.getActiveSession()
        
        # Detect OneLake paths (Microsoft Fabric)
        is_onelake = "onelake.dfs.fabric.microsoft.com" in self.sink_path.lower() or "abfss://" in self.sink_path.lower()
        
        # For OneLake, Delta table existence checks often fail, so we need special handling
        if is_onelake:
            # For OneLake, try append first, but if it fails, use overwrite
            # This handles both new and existing tables without requiring delta log checks
            write_opts = self._get_write_options()
            try:
                writer = dataframe.write.mode("append").format('delta')
                for key, value in write_opts.items():
                    writer = writer.option(key, value)
                writer.saveAsTable(self.sink_path)
                print("Successfully appended to existing Delta table")
            except Exception as append_error:
                # Append failed - likely table doesn't exist or delta log issue
                # Use overwrite to create/replace the table
                error_msg = str(append_error)
                if "Bad Request" in error_msg or "_delta_log" in error_msg or "400" in error_msg or "Table or view not found" in error_msg:
                    print(f"Warning: Append failed (likely new table or OneLake issue): {error_msg[:200]}")
                    print("Creating table using overwrite mode...")
                    try:
                        writer = dataframe.write.mode("overwrite").option("overwriteSchema", "true").format('delta')
                        for key, value in write_opts.items():
                            writer = writer.option(key, value)
                        writer.saveAsTable(self.sink_path)
                        print("Successfully created table using overwrite mode")
                    except Exception as overwrite_error:
                        # If overwrite also fails, it might be a permissions or path issue
                        overwrite_error_msg = str(overwrite_error)
                        print(f"Error: Both append and overwrite failed.")
                        print(f"Append error: {error_msg[:200]}")
                        print(f"Overwrite error: {overwrite_error_msg[:200]}")
                        print(f"Table: {self.sink_path}")
                        print("This might indicate a permissions issue, invalid table name, or OneLake configuration problem.")
                        raise
                else:
                    # Re-raise if it's a different error (not delta log related)
                    raise
        else:
            # For non-OneLake paths, use standard Delta Lake behavior
            try:
                # Check if Delta table exists
                try:
                    is_delta_table = DeltaTable.isDeltaTable(spark, self.sink_path)
                except Exception:
                    # If check fails, assume table doesn't exist
                    is_delta_table = False
                
                write_opts = self._get_write_options()
                if is_delta_table:
                    # Table exists, append
                    writer = dataframe.write.mode("append").format('delta')
                    for key, value in write_opts.items():
                        writer = writer.option(key, value)
                    writer.saveAsTable(self.sink_path)
                else:
                    # Table doesn't exist, create it
                    writer = dataframe.write.mode("overwrite").format('delta')
                    for key, value in write_opts.items():
                        writer = writer.option(key, value)
                    writer.saveAsTable(self.sink_path)
            except Exception as e:
                # If save fails, try overwrite as fallback
                error_msg = str(e)
                print(f"Warning: Save operation failed: {error_msg[:200]}")
                print("Retrying with overwrite mode...")
                write_opts = self._get_write_options()
                writer = dataframe.write.mode("overwrite").option("overwriteSchema", "true").format('delta')
                for key, value in write_opts.items():
                    writer = writer.option(key, value)
                writer.saveAsTable(self.sink_path)

    def upload_streaming(self, dataframe: DataFrame):
        dataframe.writeStream.format("delta").outputMode("append")\
            .option("checkpointLocation", f"{self.sink_path}/_checkpoint").start(self.sink_path)


class FullUploader(UploadMode):
    @staticmethod
    def _module_name() -> str:
        return "full"

    def upload(self, dataframe: DataFrame):
        write_opts = self._get_write_options()
        writer = dataframe.write.mode("overwrite").option("overwriteSchema", "True").format('delta')
        for key, value in write_opts.items():
            writer = writer.option(key, value)
        writer.saveAsTable(self.sink_path)

    def upload_streaming(self, dataframe: DataFrame):
        dataframe.writeStream.format("delta").outputMode("complete")\
            .option("checkpointLocation", f"{self.sink_path}/_checkpoint").start(self.sink_path)


class DebugUploader(UploadMode):
    @staticmethod
    def _module_name() -> str:
        return "debug"

    def upload(self, dataframe: DataFrame):
        dataframe.show(n=100)

    def upload_streaming(self, dataframe: DataFrame):
        dataframe.writeStream \
            .format("memory") \
            .trigger(processingTime="1 second") \
            .queryName(f"{self.sink_path}") \
            .outputMode("append") \
            .start()
# %sql select * from <sink_path>


class StreamPartitionUploader(UploadMode):
    """
    Uploads data to a delta table partitioned by time.
    The partition columns are added to the dataframe before upload.

    The format of files generated by partition is as following : `year=yyyy/month=yyyymm/date=yyyymmdd/time=yyyymmddhhss/sth.pq`

    """
    # TODO - add vacuum

    def __init__(self, target_path: str,  options) -> None:
        super().__init__(target_path,  options)

        self.date_trunc = self._get_or_default('date_trunc')
        self.trigger = self._get_or_default('trigger')

    @classmethod
    def _default_options_dict(cls) -> Dict[str, Any]:
        return cls.create_option_dict()

    @staticmethod
    def create_option_dict(date_trunc: str = 'minute', trigger: str = '1 second') -> Dict[str, Any]:
        """Generate option dictionary with default values (unless passed as argument) that are shared across all transformations.

        Args:
            date_trunc (str, optional): On which time unit the time column should be truncated. Defaults to 'minute'.
            trigger (str, optional): Trigger interval. Defaults to '1 second'.

        Returns:
            Dict[str,str]: Option dict
        """

        return {
            'date_trunc': date_trunc,
            'trigger': trigger
        }

    @staticmethod
    def _module_name() -> str: return "stream-date-partition"

    def upload(self, dataframe: DataFrame):
        raise NotImplementedError("Straming partition uploader supports streaming only")

    def upload_streaming(self, dataframe: DataFrame):

        def process_batch(df: DataFrame, batch_id: int) -> None:

            print(f"Running 'process_batch' for epoch id {batch_id}")

            df_with_col = add_date_partition_columns(df, self.date_trunc)

            write_opts = self._get_write_options()
            writer = df_with_col.write.partitionBy("year", "month", "date", "time").mode('append').format('delta')
            for key, value in write_opts.items():
                writer = writer.option(key, value)
            writer.saveAsTable(self.sink_path)

        spark = SparkSession.getActiveSession()

        # The structure of partitions is as such - year=yyyy/month=yyyymm/date=yyyymmdd/time=yyyymmddhhss/sth.pq
        df_with_time = add_date_partition_columns(dataframe, self.date_trunc)
        DeltaTable.createIfNotExists(spark)\
            .location(self.sink_path)\
            .addColumns(df_with_time.schema)\
            .partitionedBy("year", "month", "date", "time").execute()

        dataframe \
            .writeStream \
            .trigger(processingTime="1 second") \
            .option("checkpointLocation", f"{self.sink_path}/_checkpoint")\
            .foreachBatch(process_batch) \
            .start()


class BrandDatePartitionUploader(UploadMode):
    """
    Uploads data to a delta table partitioned by brand and time.
    The partition columns are added to the dataframe before upload.


    The format of files generated by partition is as following : `brand=xxxxx/year=yyyy/month=yyyymm/date=yyyymmdd/time=yyyymmddhhss/sth.pq`

    """

    def __init__(self, target_path: str,  options) -> None:
        super().__init__(target_path,  options)

        self.date_trunc = self._get_or_default('date_trunc')
        self.date_column_name = self._get_or_default('date_column_name')

        self.write_mode = 'overwrite' if self._get_or_default('write_mode') == 'full' else 'append'

        self.brand_name = options['brand_name']

    @classmethod
    def _default_options_dict(cls) -> Dict[str, Any]:
        return cls.create_option_dict()

    @staticmethod
    def create_option_dict(date_trunc: str = 'minute', date_column_name: Optional[str] = None, write_mode='increment') -> Dict[str, Any]:
        """Generate option dictionary with default values (unless passed as argument) that are shared across all transformations.

        Args:
            date_trunc (str, optional): On which time unit the time column should be truncated. Defaults to 'minute'.
            date_column_name (str, optional): Trigger interval. Defaults to '1 second'.
            write_mode (str, optional): Write mode. Values can be `full` or `increment` Defaults to 'increment'.

        Returns:
            Dict[str,str]: Option dict
        """

        return {
            'date_trunc': date_trunc,
            'date_column_name': date_column_name,
            'write_mode': write_mode
        }

    @staticmethod
    def _module_name() -> str: return "brand-date-partition"

    def upload(self, dataframe: DataFrame):

        # The structure of partitions is as such - year=yyyy/month=yyyymm/date=yyyymmdd/time=yyyymmddhhss/sth.pq
        df_with_time = add_date_partition_columns(dataframe, self.date_trunc, self.date_column_name)

        if not 'brand' in df_with_time.columns:
            df_with_partition_data = df_with_time.withColumn('brand', F.lit(self.brand_name))

        else:
            self.logger.info("Column 'brand' already exists in dataframe, not adding it")

        write_opts = self._get_write_options()
        writer = df_with_partition_data.write.partitionBy("brand", "year", "month", "date", "time")\
            .format('delta').mode(self.write_mode)
        for key, value in write_opts.items():
            writer = writer.option(key, value)
        writer.saveAsTable(self.sink_path)

    def upload_streaming(self, dataframe: DataFrame):
        raise NotImplementedError("BrandDatePartitionUploader not yet supported for streaming")


class PartitionRewriteUploader(UploadMode):
    """
    Upload data to a delta table partitioned by given columns. 
    The new data will OVERWRITE existing data in partitions they are being written to.
    Use this mode with caution, as it can lead to data loss.

    It is also possible to add a column with some constant value on which the data will be partitioned.
    """

    def __init__(self, target_path: str,  options: dict[str, Any]) -> None:
        super().__init__(target_path, options)

        self.added_partition_col_name = options.get('added_partition_col_name', None)
        self.added_partition_col_value = options.get('added_partition_value', None)

        # Either set an existing partition columns, or add a new partition col with set value.

        if not any([self.added_partition_col_name, self.added_partition_col_value]):  # new col name and val not set, use existing cols
            self.partition_columns = options['partition_columns'].split(",") if 'partition_columns' in options else None

            if self.partition_columns is None:
                raise ValueError("Set either partition columns, or add a new partition col when using Rewrite uploader")
            return

        elif all([self.added_partition_col_name, self.added_partition_col_value]):  # both new col name and val both set
            self.partition_columns = [self.added_partition_col_name]
            return
        else:  # one of them is not set
            raise ValueError("Set both column name and value when adding new partition column")

    @staticmethod
    def _module_name() -> str:
        return "PartitionRewrite"

    def upload_streaming(self, dataframe: DataFrame):
        raise NotImplementedError("PartitionRewrite not yet supported for streaming")

    def upload(self, dataframe: DataFrame):

        if self.added_partition_col_name:  # add a new partition col
            dataframe = dataframe.withColumn(self.added_partition_col_name, F.lit(self.added_partition_col_value))

        write_opts = self._get_write_options()
        writer = dataframe.write\
            .mode('overwrite')\
            .option("partitionOverwriteMode", "dynamic")\
            .partitionBy(*self.partition_columns)\
            .format('delta')
        for key, value in write_opts.items():
            writer = writer.option(key, value)
        writer.saveAsTable(self.sink_path)


class UpsertUploader(UploadMode):
    """Class responsible for upserting data into existing tables.
    
    This uploader performs upsert operations based on configurable merge key columns.
    It can be used for any data structure, not just SCD2 tables.
    """
    update_table_name = "updates"

    def __init__(self, target_path: str, options: dict[str, Any]) -> None:
        """Constructor

        Args:
            target_path (str): Path where transformed table should be uploaded to. 
            options (Dict): Specific load options.
        """
        super().__init__(target_path, options)

        # Get merge key columns from pk_columns (from TableDefinitions) or fallback to merge_keys (from WriteOptions)
        pk_columns = options.get('pk_columns')
        merge_keys = options.get('merge_keys')
        
        # Prefer pk_columns from TableDefinitions, fallback to merge_keys from WriteOptions
        merge_keys_str = pk_columns if pk_columns else merge_keys
        
        if merge_keys_str:
            # If it's a string, split by comma to get list of columns
            self.merge_keys = [key.strip() for key in merge_keys_str.split(',')]
        else:
            # Default to 'id' if neither is provided
            self.merge_keys = ['id']

    def upload(self, dataframe: DataFrame):
        """Upsert data into existing table using configured merge key columns.
        If no table exists, creates a new one with the provided data.

        Args:
            dataframe (DataFrame): data to be upserted
        """
        spark = SparkSession.getActiveSession()

        # Try to check if table exists
        try:
            is_delta_table = DeltaTable.isDeltaTable(spark, self.sink_path)
        except Exception:
            # If path check fails, try checking as table
            try:
                spark.table(self.sink_path)
                is_delta_table = True
            except Exception:
                is_delta_table = False
        
        if not is_delta_table:  # create table if none exists
            write_opts = self._get_write_options()
            writer = dataframe.write.mode("overwrite").format("delta")
            for key, value in write_opts.items():
                writer = writer.option(key, value)
            writer.saveAsTable(self.sink_path)
            return

        # Try to get DeltaTable from path first, fallback to table name
        try:
            saved_table = DeltaTable.forPath(spark, self.sink_path)
        except Exception:
            # If path-based DeltaTable fails, try table-based
            saved_table = DeltaTable.forName(spark, self.sink_path)

        # Create merge condition using all configured merge key columns
        merge_conditions = []
        for key in self.merge_keys:
            merge_conditions.append(f"saved.{key} = {self.update_table_name}.{key}")
        merge_condition = " AND ".join(merge_conditions)

        # Create update set for all columns except the merge keys
        update_set = {}
        for col in dataframe.columns:
            if col not in self.merge_keys:
                update_set[col] = f"{self.update_table_name}.{col}"

        # Create insert values mapping
        insert_values = {}
        for col in dataframe.columns:
            insert_values[col] = f"{self.update_table_name}.{col}"

        # Perform upsert operation
        (saved_table.alias('saved')
         .merge(
            dataframe.alias(self.update_table_name),
            merge_condition)
         .whenMatchedUpdate(set=update_set)
         .whenNotMatchedInsert(values=insert_values)
         .execute())

    def upload_streaming(self, dataframe: DataFrame):
        def upload_wrapper(df, _):
            self.upload(df)

        dataframe.writeStream.option(
            "checkpointLocation", f"{self.sink_path}/_checkpoint").foreachBatch(upload_wrapper).start()

    @staticmethod
    def create_option_dict(pk_columns: str = "id", merge_keys: str = "id") -> Dict[str, Any]:
        """Generate option dictionary with default values for UpsertUploader.

        Args:
            pk_columns (str, optional): Comma-separated list of PK column names from TableDefinitions. 
                                       Defaults to "id". Preferred over merge_keys.
            merge_keys (str, optional): Comma-separated list of column names from WriteOptions (legacy).
                                      Defaults to "id". Used as fallback if pk_columns not provided.

        Returns:
            Dict[str, Any]: Option dict
        """
        return {
            'pk_columns': pk_columns,
            'merge_keys': merge_keys
        }

    @classmethod
    def _default_options_dict(cls) -> Dict[str, Any]:
        return cls.create_option_dict()

    @staticmethod
    def _module_name():
        return "upsert"


TableUploader.add_uploader(SCD2Uploader)
TableUploader.add_uploader(IncrementUploader)
TableUploader.add_uploader(FullUploader)
TableUploader.add_uploader(DebugUploader)
TableUploader.add_uploader(StreamPartitionUploader)
TableUploader.add_uploader(PartitionRewriteUploader)
TableUploader.add_uploader(BrandDatePartitionUploader)
TableUploader.add_uploader(UpsertUploader)
