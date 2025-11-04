# Microsoft Fabric notebook source

from typing import Any, Dict, List, Optional, Type
from pyspark.sql.types import Row
from pyspark.sql import functions as F
from pyspark.sql import DataFrame
from pyspark.sql import SparkSession

from bh_dataproc_tools.dynamic_modules import FormatReader


class TablesReader():
    readers: List[Type[FormatReader]] = []

    @classmethod
    def add_reader(cls, reader: Type[FormatReader]) -> None:
        cls.readers.append(reader)

    def __init__(self, jdbc_url: str, spark: SparkSession, config_schema: str, timepath: str, storage_prefix: str) -> None:
        self.jdbc_url = jdbc_url
        self.spark = spark
        self.config_schema = config_schema
        self.timepath = timepath
        self.storage_prefix = storage_prefix

        self.readers_options: Dict[type[FormatReader], Dict[str, Any]] = {}
        self.transformations_options: Dict[int, Dict[str, Any]] = {}

    def add_reader_options(self, reader: type[FormatReader], options: Dict[str, Any]):
        self.readers_options[reader] = options

    def add_transformation_options(self, transformation_id: int, options: Dict[str, Any]):
        self.transformations_options[transformation_id] = options

    def read_table(self, table_id: int, source_name: str, source_short_name: str, table_name: str, source_format: str, run_options: Optional[Dict[str, Any]] = None) -> DataFrame:
        """
        Reads a table from a specified source using the appropriate reader based on the source format.

        Args:
            table_id (int): The ID of the table.
            table_name (str): The table name for the table.
            source_format (str): The format of the source data.
            run_options (Optional[Dict[str, Any]]): Additional run-specific options for reading the table.

        Returns:
            DataFrame: The DataFrame containing the read table.

        Raises:
            ValueError: If the source type is invalid for the table name.

        """
        if run_options is None:
            run_options = {}

        print(f"Reading table {table_name} from source {source_name} with format {source_format}")

        table_options = self.get_read_options(table_id)

        for reader in self.readers:
            if reader.accepts(source_format):
                print(f"Trying to load table {table_name} with reader {reader.__name__}")

                # merge transformation-wide settings, transformation settings from DB, transformation setting from runtime and run options
                merged_options = {**self.readers_options.get(reader, {}),
                                  **table_options,
                                  **run_options,
                                  **self.transformations_options.get(table_id, {})}
                timepath = f'{self.storage_prefix}{source_short_name}/{table_name}{self.timepath}'
                read_df = reader(merged_options).read(timepath, self.spark)

                if not read_df.isStreaming and read_df.isEmpty():
                    print(f"Warning: Read empty table {table_name} for table ID {table_id}")
                    raise DataSourceEmptyException(source_name+':'+table_name)

                return read_df

        raise ValueError(f'Invalid source type: {source_format} for table ID {table_id}')

    def get_read_options(self, table_id: int):
        """Get read options for a specific table from ReadOptions table.

        Args:
            table_id (int): Table ID

        Returns:
            dict: Dictionary of read options
        """
        read_options_df = self.spark.read.jdbc(
            url=self.jdbc_url, 
            table=f"{self.config_schema}.ReadOptions"
        )

        return {row['option_name']: row['option_value'] 
                for row in read_options_df.filter(F.col("source_id") == table_id)
                .select(["option_name", "option_value"]).collect()}


class DataSourceEmptyException(Exception):
    def __init__(self, table_name, *args: object) -> None:
        super().__init__(*args)
        self.table_name = table_name
