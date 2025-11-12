# Microsoft Fabric notebook source

from typing import Any, Dict, List, Optional, Type
from pyspark.sql.types import Row
from pyspark.sql import functions as F
from pyspark.sql import DataFrame
from pyspark.sql import SparkSession

from bh_dataproc_tools.dynamic_modules import UploadMode


class TableUploader:

    uploaders: List[Type[UploadMode]] = []

    @classmethod
    def add_uploader(cls, uploader: Type[UploadMode]):
        """Add uploader so it can be used during transformation
        """
        cls.uploaders.append(uploader)

    def __init__(self, jdbc_url: str,  spark: SparkSession, config_schema: str) -> None:
        self.jdbc_url = jdbc_url
        self.spark = spark
        self.config_schema = config_schema
        self.uploaders_options: Dict[type[UploadMode], Dict[str, Any]] = {}
        self.transformations_options: Dict[int, Dict[str, Any]] = {}

    def add_uploader_options(self, reader: type[UploadMode], options: Dict[str, Any]) -> None:
        self.uploaders_options[reader] = options

    def add_transformation_options(self, transformation_id: int, options: Dict[str, Any]) -> None:
        self.transformations_options[transformation_id] = options

    def upload_df(self, dataframe: DataFrame, target_name: str, write_mode: str, table_id: int, run_options: Optional[Dict[str, Any]], pk_columns: Optional[str] = None, merge_schema_flag: bool = False) -> None:
        """Upload dataframe to given target.
        This method dynamically decides which `UploadMode` will be used based on `write_mode` argument.
        To register new UploadMode use `add_uploader` function.

        Examples of basic upload modes:
            - increment : append new rows to existing table
            - full : overwrite existing table with new data
            - merge : use SCD2 to merge existing and new data

        Args:
            dataframe (DataFrame): Dataframe which should be uploaded.
            target_name (str) : target table name
            write_mode (str) : How should the data be saved
            table_id (int) : ID of table
            run_options (dict) : Run-specific options for upload

        Raises:
            ValueError: If invalid load type was given in constructor.
        """
        print(f"Uploading dataframe to {target_name} with write_mode {write_mode}")

        if run_options is None:
            run_options = {}

        table_options = self.get_upload_options(table_id)
        
        # Add pk_columns to options if provided (for UpsertUploader)
        if pk_columns:
            table_options['pk_columns'] = pk_columns
        
        # Add merge_schema_flag to options if enabled
        if merge_schema_flag:
            table_options['mergeSchema'] = 'true'
        
        for uploader in self.uploaders:

            if uploader.accepts(write_mode):

                # merge transformation-wide settings, transformation settings from DB, transformation setting from runtime and run options
                merged_options = {** self.uploaders_options.get(uploader, {}),
                                  ** table_options,
                                  ** run_options,
                                  ** self.transformations_options.get(table_id, {})}

                instance = uploader(target_name, merged_options)

                if dataframe.isStreaming:
                    instance.upload_streaming(dataframe)
                else:
                    instance.upload(dataframe)
                print(f"Uploading of table {table_id} finished")
                return

        raise ValueError(f"Invalid load_type: {write_mode}")

    def get_upload_options(self, table_id: int) -> dict[str, str]:
        """
        Returns a dictionary of upload options for the given table ID.

        Args:
            table_id (int): The table ID for which to retrieve the upload options.

        Returns:
            dict[str, str]: A dictionary of upload options, where the keys are option names and the values are option values.
        """
        upload_options_df = self.spark.read.jdbc(
            url=self.jdbc_url, 
            table=f"{self.config_schema}.WriteOptions"
        )

        return {row['option_name']: row['option_value'] 
                for row in upload_options_df.filter(F.col("table_id") == table_id)
                .select(["option_name", "option_value"]).collect()}
