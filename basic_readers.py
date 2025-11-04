# Microsoft Fabric notebook source
import re
from pathlib import Path
from functools import partial, reduce
import json
from typing import Any, Dict, List

import pyspark.sql.types as T
import pyspark.sql.functions as F
from pyspark.sql import DataFrame, SparkSession
from pyspark.context import SparkContext as sc

from bh_dataproc_tools.tables_reader import TablesReader
from bh_dataproc_tools.dynamic_modules import FormatReader


class CSVReader(FormatReader):

    def __init__(self, options: Dict[str, Any]) -> None:
        super().__init__(options)
        self.header = self._get_or_default('header')
        self.infer_schema = self._get_or_default('infer_schema')
        self.delimiter = self._get_or_default('delimiter')

    @staticmethod
    def _module_name():
        return 'csv'

    def read(self, source_path,  spark) -> DataFrame:

        filetype = '' if source_path.endswith('.csv') else '.csv'

        return spark.read.option('header', self.header)\
                    .option('inferSchema', self.infer_schema).option('delimiter', self.delimiter).csv(f'{source_path}{filetype}')

    @staticmethod
    def create_option_dict(delimiter: str = ',', infer_schema: str = 'true', header: str = 'true') -> Dict[str, str]:
        """Generate option dictionary with default values (unless passed as argument) that are shared across all transformations.

        Args:
            delimiter (str, optional): Only applies to CSV table format. Defaults to ','.
            infer_schema (str, optional): Only applies to CSV table format. Defaults to 'true'.
            header (str, optional): Only applies to CSV table format. Defaults to 'true'.

        Returns:
            Dict[str,str]: _description_
        """

        return {
            'delimiter': delimiter,
            'infer_schema': infer_schema,
            'header': header
        }

    @classmethod
    def _default_options_dict(cls) -> Dict[str, Any]:
        return cls.create_option_dict()


class JSONReader(FormatReader):

    @staticmethod
    def _module_name():
        return 'json'

    def read(self, source_path, spark) -> DataFrame:
        filetype = '' if source_path.endswith('.json') else '.json'

        return spark.read.option('multiline', 'true').json(f'{source_path}{filetype}')


class ParquetReader(FormatReader):
    @staticmethod
    def _module_name():
        return 'parquet'

    def read(self, source_path,  spark) -> DataFrame:
        filetype = '' if source_path.endswith('.parquet') else '.parquet'

        return spark.read.parquet(f'{source_path}*{filetype}')


class DeltaReader(FormatReader):
    @staticmethod
    def _module_name():
        return 'delta'

    def read(self, source_path,  spark):
        return spark.read.format('delta').load(source_path)


class ExcelReader(FormatReader):  # DEPENDENCY:  com.crealytics:spark-excel_2.12:0.14.0

    """Read data from excel file. Uses com.crealytics.spark.excel library.
    """

    def __init__(self, options: Dict[str, Any]) -> None:
        super().__init__(options)
        self.data_address = self._get_or_default('data_address')  # like  "'My Sheet'!B3:C35"
        self.header = self._get_or_default('header')
        self.infer_schema = self._get_or_default('infer_schema')

    @staticmethod
    def _module_name():
        return 'excel'

    def read(self, source_path: str, spark: SparkSession) -> DataFrame:

        return spark.read.format('com.crealytics.spark.excel') \
            .option('header', self.header) \
            .option('inferSchema', self.infer_schema) \
            .option('dataAddress', self.data_address) \
            .option("excerptSize", 1000) \
            .load(source_path)

    @staticmethod
    def create_option_dict(header: str = 'true', infer_schema: str = 'true', data_address: str = 'A1',) -> Dict[str, str]:
        """Generate option dictionary with default values (unless passed as argument) that are shared across all transformations.

        Args:
            infer_schema (str, optional): Whether to infer schema or not. Defaults to 'true'.
            header (str, optional): Whether the data contain header. Defaults to 'true'.
            data_address (str, optional): Where to locate data in file (Sheet, start and end coordinates). Examples : "'My Sheet'!B3:C35", or "'data'!A3". Defaults to 'A1'.

        """

        return {
            'header': header,
            'infer_schema': infer_schema,
            'data_address': data_address
        }

    @classmethod
    def _default_options_dict(cls) -> Dict[str, Any]:
        return cls.create_option_dict()


class StreamReader(FormatReader):
    def __init__(self, options) -> None:
        super().__init__(options)
        # these options are compulsory

        self.connection_string = options['connection_string']
        self.ddl_schema = options['ddl_schema']

        # these options are not required, can use defaults if missing
        self.consumer_group = self._get_or_default('consumer_group')
        self.position_offset = self._get_or_default('position_offset')

    @staticmethod
    def _module_name():
        return 'stream'

    def read(self, source_path, spark):


        startingEventPosition = {
            "offset": self.position_offset,
            "seqNo": -1,
            "enqueuedTime": None,
            "isInclusive": True
        }

        ehConf = {}
        ehConf['eventhubs.startingPosition'] = json.dumps(startingEventPosition)
        ehConf['eventhubs.connectionString'] = sc._jvm.org.apache.spark.eventhubs.EventHubsUtils.encrypt(self.connection_string)
        ehConf['eventhubs.consumerGroup'] = self.consumer_group

        schema = T._parse_datatype_string(self.ddl_schema)

        read_df = spark.readStream.format("eventhubs").options(**ehConf).load()

        parsed = read_df\
            .withColumn("body_string", F.col("body").cast("string"))\
            .withColumn("parsed_data", F.from_json(F.col("body_string"), schema)).select("parsed_data.*")
        return parsed

    @classmethod
    def _default_options_dict(cls) -> Dict[str, Any]:
        return cls.create_option_dict(None)

    @staticmethod
    def create_option_dict(connection_string: str, consumer_group: str = '$Default', position_offset: str = '-1') -> Dict[str, Any]:
        """Generate option dictionary with default values (unless passed as argument) that are shared across all transformations.

        Args:
            connection_string (str): Compulsory option - connection string to azure event hub
            consumer_group (str, optional): Name of consumer group. Defaults to ''.
            position_offset (str, optional): Offset from which to start reading from a stream. Defaults to '-1'.

        Returns:
            Dict[str, Any]: Dictionary with default values
        """
        return {
            'consumer_group': consumer_group,
            'position_offset': position_offset,
            'connection_string': connection_string
        }


class TimePartitionedDataReader(FormatReader):
    """
    A class for reading partitioned data from a data lake.
    The data must be partitioned in the following format: year=yyyy/month=yyyymm/date=yyyymmdd/time=yyyymmddhhss/*.{csv|parquet|json}.
    Supports CSV, Parquet and JSON file formats, loading is done via respectetive readers. Feel free to use their specific options.

    The files must be filtered via one of two options.

    First option is to use time theshold, where only files newer than the specified time will be loaded. 
    The treshold must be in the format yyyymmddhhss, where each character is a digit.

    Second option is to use time mask, where only files with creation time that matches the mask will be loaded.
    The mask must be in the format yyyymmddhhss, where each character is a digit or a question mark (?), which acts as a wildcard.

    """

    def __init__(self, options: Dict[str, Any]) -> None:
        super().__init__(options)
        self.filetype = self._get_or_default('filetype')

        match self.filetype:
            case 'csv':
                self.reader = CSVReader(options)
            case 'parquet':
                self.reader = ParquetReader(options)
            case 'json':
                self.reader = JSONReader(options)
            case _:
                raise ValueError(f"Unknown filetype {self.filetype}")

        self.time_mask = options.get('time_mask', None)
        self.time_treshold = options.get('time_treshold', None)

        if bool(self.time_mask) == bool(self.time_treshold):  # xor
            raise ValueError("You have to specify one of time_mask or time_treshold while using partitioned reader")

        self.check_time_mask_format()
        self.check_time_treshold_format()

    @staticmethod
    def _module_name():
        return 'time-partitioned'

    def read(self, source_path: str,  spark: SparkSession) -> DataFrame:

        files_to_load = self.get_file_locations(source_path, spark)

        if not files_to_load:
            self.logger.warning("No source files found for path %s !", source_path)
            return spark.createDataFrame([], T.StructType([]))

        dfs = []

        for sub_path in files_to_load:
            dfs.append(self.reader.read(source_path + sub_path, spark))

        union_curried = partial(DataFrame.unionByName, allowMissingColumns=True)

        joined_df = reduce(union_curried, dfs)

        return joined_df

    def get_file_locations(self, path: str, spark: SparkSession):
        """
        Returns a list of file locations for the given path.

        Args:
            path (str): The path to search for files.
            spark (SparkSession): The SparkSession object.

        Returns:
            List[Tuple[str, str]]: A list of tuples, where each tuple contains the file path and table name.
        """

        if self.time_mask:
            paths = self.get_files_by_mask(path, self.time_mask)
        else:
            paths = self.get_files_by_time(path, self.time_treshold, spark)

        return paths

    def get_files_by_mask(self, path, mask):
        """
        Returns a list of files in folders that match the given time mask.
        The mask is in the format yyyymmddhhss, where each character is a digit or a question mark (?), which acts as a wildcard.

        Example masks :  "20231115??????", "20231115090000"
        Args:
            path (str): The path to search for files.
            mask (str): The mask to use for filtering files.

        Returns:
            List[str]: A list of file paths that match the given mask.
        """
        base_path = Path(f"/dbfs{path}")  # dbfs so we can use python pathlib

        part_prefix = f"year={mask[:4]}/month={mask[:6]}/date={mask[:8]}/time={mask}/*.{self.filetype}"

        return [str(p.relative_to(base_path)) for p in list(base_path.glob(part_prefix))]

    def get_files_by_time(self, base_url: str, time: str, spark: SparkSession) -> List[str]:
        """
        Returns a list of filepaths of files that contain data newer than the specified time.

        Args:
            base_url (str): The base URL of the directory to search.
            time (str): The time to compare against in the format yyyymmddhhss.
            spark: The SparkSession object.

        Returns:
            list: A list of files (filepaths) that are newer than the specified time.
        """


        levels = [{'prep': 'year=', 'value': time[:4]}, {'prep': 'month=', 'value': time[:6]},
                  {'prep': 'date=', 'value': time[:8]}, {'prep': 'time=', 'value': time}]

        stack = ['']  # start with empty path

        for level in levels:  # BFS for finding all partitions that are newer than time
            prep, val = level.values()
            new_stack = []

            for path in stack:
                try:
                    # Use Spark filesystem API instead of mssparkutils for Fabric compatibility
                    sub_folders = (spark.sparkContext._jvm.org.apache.hadoop.fs.FileSystem
                                    .get(spark.sparkContext._jvm.java.net
                                         .URI(base_url + path),
                                         spark.sparkContext._jvm.org.apache.hadoop.conf.Configuration())
                                    .listStatus(spark.sparkContext._jvm.org.apache.hadoop.fs.Path(base_url + path))
                                    
                                  )
                    sub_folders = [type('obj', (object,), {'name': f.getPath().getName()}) for f in sub_folders]
                except Exception as e:
                    print(f"error {str(e)} while listing content of {path}, ommiting.")
                    continue
                for sub in sub_folders:
                    if prep in sub.name and sub.name[len(prep):-1] >= val:
                        new_stack.append(path + sub.name)

            stack = new_stack

        return stack

    @staticmethod
    def create_option_dict(filetype: str = 'csv') -> Dict[str, Any]:
        """Generate option dictionary with default values (unless passed as argument) that are shared across all transformations.

        Args:
            filetype (str): Filetype of data. Uses CSV/JSON/Parquet loaders with table_type naming.
        """
        return {
            'filetype': filetype
        }

    @classmethod
    def _default_options_dict(cls) -> Dict[str, Any]:
        return cls.create_option_dict()

    def check_time_mask_format(self):
        """
        Checks if the time mask format is valid if specified.

        The time mask should be a string of 14 characters in the format yyyymmddhhss, where each character is a digit or a
        question mark (?), which acts as a wildcard. Raises a ValueError if the time mask is not valid.
        """
        if not self.time_mask:
            return

        if not re.match(r"^[0-9?]{14}$", self.time_mask):
            raise ValueError("Time mask has to be 14 characters long (yyyymmddhhss), with digits or '?' for wildcard")

    def check_time_treshold_format(self):
        """
        Checks if the time threshold is in the correct format (yyyymmddhhss) - digits only. Checks only if specified.
        Raises a ValueError if the format is incorrect.
        """
        if not self.time_treshold:
            return

        if not re.match(r"^[0-9]{14}$", self.time_treshold):
            raise ValueError("Time treshold has to be 14 characters long (yyyymmddhhss), with digits")


TablesReader.add_reader(CSVReader)
TablesReader.add_reader(JSONReader)
TablesReader.add_reader(ParquetReader)
TablesReader.add_reader(StreamReader)
TablesReader.add_reader(TimePartitionedDataReader)
TablesReader.add_reader(DeltaReader)
TablesReader.add_reader(ExcelReader)
