# Microsoft Fabric notebook source
from datetime import datetime

from abc import ABC, abstractmethod
import logging
from typing import Any, Dict
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql import SparkSession


class DynamicModule(ABC):
    """Abstract class that acts as base for all dynamic modules.

        Dynamic modules are modules that can be added dynamically during runtime,
        to easily extend the capabilities of Framework.

        The modules must be registered during runtime by appropriate methods
         (see documentation of `FormatReader`,`UploadMode` or `Validator`).
         The Framework uses the `accepts` method to determine which module should be used during runtime.
    """

    def __init__(self, options: Dict[str, Any]) -> None:
        super().__init__()
        self.logger = logging.getLogger(__name__)

        if options is None:
            self.options: Dict[str, Any] = {}
        else:
            self.options = options

    @classmethod
    def _default_options_dict(cls) -> Dict[str, Any]:
        """Returns default options as a dict.
        Returns:
            Dict[str, Any]: Dictionary with default values of options
        """
        return {}

    @classmethod
    def accepts(cls, name: str) -> bool:
        """ Check if this dynamic module should be used for operation with given name.

        Args:
            name (str): operation name

        Returns:
            bool: True if name matches module, false otherwise
        """
        return cls._module_name() == name

    @staticmethod
    @abstractmethod
    def _module_name() -> str:
        """Name of the module
        """

    def _get_or_default(self, name: str) -> Any:
        """ Get key `name` from `option` dict. If `option` does not contain given key, 
        return default option using `_default_options_dict`

        Args:
            name (str): name of key
            options (Dict[str, Any]): option dict

        Returns:
            Any: value of key, or default value
        """
        return self.options.get(name, self._default_options_dict()[name])
    
    def _get_write_options(self) -> Dict[str, str]:
        """Get write options including mergeSchema if enabled.
        
        Returns:
            Dict[str, str]: Dictionary of write options
        """
        write_opts = {}
        if self.options.get('mergeSchema') == 'true':
            write_opts['mergeSchema'] = 'true'
        return write_opts


class FormatReader(DynamicModule):
    """Abstract class to represent a family of classes that are used to read data from given source.

        If there is a need to read from an unsuported source,
        extend this class, implement the `read` method, 
        and register it before running transformations with 
        `TablesReader.add_reader(<new reader class>)`.
    """

    @abstractmethod
    def read(self, source_path: str, spark: SparkSession) -> DataFrame:
        """Read data from table (or any other source) and return them in form of DataFrame.

        Args:
            path (str): path to sink
            spark (SparkSession): Spark session through which reading can be done

        Returns:
            DataFrame: Read data
        """
        pass


class UploadMode(DynamicModule):
    """Abstract class to represent a family of classes that are able to upload data to given target.

        If there is a need to upload to an unsuported target,
        extend this class, implement the `upload` and `upload_streaming` methods, 
        and register it before running transformations with 
        `TableUploader.add_uploader(<new upload mode class>)`.
    """

    def __init__(self, sink_path: str,  options: dict[str, Any]) -> None:
        """ Constructor method

        Args:
            target_path (str): Path where data should be saved
            options (dict[str, Any], optional): Dictionary with upload options. Defaults to None.
        """
        super().__init__(options)
        self.sink_path = sink_path

    @abstractmethod
    def upload(self, dataframe: DataFrame) -> None:
        """Upload dataframe to selected location.
        When using streaming Dataframes, use the `upload_streaming` method.

        Args:
            dataframe (DataFrame): Data to be uploaded
        """
        pass

    @abstractmethod
    def upload_streaming(self, dataframe: DataFrame):
        """Create a write stream which uploads stream data to selected location.

        Args:
            dataframe (DataFrame): Streaming DF to be uploaded.
        """
        pass


class Validator(DynamicModule):
    """Abstract class to represent a family of classes that are used to validate data.
    This can include uniqueness of keys / rows, non-null values, values conforming to some non-trivial conditions etc.

    The offending rows are logged into database, 
    and if chosen occurence of invalid data can cause that cancellation of transformation.


      If there is a need to create a new validator,
        extend this class, implement the `_validate` and `_validate_streaming` methods, 
        and register it before running transformations with 
        `TableValidator.addValidator(<new validator class>)`.
        Pass the offending rows to the `process_failures` method in order for correct functionality.
    """

    def __init__(self, config_jdbc_url: str, audit_jdbc_url: str, audit_schema: str, table_id: int, validation_id: int, severity: str, options: Dict[str, Any]) -> None:
        """Contructor method

        Args:
            config_jdbc_url (str): JDBC connection string for Config warehouse
            audit_jdbc_url (str): JDBC connection string for Audit warehouse
            audit_schema (str): Schema name in Audit warehouse for logging
            table_id (int): ID of table over which the validation will be done 
            validation_id (int): ID of validation
            severity (str): Severity of validation. Dictates behavoiur when offending row is found.
            options (Dict[str, Any], optional): Options. Defaults to None.
        """
        super().__init__(options)
        self.table_id = table_id
        self.validation_id = validation_id
        self.config_jdbc_url = config_jdbc_url
        self.audit_jdbc_url = audit_jdbc_url
        self.failures_db_name = f"{audit_schema}.ValidationFailures"
        self.severity = severity

        # cannot use _get_or_default because it would require repetetion in every subclass
        self.pk_col_names = options['pk_col_names'] if options.get('pk_col_names') is not None else "id"

    @abstractmethod
    def _validate(self, df: DataFrame) -> None:
        """Run validation logic over DF

        Args:
            df (DataFrame): Data to validate
        """
        pass

    def _validate_streaming(self, df: DataFrame) -> None:
        """Run validation logic over streaming DF

        Args:
            df (DataFrame): Data to validate
        """
        raise NotImplementedError(f"{self._module_name()} Not yet supported on streaming")

    def validate(self, df: DataFrame) -> None:
        """Validate data

        Args:
            df (DataFrame): Data to validate
        """
        if df.isStreaming:
            self._validate_streaming(df)
        else:
            self._validate(df)

    def process_failures(self, df: DataFrame) -> None:
        """ Processes rows that failed the validation. 
        Currently logs all offending rows to DB (their primary keys), and if the severity is set to `error`,
          throws exception to end the transformation
        (Terminates only currently running transformation, other transformations won't be influenced).

        Args:
            df (DataFrame): Dataframe with offending rows
        """
        if df.isEmpty():
            print(f"Validation {self.validation_id} ({self._module_name()}) finished without any violations.")
            return

        print(f"Some violations found in validation {self.validation_id} ({self._module_name()}), logging them to DB.")

        self.create_id_df(df)\
            .withColumn("table_id", F.lit(self.table_id))\
            .withColumn("validation_id", F.lit(self.validation_id))\
            .withColumn("timestamp", F.lit(datetime.now()).cast("timestamp"))\
            .withColumn("validator", F.lit(self._module_name()))\
            .write.jdbc(url=self.audit_jdbc_url, table=self.failures_db_name, mode="append")

        if self.severity == 'error':
            print(f"Some validation violations found in table {self.table_id}, in validation {self.validation_id}, aborting current transformation.")
            raise ValueError(f" Transformed data failed validation {self.validation_id} in table {self.table_id}.")

    def create_id_df(self, df: DataFrame) -> DataFrame:
        """Return DF with all PK columns joined to one.
        """
        primary_keys = self.pk_col_names.split(",")

        if not all(c in df.columns for c in primary_keys):
            raise ValueError("PK column not found in transformed table")

        return df.select(*(F.col(c).cast("string").alias(c) for c in primary_keys))\
            .withColumn("entry_id", F.concat_ws(",", *primary_keys))\
            .select("entry_id")
