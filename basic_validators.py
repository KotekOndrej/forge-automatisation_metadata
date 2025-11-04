# Microsoft Fabric notebook source
from typing import Any, Dict

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from bh_dataproc_tools.dynamic_modules import Validator
from bh_dataproc_tools.table_validator import TableValidator


class ValueNotNullValidator(Validator):
    """Validates that the values in specified column are not null. 
    """

    def __init__(self, config_jdbc_url, audit_jdbc_url, audit_schema, table_id, validation_id, severity, options) -> None:
        super().__init__(config_jdbc_url, audit_jdbc_url, audit_schema, table_id, validation_id, severity, options)

        self.column = options['column']

    def _validate(self, df: DataFrame) -> None:

        result = df.filter(F.col(self.column).isNull())

        self.process_failures(result)

    @staticmethod
    def _module_name() -> str:
        return "ValueNotNull"


class DuplicateRowsValidator(Validator):
    """Validates that all rows are unique (across all columns). 
    """

    def _validate(self, df: DataFrame) -> None:

        result = df.groupBy(df.columns).agg((F.count("*") > 1).alias('duplicated')).filter(F.col('duplicated') == "True")

        self.process_failures(result)

    @staticmethod
    def _module_name() -> str:
        return "DuplicateRows"


class PrimaryKeyUniqueValidator(Validator):
    """Validates that all rows have unique primary key. 
    """

    def _validate(self, df: DataFrame) -> None:

        primary_keys = self.pk_col_names.split(",")
        result = df.groupBy(*primary_keys).agg((F.count("*") > 1).alias('duplicated')).filter(F.col('duplicated') == "True")

        self.process_failures(result)

    @staticmethod
    def _module_name() -> str:
        return "PrimaryKeyUnique"


TableValidator.addValidator(ValueNotNullValidator)
TableValidator.addValidator(DuplicateRowsValidator)
TableValidator.addValidator(PrimaryKeyUniqueValidator)
