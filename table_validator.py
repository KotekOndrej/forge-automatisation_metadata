# Microsoft Fabric notebook source
from typing import List, Type

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql import SparkSession

from bh_dataproc_tools.dynamic_modules import Validator


class TableValidator:
    validators: List[Type[Validator]] = []

    @classmethod
    def addValidator(cls, validator: Type[Validator]) -> None:
        cls.validators.append(validator)

    def __init__(self, config_jdbc_url: str, config_schema: str, audit_schema: str, audit_jdbc_url: str) -> None:
        self.config_jdbc_url = config_jdbc_url
        self.audit_jdbc_url = audit_jdbc_url
        self.config_schema = config_schema
        self.audit_schema = audit_schema

        spark = SparkSession.getActiveSession()

        self.validations_df: DataFrame = spark.read.jdbc(url=self.config_jdbc_url, table=f"{config_schema}.Validations")

    def validate_table(self, df: DataFrame, table_id: int) -> None:
        """
        Validates the result table against the validations declared in the database.

        Args:
            df (pyspark.sql.DataFrame): The DataFrame to validate.
            table_id (int): The ID of the table being validated.
        """

        print(f"Validating result table ID {table_id}")

        declared_validations = self.get_validations_for_table(table_id)

        if len(declared_validations) == 0:
            print(f"No validations for table ID {table_id} found")
            return

        for validation_id, validation_name, option_name, option_value in declared_validations:
            self.process_validation(validation_id, validation_name, option_name, option_value, table_id, df)

        print(f"All validations for table ID {table_id} completed")

        return

    def process_validation(self, validation_id, validation_name, option_name, option_value, table_id, df) -> None:
        print(f"Processing validation {validation_id} ({validation_name}) on table ID {table_id}")

        options = {}
        if option_name and option_value:
            options[option_name] = option_value
            
        for validator in self.validators:
            if validator.accepts(validation_name):
                validator(self.config_jdbc_url, self.audit_jdbc_url, self.audit_schema, table_id, validation_id, "error", options).validate(df)
                return

        raise ValueError(f'Invalid validation name: {validation_name} for table ID {table_id}')

    def get_validations_for_table(self, table_id: int) -> List[tuple[int, str, str, str]]:
        return [(row['id'], row['validation'], row['option_name'], row['option_value']) 
                for row in self.validations_df.filter(F.col("table_id") == table_id).collect()]
