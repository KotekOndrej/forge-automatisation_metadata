# Microsoft Fabric notebook source
from typing import Optional
from pyspark.sql import DataFrame

from pyspark.sql import functions as F


def add_date_partition_columns(df: DataFrame, date_trunc: str, timestamp_col_name: Optional[str] = None) -> DataFrame:
    """Add time columns to DF on which data can be then partitioned.
    Added columns and their values are : 

              - `year` (yyyy)
              - `month` (yyyymm)
              - `date` (yyyymmdd)
              - `time` (yyyymmddhhmmss)

    values are taken from current timestamp, or from existing column, truncated to given time unit (`self.date_trunc`).

    Args:
        df (DataFrame): Dataframe to append columns to

  Returns:
        DataFrame: Dataframe with aditional columns


    """
    if timestamp_col_name:
        time = F.lit(F.date_trunc(date_trunc, F.col(timestamp_col_name)))
    else:
        time = F.lit(F.date_trunc(date_trunc, F.current_timestamp()))

    year = F.year(time).cast("string")
    month = F.lpad(F.month(time), 2, "0")
    day = F.lpad(F.dayofmonth(time), 2, "0")
    hour = F.lpad(F.hour(time), 2, "0")
    min = F.lpad(F.minute(time), 2, "0")
    sec = F.lpad(F.second(time), 2, "0")

    df_with_time = df\
        .withColumn("year", year)\
        .withColumn("month", F.concat(year, month))\
        .withColumn("date", F.concat(year, month, day))\
        .withColumn("time", F.concat(year, month, day, hour, min, sec))

    return df_with_time
