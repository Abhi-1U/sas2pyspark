"""Shared argument coercion for the Spark expression builders."""

from pyspark.sql import Column
from pyspark.sql import functions as F


def column(value):
    return value if isinstance(value, Column) else F.lit(value)


def number(value):
    return column(value).cast("double")
