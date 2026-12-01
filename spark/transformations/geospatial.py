"""Deterministic geographic grid helpers shared by streaming and batch jobs."""

from __future__ import annotations

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F


def grid_format(precision: int) -> str:
    return f"%.{precision}f_%.{precision}f"


def grid_cell_column(precision: int) -> Column:
    return F.format_string(
        grid_format(precision),
        F.round(F.col("latitude"), precision),
        F.round(F.col("longitude"), precision),
    )


def with_grid_cell(df: DataFrame, precision: int) -> DataFrame:
    return df.withColumn("grid_cell", grid_cell_column(precision))
