
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window


def normalize_identifier(
    df: DataFrame,
    column_name: str
) -> DataFrame:
    """
    Trims and uppercases an identifier.
    Cadenas vacias son convertidas a NULL.
    """

    return df.withColumn(
        column_name,
        F.when(
            F.trim(F.col(column_name)) == "",
            F.lit(None).cast("string")
        ).otherwise(
            F.upper(F.trim(F.col(column_name)))
        )
    )


def identify_duplicates(
    df: DataFrame,
    key_column: str
) -> DataFrame:
    """
    Identifica registros duplicados usando el timestamp
    de ingestión y el nombre del archivo fuente como criterios
    de ordenamiento.

    El registro más recientemente ingesado recibe row_number = 1.
    Null o cadenas vacias no son marcadas como duplicados.
    """

    window_spec = (
        Window
        .partitionBy(key_column)
        .orderBy(
            F.col("_ingestion_timestamp").desc_nulls_last(),
            F.col("_source_file").asc()
        )
    )

    return (
        df
        .withColumn(
            "_row_number",
            F.row_number().over(window_spec)
        )
        .withColumn(
            "_is_duplicate",
            (
                F.col(key_column).isNotNull()
                & (F.trim(F.col(key_column)) != "")
                & (F.col("_row_number") > 1)
            )
        )
    )
