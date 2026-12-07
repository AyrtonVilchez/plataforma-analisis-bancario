import logging

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window

# ============================================
# LOGGING CONFIGURATION
# ============================================

logger = logging.getLogger(__name__)

def normalize_identifier(
    df: DataFrame,
    column_name: str
) -> DataFrame:
    """
    Trims and uppercases an identifier.
    Cadenas vacias son convertidas a NULL.
    """

    logger.info(
        "Iniciando normalización de la columna: %s",
        column_name
    )

    try:
        df_normalized = (
            df
            .withColumn(
                column_name,
                F.when(
                    F.trim(F.col(column_name)) == "",
                    F.lit(None).cast("string")
                ).otherwise(
                    F.upper(F.trim(F.col(column_name)))
                )
            )
        )

        logger.info(
            "Normalización de la columna completada: %s",
            column_name
        )

        return df_normalized

    except Exception:
        logger.exception(
            "Error al normalizar la columna: %s",
            column_name
        )
        raise

def identify_duplicates(
    df: DataFrame,
    key_column: str
) -> DataFrame:
    """
    Identifica registros duplicados usando el timestamp
    de ingestión y el nombre del archivo fuente como criterios
    de ordenamiento.

    El registro más recientemente ingresado recibe row_number = 1.
    Null o cadenas vacías no son marcadas como duplicados.
    """

    logger.info(
        "Iniciando identificación de duplicados | Columna: %s",
        key_column
    )

    try:
        window_spec = (
            Window
            .partitionBy(key_column)
            .orderBy(
                F.col("_ingestion_timestamp").desc_nulls_last(),
                F.col("_source_file").asc()
            )
        )

        df_duplicated = (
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

        logger.info(
            "Identificación de duplicados completada | Columna: %s",
            key_column
        )

        return df_duplicated

    except Exception:
        logger.exception(
            "Error al identificar duplicados | Columna: %s",
            key_column
        )
        raise