
import logging

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

# ============================================
# LOGGING CONFIGURATION
# ============================================

logger = logging.getLogger(__name__)


def read_raw_file(
    spark,
    file_path: str,
    file_format: str
) -> DataFrame:
    """
    Lee un archivo de origen usando el formato especificado.
    """

    logger.info(
        "Iniciando lectura del archivo: %s | Formato: %s",
        file_path,
        file_format
    )

    try:
        reader = (
            spark.read
            .format(file_format)
            .option("inferSchema", "false")
        )

        if file_format.lower() == "csv":
            reader = reader.option("header", "true")

        df = reader.load(file_path)

        logger.info(
            "Lectura del archivo completada correctamente: %s",
            file_path
        )

        return df

    except Exception:
        logger.exception(
            "Error al leer el archivo: %s | Formato: %s",
            file_path,
            file_format
        )
        raise

def add_ingestion_metadata(df: DataFrame) -> DataFrame:
    """
    Agrega columnas de metadatos a un DataFrame.
    """

    logger.info("Iniciando incorporación de metadatos de ingesta.")

    try:
        df_with_metadata = (
            df
            .withColumn("_ingestion_timestamp", F.current_timestamp())
            .withColumn("_source_file", F.col("_metadata.file_name"))
            .withColumn("_ingestion_date", F.current_date())
        )

        logger.info("Metadatos de ingesta incorporados correctamente.")

        return df_with_metadata

    except Exception:
        logger.exception("Error al incorporar metadatos de ingesta.")
        raise

def write_bronze_table(
    df: DataFrame,
    table_name: str
) -> None:
    """
    Escribe un DataFrame dentro de una tabla Delta en Bronze.
    Usa el modo overwrite, que coincide con el pipeline actual.
    """

    logger.info(
        "Iniciando escritura Delta | Tabla: %s | Modo: overwrite",
        table_name
    )

    try:
        (
            df.write
            .format("delta")
            .mode("overwrite")
            .saveAsTable(table_name)
        )

        logger.info(
            "Escritura Delta completada correctamente | Tabla: %s",
            table_name
        )

    except Exception:
        logger.exception(
            "Error durante la escritura Delta | Tabla: %s",
            table_name
        )
        raise

def ingest_to_bronze(
    spark,
    file_path: str,
    file_format: str,
    table_name: str
) -> DataFrame:
    """
    Ejecuta el proceso completo de ingesta de Raw-to-Bronze.
    """

    logger.info(
        "Iniciando proceso de ingesta | Archivo: %s | Tabla destino: %s",
        file_path,
        table_name
    )

    try:
        df_raw = read_raw_file(
            spark,
            file_path,
            file_format
        )

        df_bronze = add_ingestion_metadata(df_raw)

        write_bronze_table(
            df_bronze,
            table_name
        )

        logger.info(
            "Proceso de ingesta finalizado correctamente | Tabla: %s",
            table_name
        )

        return df_bronze

    except Exception:
        logger.exception(
            "Falló el proceso de ingesta | Archivo: %s | Tabla: %s",
            file_path,
            table_name
        )
        raise
