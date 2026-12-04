
from pyspark.sql import DataFrame
from src.config.settings import RAW_VOLUME, BRONZE_TABLES
from pyspark.sql import functions as F


def read_raw_file(
    spark,
    file_path: str,
    file_format: str
) -> DataFrame:
    """
    Lee un archivo de origen usando el formato especificado.
    """

    reader = (
        spark.read
        .format(file_format)
        .option("inferSchema", "false")
    )

    if file_format.lower() == "csv":
        reader = reader.option("header", "true")

    return reader.load(file_path)


def add_ingestion_metadata(df: DataFrame) -> DataFrame:
    """
    Agrega columnas de metadatos a un DataFrame.
    """

    return (
        df
        .withColumn("_ingestion_timestamp", F.current_timestamp())
        .withColumn("_source_file", F.col("_metadata.file_name"))
        .withColumn("_ingestion_date", F.current_date())
    )


def write_bronze_table(
    df: DataFrame,
    table_name: str
) -> None:
    """
    Escribe un DataFrame dentro de una tabla Delta en Bronze.
    Usa el modo overwrite, que coincide con el pipeline actual.
    """

    (
        df.write
        .format("delta")
        .mode("overwrite")
        .saveAsTable(table_name)
    )


def ingest_to_bronze(
    spark,
    file_path: str,
    file_format: str,
    table_name: str
) -> DataFrame:
    """
    Ejecuta el proceso compleo de ingesta de Raw-to-Bronze.
    """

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

    return df_bronze
