from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    TimestampType,
    DateType
)

from unittest.mock import MagicMock

from src.ingestion.bronze import (
    add_ingestion_metadata,
    read_raw_file,
    write_bronze_table
)

def test_add_ingestion_metadata(spark_session):
    # Arrange: DataFrame de entrada con metadatos de archivo simulados.
    schema = StructType([
        StructField("customer_id", StringType(), True),
        StructField(
            "_metadata",
            StructType([
                StructField("file_name", StringType(), True)
            ]),
            True
        )
    ])

    df = spark_session.createDataFrame(
        [
            ("C001", ("customers.csv",)),
            ("C002", ("customers.csv",))
        ],
        schema
    )

    # Act: ejecutar la función que queremos probar.
    result = add_ingestion_metadata(df)

    # Assert: validar columnas y valores.
    assert "_ingestion_timestamp" in result.columns
    assert "_source_file" in result.columns
    assert "_ingestion_date" in result.columns

    assert isinstance(
        result.schema["_ingestion_timestamp"].dataType,
        TimestampType
    )
    assert isinstance(
        result.schema["_ingestion_date"].dataType,
        DateType
    )

    rows = result.collect()

    assert len(rows) == 2
    assert all(row["_source_file"] == "customers.csv" for row in rows)
    assert all(row["_ingestion_timestamp"] is not None for row in rows)
    assert all(row["_ingestion_date"] is not None for row in rows)


def test_read_raw_file_csv():
    # Arrange: simular el lector de Spark.
    spark = MagicMock()
    expected_df = MagicMock()

    reader = spark.read.format.return_value
    reader.option.return_value = reader
    reader.load.return_value = expected_df

    # Act: ejecutar la función.
    result = read_raw_file(
        spark=spark,
        file_path="/Volumes/banco/banking_analytics/banking_files/customers.csv",
        file_format="csv"
    )

    # Assert: validar el resultado y las opciones de lectura.
    assert result is expected_df

    spark.read.format.assert_called_once_with("csv")

    reader.option.assert_any_call("inferSchema", "false")
    reader.option.assert_any_call("header", "true")

    reader.load.assert_called_once_with(
        "/Volumes/banco/banking_analytics/banking_files/customers.csv"
    )

def test_write_bronze_table():
    # Arrange
    df = MagicMock()
    writer = df.write

    writer.format.return_value = writer
    writer.mode.return_value = writer

    # Act
    result = write_bronze_table(
        df=df,
        table_name="banco.banking_analytics.test_bronze"
    )

    # Assert
    assert result is None

    writer.format.assert_called_once_with("delta")
    writer.mode.assert_called_once_with("overwrite")
    writer.saveAsTable.assert_called_once_with(
        "banco.banking_analytics.test_bronze"
    )
