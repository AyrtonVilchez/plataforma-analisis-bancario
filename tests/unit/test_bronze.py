from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    TimestampType,
    DateType
)

from src.ingestion.bronze import add_ingestion_metadata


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



