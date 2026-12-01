from pyspark.sql import DataFrame
from pyspark.sql import functions as F

def apply_branch_quality_rules(df: DataFrame) -> DataFrame:
    """
    Aplica reglas de calidad de datos a los registros de sucursales.
    
    Agrega una razón de rechazo para cada registro invalido.
    """

    return (
        df
        .withColumn(
            "_rejection_reason",
            F.concat_ws(
                ", ",

                F.when(
                    F.col("branch_id").isNull()
                    | (F.col("branch_id") == ""),
                    F.lit("MISSING_BRANCH_ID")
                ),

                F.when(
                    F.col("branch_name").isNull()
                    | (F.trim(F.col("branch_name")) == ""),
                    F.lit("MISSING_BRANCH_NAME")
                ),

                F.when(
                    F.col("city").isNull()
                    | (F.trim(F.col("city")) == ""),
                    F.lit("MISSING_CITY")
                ),

                F.when(
                    F.col("region").isNull()
                    | (F.trim(F.col("region")) == ""),
                    F.lit("MISSING_REGION")
                ),

                F.when(
                    F.col("country").isNull()
                    | (F.trim(F.col("country")) == ""),
                    F.lit("MISSING_COUNTRY")
                ),

                F.when(
                    F.col("opening_date").isNull(),
                    F.lit("INVALID_OPENING_DATE")
                ),

                F.when(
                    F.col("is_active").isNull(),
                    F.lit("INVALID_IS_ACTIVE")
                ),

                F.when(
                    F.col("_is_duplicate"),
                    F.lit("DUPLICATE_BRANCH_ID")
                )
            )
        )
    )


def split_valid_and_quarantine(
    df: DataFrame,
    columns_to_drop_from_silver: list
) -> tuple:
    """
    Divide registros en DataFrames Silver y Cuarentena.

    Valida registros que tienen una razón de rechazo vacia.
    Rechaza registros que tienen una razón de rechazo no vacia.
    """

    df_silver = (
        df
        .filter(F.col("_rejection_reason") == "")
        .drop(*columns_to_drop_from_silver)
    )

    df_quarantine = (
        df
        .filter(F.col("_rejection_reason") != "")
        .drop("_row_number")
    )

    return df_silver, df_quarantine

def apply_customer_quality_rules(df: DataFrame) -> DataFrame:
    """
    Aplica reglas de calidad de datos a los registros de clientes.
    
    Agrega una razón de rechazo para cada registro invalido.
    """

    valid_segments = [
        "STANDARD",
        "GOLD",
        "PLATINUM",
        "PREMIUM"
    ]

    email_pattern = (
        r"^[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}$"
    )

    return df.withColumn(
        "_rejection_reason",
        F.concat_ws(
            ", ",

            F.when(
                F.col("customer_id").isNull(),
                "MISSING_CUSTOMER_ID"
            ),

            F.when(
                F.col("customer_name").isNull(),
                "MISSING_CUSTOMER_NAME"
            ),

            F.when(
                F.col("birth_date").isNull()
                | (F.col("birth_date") > F.current_date()),
                "INVALID_BIRTH_DATE"
            ),

            F.when(
                F.col("registration_date").isNull()
                | (F.col("registration_date") > F.current_date()),
                "INVALID_REGISTRATION_DATE"
            ),

            F.when(
                F.col("email").isNotNull()
                & (~F.col("email").rlike(email_pattern)),
                "INVALID_EMAIL"
            ),

            F.when(
                F.col("country").isNull(),
                "MISSING_COUNTRY"
            ),

            F.when(
                ~F.col("customer_segment").isin(valid_segments)
                | F.col("customer_segment").isNull(),
                "INVALID_CUSTOMER_SEGMENT"
            ),

            F.when(
                F.col("_is_duplicate"),
                "DUPLICATE_CUSTOMER_ID"
            )
        )
    )


def apply_account_quality_rules(df: DataFrame) -> DataFrame:
    """
    Aplica reglas de calidad de datos a los registros de cuentas.
    
    Agrega una razón de rechazo para cada registro invalido.
    """
    valid_account_types = [
        "SAVINGS",
        "CHECKING",
        "FIXED_TERM"
    ]

    valid_currencies = [
        "PEN",
        "USD"
    ]

    valid_account_status = [
        "ACTIVE",
        "INACTIVE",
        "BLOCKED"
    ]

    return (
        df.withColumn(
            "_rejection_reason",
            F.concat_ws(
                ", ",

                F.when(
                    F.col("account_id").isNull(),
                    "MISSING_ACCOUNT_ID"
                ),

                F.when(
                    F.col("customer_id").isNull(),
                    "MISSING_CUSTOMER_ID"
                ),

                F.when(
                    F.col("customer_id").isNotNull()
                    & (~F.col("_customer_exists")),
                    "INVALID_CUSTOMER_REFERENCE"
                ),

                F.when(
                    F.col("branch_id").isNull(),
                    "MISSING_BRANCH_ID"
                ),

                F.when(
                    F.col("branch_id").isNotNull()
                    & (~F.col("_branch_exists")),
                    "INVALID_BRANCH_REFERENCE"
                ),

                F.when(
                    F.col("account_type").isNull()
                    | (~F.col("account_type").isin(valid_account_types)),
                    "INVALID_ACCOUNT_TYPE"
                ),

                F.when(
                    F.col("balance").isNull(),
                    "INVALID_BALANCE"
                ),

                F.when(
                    F.col("balance") < 0,
                    "NEGATIVE_BALANCE"
                ),

                F.when(
                    F.col("currency").isNull()
                    | (~F.col("currency").isin(valid_currencies)),
                    "INVALID_CURRENCY"
                ),

                F.when(
                    F.col("opening_date").isNull()
                    | (F.col("opening_date") > F.current_date()),
                    "INVALID_OPENING_DATE"
                ),

                F.when(
                    F.col("account_status").isNull()
                    | (~F.col("account_status").isin(valid_account_status)),
                    "INVALID_ACCOUNT_STATUS"
                ),

                F.when(
                    F.col("_is_duplicate"),
                    "DUPLICATE_ACCOUNT_ID"
                )
            )
        )
    )

def apply_transaction_quality_rules(df: DataFrame) -> DataFrame:
    """
    Aplica reglas de calidad de datos a los registros de cuentas.
    
    Agrega una razón de rechazo para cada registro invalido.
    """
    valid_transaction_types = [
        "DEPOSIT",
        "WITHDRAWAL",
        "TRANSFER",
        "PAYMENT"
    ]

    valid_currencies = [
        "PEN",
        "USD"
    ]

    valid_statuses = [
        "COMPLETED",
        "PENDING",
        "REJECTED"
    ]

    valid_channels = [
        "MOBILE_APP",
        "WEB",
        "ATM",
        "BRANCH",
        "POS"
    ]

    return (
        df.withColumn(
            "_rejection_reason",
            F.concat_ws(
                ", ",
                F.when(
                    F.col("transaction_id").isNull(),
                    "MISSING_TRANSACTION_ID"
                ),

                F.when(
                    F.col("account_id").isNull(),
                    "MISSING_ACCOUNT_ID"
                ),

                F.when(
                    F.col("account_id").isNotNull()
                    & (~F.col("_account_exists")),
                    "INVALID_ACCOUNT_REFERENCE"
                ),

                F.when(
                    F.col("amount").isNull(),
                    "INVALID_AMOUNT"
                ),

                F.when(
                    F.col("amount") <= 0,
                    "NON_POSITIVE_AMOUNT"
                ),

                F.when(
                    F.col("transaction_date").isNull(),
                    "INVALID_TRANSACTION_DATE"
                ),

                F.when(
                    F.col("transaction_type").isNull()
                    | (~F.col("transaction_type").isin(valid_transaction_types)),
                    "INVALID_TRANSACTION_TYPE"
                ),

                F.when(
                    F.col("currency").isNull()
                    | (~F.col("currency").isin(valid_currencies)),
                    "INVALID_CURRENCY"
                ),

                F.when(
                    F.col("status").isNull()
                    | (~F.col("status").isin(valid_statuses)),
                    "INVALID_STATUS"
                ),

                F.when(
                    F.col("channel").isNull()
                    | (~F.col("channel").isin(valid_channels)),
                    "INVALID_CHANNEL"
                ),

                F.when(
                    F.col("_is_duplicate"),
                    "DUPLICATE_TRANSACTION_ID"
                )
            )
        )
    )
