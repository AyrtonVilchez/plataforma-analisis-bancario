import logging

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

logger = logging.getLogger(__name__)

def build_dim_customer(df_silver_customers: DataFrame) -> DataFrame:
    """
    Construye la dimensión Customer a partir de Silver Customers.
    Genera una clave sustituta determinista mediante xxhash64.
    """

    logger.info("Starting build_dim_customer")

    try:
        df_dim_customer = (
            df_silver_customers
            .select(
                "customer_id",
                "customer_name",
                "birth_date",
                "country",
                "registration_date",
                "email",
                "customer_segment"
            )
            .withColumn(
                "customer_key",
                F.xxhash64(F.col("customer_id"))
            )
            .select(
                "customer_key",
                "customer_id",
                "customer_name",
                "birth_date",
                "country",
                "registration_date",
                "email",
                "customer_segment"
            )
        )

        logger.info("build_dim_customer completed successfully")

        return df_dim_customer

    except Exception:
        logger.exception("Error in build_dim_customer")
        raise

def build_dim_branch(df_silver_branches: DataFrame) -> DataFrame:
    """
    Construye la dimensión Branch a partir de Silver Branches.
    Genera una clave sustituta determinista mediante xxhash64.
    """

    logger.info("Starting build_dim_branch")

    try:
        df_dim_branch = (
            df_silver_branches
            .select(
                "branch_id",
                "branch_name",
                "city",
                "region",
                "country",
                "opening_date",
                "is_active"
            )
            .withColumn(
                "branch_key",
                F.xxhash64(F.col("branch_id"))
            )
            .select(
                "branch_key",
                "branch_id",
                "branch_name",
                "city",
                "region",
                "country",
                "opening_date",
                "is_active"
            )
        )

        logger.info("build_dim_branch completed successfully")

        return df_dim_branch

    except Exception:
        logger.exception("Error in build_dim_branch")
        raise

def build_dim_account(
    df_silver_accounts: DataFrame,
    df_dim_customer: DataFrame,
    df_dim_branch: DataFrame
) -> DataFrame:
    """
    Construye la dimensión Account a partir de Silver Accounts.
    Genera una clave sustituta determinista mediante xxhash64.
    """

    logger.info("Starting build_dim_account")

    try:
        df_dim_account = (
            df_silver_accounts.alias("a")
            .join(
                df_dim_customer.select(
                    "customer_id",
                    "customer_key"
                ).alias("c"),
                F.col("a.customer_id") == F.col("c.customer_id"),
                "inner"
            )
            .join(
                df_dim_branch.select(
                    "branch_id",
                    "branch_key"
                ).alias("b"),
                F.col("a.branch_id") == F.col("b.branch_id"),
                "inner"
            )
            .select(
                F.xxhash64(F.col("a.account_id")).alias("account_key"),
                F.col("a.account_id"),
                F.col("c.customer_key"),
                F.col("b.branch_key"),
                F.col("a.account_type"),
                F.col("a.balance"),
                F.col("a.currency"),
                F.col("a.opening_date"),
                F.col("a.account_status")
            )
        )

        logger.info("build_dim_account completed successfully")

        return df_dim_account

    except Exception:
        logger.exception("Error in build_dim_account")
        raise

def build_dim_date(df_dim_date: DataFrame) -> DataFrame:
    """
    Construye la dimensión Date a partir de Silver Transactions.
    Genera una clave sustituta determinista mediante xxhash64.
    """

    logger.info("Starting build_dim_date")

    try:
        df_result = (
            df_dim_date
            # Clave sustituta de fecha
            .withColumn(
                "date_key",
                F.date_format("full_date", "yyyyMMdd").cast("integer")
            )
            # Componentes de fecha
            .withColumn("day", F.dayofmonth("full_date"))
            .withColumn("month", F.month("full_date"))
            .withColumn("quarter", F.quarter("full_date"))
            .withColumn("year", F.year("full_date"))
            # Nombre del mes
            .withColumn(
                "month_name",
                F.element_at(
                    F.array(
                        F.lit("January"), F.lit("February"),
                        F.lit("March"), F.lit("April"),
                        F.lit("May"), F.lit("June"),
                        F.lit("July"), F.lit("August"),
                        F.lit("September"), F.lit("October"),
                        F.lit("November"), F.lit("December")
                    ),
                    F.col("month")
                )
            )
            # Día de la semana: 1 = Monday, 7 = Sunday
            .withColumn(
                "day_of_week",
                F.pmod(F.dayofweek("full_date") + 5, F.lit(7)) + 1
            )
            # Nombre del día
            .withColumn(
                "day_name",
                F.element_at(
                    F.array(
                        F.lit("Monday"), F.lit("Tuesday"),
                        F.lit("Wednesday"), F.lit("Thursday"),
                        F.lit("Friday"), F.lit("Saturday"),
                        F.lit("Sunday")
                    ),
                    F.col("day_of_week")
                )
            )
            # Semana del año
            .withColumn(
                "week_of_year",
                F.weekofyear("full_date")
            )
            # Indicador de fin de semana
            .withColumn(
                "is_weekend",
                F.col("day_of_week").isin(6, 7)
            )
            # Orden final de columnas
            .select(
                "date_key",
                "full_date",
                "day",
                "month",
                "month_name",
                "quarter",
                "year",
                "day_of_week",
                "day_name",
                "week_of_year",
                "is_weekend"
            )
        )

        logger.info("build_dim_date completed successfully")

        return df_result

    except Exception:
        logger.exception("Error in build_dim_date")
        raise

def build_dim_transaction(
    df_silver_transactions: DataFrame,
    df_dim_account: DataFrame,
    df_dim_date: DataFrame
) -> DataFrame:
    """
    Construye la tabla fact_transactions a partir de Silver Transactions.
    Relaciona las transacciones con las dimensiones Account y Date.
    """

    logger.info("Starting build_dim_transaction")

    try:
        df_fact_transactions = (
            df_silver_transactions.alias("t")
            # Relacionar la transacción con su cuenta
            .join(
                df_dim_account.select(
                    "account_id",
                    "account_key",
                    "customer_key",
                    "branch_key"
                ).alias("a"),
                F.col("t.account_id") == F.col("a.account_id"),
                "left"
            )
            # Relacionar la transacción con su fecha
            .join(
                df_dim_date.select(
                    "full_date",
                    "date_key"
                ).alias("d"),
                F.to_date(F.col("t.transaction_date")) == F.col("d.full_date"),
                "left"
            )
            # Seleccionar las columnas de la tabla de hechos
            .select(
                F.col("t.transaction_id"),
                F.col("a.customer_key"),
                F.col("a.account_key"),
                F.col("a.branch_key"),
                F.col("d.date_key"),
                F.col("t.transaction_date"),
                F.col("t.amount"),
                F.col("t.currency"),
                F.col("t.transaction_type"),
                F.col("t.channel"),
                F.col("t.status"),
                F.lit(1).cast("integer").alias("transaction_count")
            )
        )

        logger.info("build_dim_transaction completed successfully")

        return df_fact_transactions

    except Exception:
        logger.exception("Error in build_dim_transaction")
        raise