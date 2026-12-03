
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window


def build_agg_monthly_transactions(
    df_fact: DataFrame,
    df_date: DataFrame
) -> DataFrame:
    """
    Construye la agregación mensual de transacciones completadas.
    """

    return (
        df_fact
        .filter(F.col("status") == "COMPLETED")
        .join(
            df_date,
            df_fact["date_key"] == df_date["date_key"],
            "inner"
        )
        .groupBy(
            df_date["year"],
            df_date["month"],
            df_date["month_name"],
            df_fact["currency"]
        )
        .agg(
            F.sum("transaction_count").alias("total_transactions"),
            F.sum("amount").alias("total_amount"),
            F.avg("amount").alias("average_amount"),
            F.countDistinct("customer_key").alias("active_customers")
        )
        .orderBy("year", "month", "currency")
    )


def build_agg_transaction_status(df_fact: DataFrame) -> DataFrame:
    """
    Construye la agregación de transacciones por moneda y estado.
    """

    df_agg = (
        df_fact
        .groupBy("currency", "status")
        .agg(
            F.sum("transaction_count").alias("total_transactions"),
            F.sum("amount").alias("total_amount"),
            F.avg("amount").alias("average_amount"),
            F.countDistinct("customer_key").alias("active_customers"),
            F.countDistinct("account_key").alias("active_accounts"),
            F.countDistinct("branch_key").alias("active_branches")
        )
    )

    window_currency = Window.partitionBy("currency")

    return (
        df_agg
        .withColumn(
            "currency_total_transactions",
            F.sum("total_transactions").over(window_currency)
        )
        .withColumn(
            "status_share_pct",
            F.round(
                F.col("total_transactions")
                / F.col("currency_total_transactions") * 100,
                2
            )
        )
        .orderBy("currency", "status")
    )


def build_agg_transaction_type(df_fact: DataFrame) -> DataFrame:
    """
    Construye la agregación de transacciones completadas
    por tipo de transacción y moneda.
    """

    return (
        df_fact
        .filter(F.col("status") == "COMPLETED")
        .groupBy("transaction_type", "currency")
        .agg(
            F.sum("transaction_count").alias("total_transactions"),
            F.sum("amount").alias("total_amount"),
            F.avg("amount").alias("average_amount"),
            F.min("amount").alias("minimum_amount"),
            F.max("amount").alias("maximum_amount"),
            F.countDistinct("customer_key").alias("active_customers"),
            F.countDistinct("account_key").alias("active_accounts")
        )
        .orderBy("transaction_type", "currency")
    )


def build_agg_channel_performance(df_fact: DataFrame) -> DataFrame:
    """
    Construye la agregación de rendimiento por canal y moneda,
    considerando únicamente transacciones completadas.
    """

    return (
        df_fact
        .filter(F.col("status") == "COMPLETED")
        .groupBy("channel", "currency")
        .agg(
            F.sum("transaction_count").alias("total_transactions"),
            F.sum("amount").alias("total_amount"),
            F.avg("amount").alias("average_amount"),
            F.countDistinct("customer_key").alias("active_customers"),
            F.countDistinct("account_key").alias("active_accounts"),
            F.countDistinct("branch_key").alias("active_branches")
        )
        .orderBy("channel", "currency")
    )


def build_agg_customer_multichannel(df_fact: DataFrame) -> DataFrame:
    """
    Construye la agregación multicanal por cliente y moneda,
    considerando únicamente transacciones completadas.
    """

    return (
        df_fact
        .filter(F.col("status") == "COMPLETED")
        .groupBy("customer_key", "currency")
        .agg(
            F.countDistinct("channel").alias("channels_used"),
            F.sum("transaction_count").alias("total_transactions"),
            F.countDistinct("account_key").alias("active_accounts"),
            F.countDistinct("branch_key").alias("active_branches")
        )
    )
