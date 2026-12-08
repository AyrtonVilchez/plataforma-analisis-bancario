import logging

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window

logger = logging.getLogger(__name__)

def build_agg_monthly_transactions(
    df_fact: DataFrame,
    df_date: DataFrame
) -> DataFrame:
    """
    Construye la agregación mensual de transacciones completadas.
    """

    logger.info("Starting build_agg_monthly_transactions")

    try:
        df_agg = (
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

        logger.info(
            "build_agg_monthly_transactions completed successfully"
        )

        return df_agg

    except Exception:
        logger.exception(
            "Error in build_agg_monthly_transactions"
        )
        raise

def build_agg_transaction_status(df_fact: DataFrame) -> DataFrame:
    """
    Construye la agregación de transacciones por moneda y estado.
    """

    logger.info("Starting build_agg_transaction_status")

    try:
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

        df_result = (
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

        logger.info(
            "build_agg_transaction_status completed successfully"
        )

        return df_result

    except Exception:
        logger.exception("Error in build_agg_transaction_status")
        raise

def build_agg_transaction_type(df_fact: DataFrame) -> DataFrame:
    """
    Construye la agregación de transacciones completadas
    por tipo de transacción y moneda.
    """

    logger.info("Starting build_agg_transaction_type")

    try:
        df_agg = (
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

        logger.info(
            "build_agg_transaction_type completed successfully"
        )

        return df_agg

    except Exception:
        logger.exception("Error in build_agg_transaction_type")
        raise


def build_agg_channel_performance(df_fact: DataFrame) -> DataFrame:
    """
    Construye la agregación de rendimiento por canal y moneda,
    considerando únicamente transacciones completadas.
    """

    logger.info("Starting build_agg_channel_performance")

    
    try:
        df_agg = (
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

        logger.info(
            "build_agg_channel_performance completed successfully"
        )

        return df_agg
    
    except Exception:
        logger.exception("Error in build_agg_channel_performance")
        raise
            


def build_agg_customer_multichannel(df_fact: DataFrame) -> DataFrame:
    """
    Construye la agregación multicanal por cliente y moneda,
    considerando únicamente transacciones completadas.
    """

    logger.info("Starting build_agg_customer_multichannel")

    try:
        df_agg = (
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

        logger.info(
            "build_agg_customer_multichannel completed successfully"
        )

        return df_agg
    
    except Exception:
        logger.exception("Error in build_agg_customer_multichannel")
        raise
