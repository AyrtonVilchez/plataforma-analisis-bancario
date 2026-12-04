
"""
Configuración central del proyecto Banking Analytics Platform.
"""

# ============================================================
# UNITY CATALOG
# ============================================================

CATALOG = "banco"
SCHEMA = "banking_analytics"

DATABASE = f"{CATALOG}.{SCHEMA}"


# ============================================================
# RAW DATA
# ============================================================

RAW_VOLUME = f"/Volumes/{CATALOG}/{SCHEMA}/banking_files"


# ============================================================
# TABLE UTILITIES
# ============================================================

def table_name(table: str) -> str:
    """
    Devuelve el nombre completo de una tabla Unity Catalog.
    """
    return f"{DATABASE}.{table}"


# ============================================================
# BRONZE TABLES
# ============================================================

BRONZE_TABLES = {
    "branches": table_name("bronze_branches"),
    "customers": table_name("bronze_customers"),
    "accounts": table_name("bronze_accounts"),
    "transactions": table_name("bronze_transactions")
}


# ============================================================
# SILVER TABLES
# ============================================================

SILVER_TABLES = {
    "branches": table_name("silver_branches"),
    "customers": table_name("silver_customers"),
    "accounts": table_name("silver_accounts"),
    "transactions": table_name("silver_transactions")
}


# ============================================================
# GOLD DIMENSIONAL TABLES
# ============================================================

GOLD_DIMENSIONAL_TABLES = {
    "dim_customer": table_name("dim_customer"),
    "dim_account": table_name("dim_account"),
    "dim_branch": table_name("dim_branch"),
    "dim_date": table_name("dim_date"),
    "fact_transactions": table_name("fact_transactions")
}


# ============================================================
# GOLD ANALYTICS TABLES
# ============================================================

GOLD_ANALYTICS_TABLES = {
    "agg_monthly_transactions": table_name("agg_monthly_transactions"),
    "agg_transaction_status": table_name("agg_transaction_status"),
    "agg_transaction_type": table_name("agg_transaction_type"),
    "agg_channel_performance": table_name("agg_channel_performance"),
    "agg_customer_multichannel": table_name("agg_customer_multichannel")
}

# ============================================================
# QUARANTINE TABLES
# ============================================================

QUARANTINE_TABLES = {
    "branches": table_name("quarantine_branches"),
    "customers": table_name("quarantine_customers"),
    "accounts": table_name("quarantine_accounts"),
    "transactions": table_name("quarantine_transactions")
}

# ============================================================
# AUDIT TABLES
# ============================================================

AUDIT_TABLES = {
    "quality_audit": table_name("data_quality_audit")
}