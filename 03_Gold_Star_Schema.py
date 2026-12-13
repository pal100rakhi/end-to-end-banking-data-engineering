# Databricks notebook source
# Databricks Notebook: 03_Gold_Star_Schema


from pyspark.sql.window import Window
from pyspark.sql.functions import *



# Read Silver tables
customers_silver = spark.table("banking_catalog_new.silver.customers")
accounts_silver = spark.table("banking_catalog_new.silver.accounts")
transactions_silver = spark.table("banking_catalog_new.silver.transactions")
loans_silver = spark.table("banking_catalog_new.silver.loans")
fraud_silver = spark.table("banking_catalog_new.silver.fraud_alerts")
atm_silver = spark.table("banking_catalog_new.silver.atm_transactions")
branches_silver = spark.table("banking_catalog_new.silver.branches")


# Create Dim_Customers with SCD Type 2
dim_customers = customers_silver \
    .withColumn("customer_sk", monotonically_increasing_id()) \
    .withColumn("effective_date", current_date()) \
    .withColumn("end_date", lit("9999-12-31").cast("date")) \
    .withColumn("is_current", lit(True)) \
    .withColumn("full_name", concat(col("name"), lit(" (ID: "), col("customer_id"), lit(")"))) \
    .withColumn("age", datediff(current_date(), col("dob")) / 365.25) \
    .withColumn("age_group", 
        when(col("age") < 30, "Young")
        .when(col("age") < 50, "Middle")
        .otherwise("Senior"))


# Write to Gold
dim_customers.write.format("delta") \
    .mode("overwrite") \
    .save("abfss://gold@stbankinglake00.dfs.core.windows.net/dim_customers")


print(f"✅ Dim_Customers: {dim_customers.count()} records")

# COMMAND ----------

# Create Dim_Accounts
dim_accounts = accounts_silver \
    .withColumn("account_sk", monotonically_increasing_id()) \
    .withColumn("effective_date", current_date()) \
    .withColumn("is_current", lit(True)) \
    .withColumn("account_age_days", datediff(current_date(), col("date"))) \
    .withColumn("balance_category",
        when(col("amount") < 10000, "Low")
        .when(col("amount") < 50000, "Medium")
        .otherwise("High"))


# Write to Gold
dim_accounts.write.format("delta") \
    .mode("overwrite") \
    .save("abfss://gold@stbankinglake00.dfs.core.windows.net/dim_accounts")


print(f"✅ Dim_Accounts: {dim_accounts.count()} records")

# COMMAND ----------

# Create Date Dimension (2020-2025)
def create_date_dimension(start_date, end_date):
    dates = spark.sql(f"""
        SELECT EXPLODE(SEQUENCE(
            TO_DATE('{start_date}'), 
            TO_DATE('{end_date}'), 
            INTERVAL 1 DAY
        )) AS date
    """)
    
    date_dim = dates.select(
        col("date"),
        year("date").alias("year"),
        quarter("date").alias("quarter"),
        month("date").alias("month"),
        dayofmonth("date").alias("day"),
        dayofweek("date").alias("day_of_week"),
        date_format("date", "EEEE").alias("day_name"),
        date_format("date", "MMMM").alias("month_name"),
        when(dayofweek("date").isin([1, 7]), "Weekend").otherwise("Weekday").alias("weekday_indicator")
    ).withColumn("date_sk", monotonically_increasing_id())
    
    return date_dim


date_dim_df = create_date_dimension("2020-01-01", "2025-12-31")


date_dim_df.write.format("delta") \
    .mode("overwrite") \
    .save("abfss://gold@stbankinglake00.dfs.core.windows.net/dim_date")


print(f"✅ Dim_Date: {date_dim_df.count()} records")

# COMMAND ----------

# Create Fact_Transactions with surrogate keys
fact_transactions = transactions_silver \
    .join(dim_accounts.select("account_id", "account_sk"), "account_id", "left") \
    .join(dim_customers.select("customer_id", "customer_sk"), "customer_id", "left") \
    .join(date_dim_df.select("date", "date_sk"), transactions_silver["date"] == date_dim_df["date"], "left") \
    .select(
        "transaction_id",
        "customer_sk",
        "account_sk",
        "date_sk",
        "amount",
        "status",
        col("type").alias("transaction_type"),
        "branch",
        "remarks",
        "flag",
        "year",
        "month",
        "quarter"
    )


# Write to Gold
fact_transactions.write.format("delta") \
    .mode("overwrite") \
    .save("abfss://gold@stbankinglake00.dfs.core.windows.net/fact_transactions")


print(f"✅ Fact_Transactions: {fact_transactions.count()} records")

# COMMAND ----------

# Create Fact_Loans
fact_loans = loans_silver \
    .join(dim_accounts.select("account_id", "account_sk"), "account_id", "left") \
    .join(dim_customers.select("customer_id", "customer_sk"), "customer_id", "left") \
    .join(date_dim_df.select("date", "date_sk"), loans_silver["date"] == date_dim_df["date"], "left") \
    .select(
        "loan_id",
        "customer_sk",
        "account_sk",
        "date_sk",
        "amount",
        "status",
        col("type").alias("loan_type"),
        "branch",
        "remarks",
        "flag"
    )


# Write to Gold
fact_loans.write.format("delta") \
    .mode("overwrite") \
    .save("abfss://gold@stbankinglake00.dfs.core.windows.net/fact_loans")


print(f"✅ Fact_Loans: {fact_loans.count()} records")

# COMMAND ----------

# Create Fact_Fraud_Alerts
fact_fraud = fraud_silver \
    .join(dim_customers.select("customer_id", "customer_sk"), "customer_id", "left") \
    .join(dim_accounts.select("account_id", "account_sk"), "account_id", "left") \
    .join(date_dim_df.select("date", "date_sk"), fraud_silver["date"] == date_dim_df["date"], "left") \
    .select(
        "alert_id",
        "customer_sk",
        "account_sk",
        "date_sk",
        "amount",
        "status",
        col("type").alias("alert_type"),
        "branch",
        "remarks",
        "flag",
        "is_high_risk"
    )


# Write to Gold
fact_fraud.write.format("delta") \
    .mode("overwrite") \
    .save("abfss://gold@stbankinglake00.dfs.core.windows.net/fact_fraud_alerts")


print(f"✅ Fact_Fraud_Alerts: {fact_fraud.count()} records")

# COMMAND ----------

