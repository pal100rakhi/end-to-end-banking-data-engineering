# Databricks notebook source
# MAGIC %sql
# MAGIC CREATE EXTERNAL LOCATION IF NOT EXISTS raw_location_new
# MAGIC URL 'abfss://raw@stbankinglake00.dfs.core.windows.net/'
# MAGIC WITH (STORAGE CREDENTIAL banking_credential01);
# MAGIC
# MAGIC CREATE EXTERNAL LOCATION IF NOT EXISTS bronze_location_new
# MAGIC URL 'abfss://bronze@stbankinglake00.dfs.core.windows.net/'
# MAGIC WITH (STORAGE CREDENTIAL banking_credential01);
# MAGIC
# MAGIC CREATE EXTERNAL LOCATION IF NOT EXISTS silver_location_new
# MAGIC URL 'abfss://silver@stbankinglake00.dfs.core.windows.net/'
# MAGIC WITH (STORAGE CREDENTIAL banking_credential01);
# MAGIC
# MAGIC CREATE EXTERNAL LOCATION IF NOT EXISTS gold_location_new
# MAGIC URL 'abfss://gold@stbankinglake00.dfs.core.windows.net/'
# MAGIC WITH (STORAGE CREDENTIAL banking_credential01);

# COMMAND ----------

spark.sql("DESCRIBE EXTERNAL LOCATION raw_location")

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE CATALOG banking_catalog_new
# MAGIC MANAGED LOCATION 'abfss://bronze@stbankinglake00.dfs.core.windows.net/';
# MAGIC
# MAGIC CREATE SCHEMA banking_catalog_new.raw
# MAGIC MANAGED LOCATION 'abfss://raw@stbankinglake00.dfs.core.windows.net/';
# MAGIC
# MAGIC CREATE SCHEMA banking_catalog_new.bronze
# MAGIC MANAGED LOCATION 'abfss://bronze@stbankinglake00.dfs.core.windows.net/';
# MAGIC
# MAGIC CREATE SCHEMA banking_catalog_new.silver
# MAGIC MANAGED LOCATION 'abfss://silver@stbankinglake00.dfs.core.windows.net/';
# MAGIC
# MAGIC CREATE SCHEMA banking_catalog_new.gold
# MAGIC MANAGED LOCATION 'abfss://gold@stbankinglake00.dfs.core.windows.net/';
# MAGIC

# COMMAND ----------

# Databricks Notebook: 01_Bronze_Ingestion


# Read all CSV files from raw container
raw_path = "abfss://raw@stbankinglake00.dfs.core.windows.net/"


accounts_df = spark.read.option("header", True).option("inferSchema", True).csv(f"{raw_path}accounts.csv")
atm_df = spark.read.option("header", True).option("inferSchema", True).csv(f"{raw_path}atm_transactions.csv")
branches_df = spark.read.option("header", True).option("inferSchema", True).csv(f"{raw_path}branches.csv")
credit_cards_df = spark.read.option("header", True).option("inferSchema", True).csv(f"{raw_path}credit_cards.csv")
customers_df = spark.read.option("header", True).option("inferSchema", True).csv(f"{raw_path}customers.csv")
employees_df = spark.read.option("header", True).option("inferSchema", True).csv(f"{raw_path}employees.csv")
fraud_df = spark.read.option("header", True).option("inferSchema", True).csv(f"{raw_path}fraud_alerts.csv")
kyc_df = spark.read.option("header", True).option("inferSchema", True).csv(f"{raw_path}kyc_documents.csv")
loans_df = spark.read.option("header", True).option("inferSchema", True).csv(f"{raw_path}loans.csv")
transactions_df = spark.read.option("header", True).option("inferSchema", True).csv(f"{raw_path}transactions.csv")


print("✅All CSV files loaded successfully")

# COMMAND ----------

# Write each DataFrame as Delta table in Bronze layer
bronze_path = "abfss://bronze@stbankinglake00.dfs.core.windows.net/"


# Accounts
accounts_df.write.format("delta").mode("overwrite").save(f"{bronze_path}accounts")


# ATM Transactions
atm_df.write.format("delta").mode("overwrite").save(f"{bronze_path}atm_transactions")


# Branches
branches_df.write.format("delta").mode("overwrite").save(f"{bronze_path}branches")


# Credit Cards
credit_cards_df.write.format("delta").mode("overwrite").save(f"{bronze_path}credit_cards")


# Customers
customers_df.write.format("delta").mode("overwrite").save(f"{bronze_path}customers")


# Employees
employees_df.write.format("delta").mode("overwrite").save(f"{bronze_path}employees")


# Fraud Alerts
fraud_df.write.format("delta").mode("overwrite").save(f"{bronze_path}fraud_alerts")


# KYC Documents
kyc_df.write.format("delta").mode("overwrite").save(f"{bronze_path}kyc_documents")


# Loans
loans_df.write.format("delta").mode("overwrite").save(f"{bronze_path}loans")


# Transactions
transactions_df.write.format("delta").mode("overwrite").save(f"{bronze_path}transactions")


print("✅ All tables written to Bronze layer!")

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE banking_catalog_new.bronze.accounts
# MAGIC USING DELTA
# MAGIC LOCATION 'abfss://bronze@stbankinglake00.dfs.core.windows.net/accounts';
# MAGIC
# MAGIC CREATE TABLE banking_catalog_new.bronze.atm_transactions
# MAGIC USING DELTA
# MAGIC LOCATION 'abfss://bronze@stbankinglake00.dfs.core.windows.net/atm_transactions';
# MAGIC
# MAGIC CREATE TABLE banking_catalog_new.bronze.branches
# MAGIC USING DELTA
# MAGIC LOCATION 'abfss://bronze@stbankinglake00.dfs.core.windows.net/branches';
# MAGIC
# MAGIC CREATE TABLE banking_catalog_new.bronze.credit_cards
# MAGIC USING DELTA
# MAGIC LOCATION 'abfss://bronze@stbankinglake00.dfs.core.windows.net/credit_cards';
# MAGIC
# MAGIC CREATE TABLE banking_catalog_new.bronze.customers
# MAGIC USING DELTA
# MAGIC LOCATION 'abfss://bronze@stbankinglake00.dfs.core.windows.net/customers';
# MAGIC
# MAGIC CREATE TABLE banking_catalog_new.bronze.employees
# MAGIC USING DELTA
# MAGIC LOCATION 'abfss://bronze@stbankinglake00.dfs.core.windows.net/employees';
# MAGIC
# MAGIC CREATE TABLE banking_catalog_new.bronze.fraud_alerts
# MAGIC USING DELTA
# MAGIC LOCATION 'abfss://bronze@stbankinglake00.dfs.core.windows.net/fraud_alerts';
# MAGIC
# MAGIC CREATE TABLE banking_catalog_new.bronze.kyc_documents
# MAGIC USING DELTA
# MAGIC LOCATION 'abfss://bronze@stbankinglake00.dfs.core.windows.net/kyc_documents';
# MAGIC
# MAGIC CREATE TABLE banking_catalog_new.bronze.loans
# MAGIC USING DELTA
# MAGIC LOCATION 'abfss://bronze@stbankinglake00.dfs.core.windows.net/loans';
# MAGIC
# MAGIC CREATE TABLE banking_catalog_new.bronze.transactions
# MAGIC USING DELTA
# MAGIC LOCATION 'abfss://bronze@stbankinglake00.dfs.core.windows.net/transactions';

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW TABLES IN banking_catalog_new.bronze;