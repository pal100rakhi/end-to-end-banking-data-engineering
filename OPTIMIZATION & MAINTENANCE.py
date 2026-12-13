# Databricks notebook source
# MAGIC
# MAGIC %sql
# MAGIC -- Optimize all tables for better performance
# MAGIC OPTIMIZE banking_catalog_new.silver.accounts;
# MAGIC OPTIMIZE banking_catalog_new.silver.transactions;
# MAGIC OPTIMIZE banking_catalog_new.silver.loans;
# MAGIC OPTIMIZE banking_catalog_new.gold.fact_transactions;
# MAGIC OPTIMIZE banking_catalog_new.gold.fact_loans;
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC VACUUM banking_catalog_new.silver.transactions RETAIN 168 HOURS;
# MAGIC VACUUM banking_catalog_new.gold.fact_transactions RETAIN 168 HOURS;
# MAGIC VACUUM banking_catalog_new.bronze.transactions RETAIN 168 HOURS;
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Collect statistics for query optimization
# MAGIC ANALYZE TABLE banking_catalog_new.silver.accounts COMPUTE STATISTICS;
# MAGIC ANALYZE TABLE banking_catalog_new.silver.transactions COMPUTE STATISTICS;
# MAGIC ANALYZE TABLE banking_catalog_new.gold.fact_transactions COMPUTE STATISTICS;
# MAGIC
# MAGIC
# MAGIC