# Banking Data Engineering Project – Documentation

## 1. Project Overview

This project demonstrates an end-to-end banking data engineering solution using Azure Databricks, Azure Data Lake Storage Gen2, PySpark, Delta Lake and Spark SQL.

The objective is to process banking datasets, transform raw data into structured and analytics-ready tables, and support business reporting.

## 2. Technologies Used

- Azure Data Lake Storage Gen2
- Azure Databricks
- PySpark
- Apache Spark
- Delta Lake
- Unity Catalog
- Spark SQL
- GitHub

## 3. Banking Datasets

The project works with the following datasets:

1. Customers
2. Accounts
3. Transactions
4. Loans
5. Credit Cards
6. ATM Transactions
7. Fraud Alerts
8. KYC Documents
9. Branches
10. Employees

## 4. Medallion Architecture

The project follows the Medallion Architecture:

**Raw → Bronze → Silver → Gold**

- **Raw:** Source banking data stored in ADLS Gen2.
- **Bronze:** Ingested data stored in Delta tables.
- **Silver:** Cleaned and transformed data.
- **Gold:** Business-ready tables designed for analytics.

## 5. Notebook Details

### Silver Layer
Covers banking data cleansing, transformations and creation of Silver Delta tables.

### Gold Table Creation
Covers creation of Gold Layer tables for business analytics.

### Gold Star Schema
Covers dimensional modeling using fact and dimension tables.

### Optimization and Maintenance
Covers Delta Lake optimization and maintenance concepts.

## 6. Data Modeling and Analytics

The project covers:
- Star Schema
- Fact and Dimension Tables
- SQL Joins
- Aggregations
- Window Functions
- Business KPIs

## 7. Project Repository

The implementation notebooks are available in the `notebooks/` folder.

## 8. Project Objective

To demonstrate practical data engineering skills, including data ingestion, transformation, data modeling, Delta Lake management and analytics using Azure Databricks.
