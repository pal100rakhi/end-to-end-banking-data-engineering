# end-to-end-banking-data-engineering
End-to-end Banking Data Engineering project using Azure Databricks, ADLS Gen2, PySpark, Delta Lake and Spark SQL. Implementing Medallion Architecture (Bronze → Silver → Gold) to process banking data and generate business insights.
# End-to-End Banking Data Engineering Project

## Project Overview

This project demonstrates an end-to-end banking data engineering pipeline using Azure Data Lake Storage Gen2 (ADLS Gen2), Azure Databricks, PySpark, Delta Lake and Spark SQL.

The project processes 10 banking datasets through Medallion Architecture (Raw → Bronze → Silver → Gold) and prepares structured data for business analytics and reporting.

## Technologies Used

- Azure Data Lake Storage Gen2 (ADLS Gen2)
- Azure Databricks
- Apache Spark / PySpark
- Delta Lake
- Unity Catalog
- Spark SQL
- Azure Synapse Analytics
- Azure DevOps
- Git / GitHub

## Banking Datasets

The project covers 10 banking datasets:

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

## Data Pipeline Architecture

**Raw → Bronze → Silver → Gold → Analytics**

### Bronze Layer
- Ingest raw banking datasets.
- Store ingested data in Delta tables.

### Silver Layer
- Clean and standardize banking data.
- Perform data transformations.
- Create structured Silver tables.

### Gold Layer
- Prepare analytics-ready datasets.
- Build fact and dimension tables.
- Apply dimensional modeling concepts.

## Databricks and Unity Catalog

- Databricks Workspace and Compute
- Catalog and Schema Management
- Storage Credentials
- External Locations
- Delta Table Management
- Data Governance

## Data Processing and Transformation

- PySpark DataFrames
- Data Cleansing
- Data Standardization
- Data Enrichment
- Spark SQL
- Window Functions

## Data Modeling

- Star Schema
- Fact Tables
- Dimension Tables
- Slowly Changing Dimension (SCD Type 2)

## SQL Business Analytics

Example business questions:

- Which customers have the most banking products?
- Which customers have multiple accounts?
- What are the loan distribution trends?
- Which branches have higher transaction activity?
- How can fraud alerts be analyzed?

SQL concepts:
- Joins
- Aggregations
- COUNT DISTINCT
- Window Functions
- Ranking
- Business KPIs

## Analytics and Deployment

- Azure Synapse Analytics
- Azure DevOps
- Git and Source Control
- CI/CD Concepts

## Repository Structure

```text
end-to-end-banking-data-engineering/
│
├── README.md
├── architecture/
├── notebooks/
├── sql/
├── data_model/
├── screenshots/
└── .gitignore
```

## Project Status

Work in Progress – Building and documenting the banking data engineering pipeline, transformations and business analytics.
