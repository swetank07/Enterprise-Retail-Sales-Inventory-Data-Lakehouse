\# Enterprise Retail Sales \& Inventory Data Lakehouse



\## Project Overview

An end-to-end retail data engineering project that processes sales and inventory datasets through data cleaning, validation, transformation, and SQL analytics.



The current implementation uses a local data pipeline built with Python, Pandas, and DuckDB.



\## Dataset

\*\*Retail Transactions and Stocks Data\*\*



Source: https://data.mendeley.com/datasets/27x8mjm8k4/1



Dataset includes:

\- 125,751 sales records

\- 284,755 inventory records

\- 40 stores

\- 2,326 products

\- 30 suppliers



\## Technologies Used

\- Python

\- Pandas

\- SQL

\- DuckDB

\- CSV

\- Git and GitHub



\## Architecture



Raw Data  

↓  

Data Quality Checks  

↓  

Processed Data  

↓  

Silver Transformation  

↓  

Gold Transformation  

↓  

DuckDB SQL Analytics  

↓  

Business Reports



\## Key Engineering Features

\- Duplicate record detection

\- Missing-value validation

\- Date validation

\- Negative sales and return analysis

\- Inventory anomaly detection

\- Exception reporting

\- Automated pipeline execution

\- Execution logging

\- SQL-based business analytics



\## Data Quality Findings

\- 7,491 negative sales records identified for return analysis.

\- 1,380 negative inventory quantity records flagged.

\- 4 records with negative quantity and positive stock cost investigated.

\- No repeated inventory business keys found.



\## Gold Analytics

Eight SQL reports generated:

1\. Monthly Sales Analysis

2\. Month-over-Month Sales Growth

3\. Return Analysis

4\. Store Performance Ranking

5\. Top 10 Products

6\. Top Products by Quantity

7\. Inventory Valuation

8\. Inventory Value Difference



\## Pipeline Execution



Run the complete local pipeline:



```bash

python src/run\_pipeline.py

```



\## Project Status

The local Python, Pandas, and DuckDB implementation is completed.



Azure Data Factory, Azure Data Lake Storage Gen2, Azure Databricks, PySpark, and Delta Lake implementation are planned as future enhancements.



\## Data Disclaimer

This project uses a publicly available retail dataset. It does not use internal P\&G data.

