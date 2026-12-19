# Databricks Notebook

## Retail Silver Transformation

This notebook implements PySpark-based data transformation and data quality checks.

### Technologies
- Python
- PySpark
- Apache Spark 4.2.0
- Delta Lake
- Databricks Free Edition

### Implementation
- Raw CSV ingestion
- Column name standardization
- Duplicate and null checks
- Return transaction classification
- Inventory quality validation
- Silver Delta data storage
- Gold analytical aggregations

### Data Volume
- Sales: 125,751 records
- Inventory: 284,755 records

### Note
Spark and Delta Lake transformations were developed in Databricks Free Edition. Azure Data Factory and Azure Data Lake Storage Gen2 were used separately for Bronze ingestion.