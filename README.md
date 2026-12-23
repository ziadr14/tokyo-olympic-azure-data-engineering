# Tokyo 2020 Olympics: Azure Data Engineering Project

End-to-end pipeline that ingests Tokyo Olympics CSV data into Azure, cleans and analyzes it with PySpark, and stores the results in a data lake.

## Architecture
Data source → Azure Data Factory → ADLS Gen2 (`raw-data`) → Azure Databricks (PySpark) → ADLS Gen2 (`transformed-data`)

## Tools
Azure Data Factory, ADLS Gen2, Azure Databricks (serverless), PySpark, Unity Catalog

## What the notebook does
1. Reads five CSV files with explicit schemas and per-file encoding detection
2. Trims text, fixes a broken apostrophe and removes exact duplicates
3. Runs data quality checks (empty tables, encoding, totals)
4. Builds gender ratio, medal ranking and medals-per-athlete tables
5. Writes all tables back to the data lake as CSV

## Challenges solved
- `dbutils.fs.mount` is not available on serverless compute, so I used a Unity Catalog external location with an Access Connector (managed identity). No secrets in code.
- Some source files were not UTF-8, which corrupted names such as `Côte d'Ivoire`.

## Repository structure
```
data/raw/        source CSV files
notebooks/       PySpark notebook
adf/             Data Factory pipeline export
images/          architecture diagram and screenshots
```

## Credits
Based on the Tokyo Olympic Azure project tutorial by Darshil Parmar, with my own data quality checks and analytics.
