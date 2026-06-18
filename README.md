# Healthcare Patient360 ETL Pipeline using SCD Type 1

## Project Overview

This project demonstrates an end-to-end ETL pipeline built on Databricks using the Medallion Architecture (Bronze, Silver, Gold) and Delta Lake.

The pipeline processes healthcare patient data and implements SCD Type 1 logic to maintain the latest patient information.

## Architecture

Source Files → Databricks Volume → Bronze Layer → Silver Layer → Gold Layer → SCD Type 1 Merge → Audit Logging → Reporting

## Technologies Used

* Databricks
* PySpark
* Delta Lake
* SQL
* Unity Catalog
* Delta Tables

## Project Structure

healthcare-patient360-etl-scdtype1-databricks/

* notebooks/

  * 01\_Bronze\_Patients.py
  * 02\_Silver\_Transformations.py
  * 03\_Gold\_SCD1.py
  * 04\_Audit\_Logging.py
* data/

  * patients\_day1.csv
  * patients\_day2.csv
* screenshots/

  * bronze\_table.png
  * silver table.png
  * merge\_query.png
  * gold\_table.png
  * audit\_log.png
* architecture/

  * architecture\_diagram.png

## Bronze Layer

* Reads raw patient files.
* Adds ingestion timestamp.
* Adds source file information.
* Stores raw data in Delta tables.

## Silver Layer

* Removes duplicate records.
* Removes invalid records.
* Standardizes patient names.
* Performs data quality checks.

## Gold Layer

* Creates Patient360 master dataset.
* Implements SCD Type 1 merge logic.
* Updates existing records.
* Inserts new patient records.

## Audit Logging

Captures:

* Table Name
* Record Count
* Status
* Load Time

## SCD Type 1 Logic

When a patient record changes:

* Existing record is overwritten.
* Historical values are not maintained.
* Latest information is always available.

## Author

Sushanth Reddy

Aspiring Data Engineer | Databricks | PySpark | SQL | Delta Lake

