# ---------------------------------------------
# Healthcare Patient360 ETL Pipeline
# Bronze Layer
# ---------------------------------------------

from pyspark.sql.functions import current_timestamp, lit

# Read Raw Patient File

patients_df = spark.read.format("csv") \
    .option("header", "true") \
    .option("inferSchema", "true") \
    .load(
        "/Volumes/healthcare_dw/patient360/raw_volume/patients_day1.csv"
    )

# Add Audit Columns

bronze_df = patients_df \
    .withColumn(
        "ingestion_time",
        current_timestamp()
    ) \
    .withColumn(
        "source_file",
        lit("patients_day1.csv")
    )

# View Bronze Data

display(bronze_df)

# Save Bronze Table

bronze_df.write.format("delta") \
    .mode("overwrite") \
    .saveAsTable(
        "healthcare_dw.patient360.bronze_patients"
    )

# Verify Bronze Table

display(
    spark.table(
        "healthcare_dw.patient360.bronze_patients"
    )
)