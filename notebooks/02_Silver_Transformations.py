# ---------------------------------------------
# Healthcare Patient360 ETL Pipeline
# Silver Layer
# ---------------------------------------------

from pyspark.sql.functions import upper, trim, length

# Read Bronze Table

bronze_df = spark.table(
    "healthcare_dw.patient360.bronze_patients"
)

display(bronze_df)

# Remove Null Patient IDs

silver_df = bronze_df.filter(
    bronze_df.patient_id.isNotNull()
)

# Remove Duplicate Records

silver_df = silver_df.dropDuplicates(
    ["patient_id"]
)

# Standardize Patient Names

silver_df = silver_df.withColumn(
    "name",
    upper(trim(silver_df.name))
)

# Validate Phone Numbers

silver_df = silver_df.filter(
    length("phone") == 10
)

display(silver_df)

# Save Silver Table

silver_df.write.format("delta") \
    .mode("overwrite") \
    .saveAsTable(
        "healthcare_dw.patient360.silver_patients"
    )

# Verify Silver Table

display(
    spark.table(
        "healthcare_dw.patient360.silver_patients"
    )
)