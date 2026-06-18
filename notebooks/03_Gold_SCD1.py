# ---------------------------------------------
# Healthcare Patient360 ETL Pipeline
# Gold Layer + SCD Type 1
# ---------------------------------------------

# Read Silver Table

silver_df = spark.table(
    "healthcare_dw.patient360.silver_patients"
)

display(silver_df)

# Initial Gold Load

silver_df.write.format("delta") \
    .mode("overwrite") \
    .saveAsTable(
        "healthcare_dw.patient360.gold_patient360"
    )

# Read Incremental Patient File

updates_df = spark.read.format("csv") \
    .option("header", "true") \
    .option("inferSchema", "true") \
    .load(
        "/Volumes/healthcare_dw/patient360/raw_volume/patients_day2.csv"
    )

display(updates_df)

# Create Temporary View

updates_df.createOrReplaceTempView(
    "patient_updates"
)

# SCD Type 1 Merge

spark.sql("""

MERGE INTO healthcare_dw.patient360.gold_patient360 AS target
USING patient_updates AS source
ON target.patient_id = source.patient_id

WHEN MATCHED THEN
UPDATE SET
target.name = source.name,
target.city = source.city,
target.phone = source.phone,
target.insurance_provider = source.insurance_provider,
target.blood_group = source.blood_group

WHEN NOT MATCHED THEN
INSERT (
patient_id,
name,
city,
phone,
insurance_provider,
blood_group
)
VALUES (
source.patient_id,
source.name,
source.city,
source.phone,
source.insurance_provider,
source.blood_group
)

""")

# Verify Final Gold Table

display(
    spark.table(
        "healthcare_dw.patient360.gold_patient360"
    )
)