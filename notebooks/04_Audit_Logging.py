# ---------------------------------------------
# Healthcare Patient360 ETL Pipeline
# Audit Logging
# ---------------------------------------------

from pyspark.sql.functions import current_timestamp, col
from pyspark.sql.types import IntegerType

# Create Audit Table

spark.sql("""

CREATE TABLE IF NOT EXISTS healthcare_dw.patient360.audit_log (

table_name STRING,
record_count INT,
status STRING,
load_time TIMESTAMP

)

""")

# Read Gold Table

gold_df = spark.table(
    "healthcare_dw.patient360.gold_patient360"
)

# Count Records

record_count = gold_df.count()

# Create Audit Record

audit_df = spark.createDataFrame(
    [
        (
            "gold_patient360",
            int(record_count),
            "SUCCESS"
        )
    ],
    [
        "table_name",
        "record_count",
        "status"
    ]
)

audit_df = audit_df.withColumn(
    "record_count",
    col("record_count").cast(IntegerType())
)

audit_df = audit_df.withColumn(
    "load_time",
    current_timestamp()
)

display(audit_df)

# Insert Audit Record

audit_df.write.format("delta") \
    .mode("append") \
    .saveAsTable(
        "healthcare_dw.patient360.audit_log"
    )

# Verify Audit Table

display(
    spark.table(
        "healthcare_dw.patient360.audit_log"
    )
)

# Delta Optimization

spark.sql("""

OPTIMIZE healthcare_dw.patient360.gold_patient360

""")s