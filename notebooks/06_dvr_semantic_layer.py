# =====================================================
# 06_dvr_semantic_layer.py
# Build DVR_ star-schema tables for Power BI
#
# Tables written (all prefixed DVR_):
#
#   DIMENSIONS
#   DVR_Dim_Date          – calendar spine 2020-01-01 → 2030-12-31
#   DVR_Dim_File          – one row per IFC file with metadata
#   DVR_Dim_Element       – one row per unique element (GlobalId)
#   DVR_Dim_Rule          – already built by 02_morta_rules_sync; read here
#
#   FACTS
#   DVR_Fact_RuleResult   – already built by validators; read here
#   DVR_Fact_FileScore    – aggregated current score per file × rule-category
#
# Does NOT touch the raw Ifc_* or validation result tables.
# Safe to re-run at any time (full overwrite of DVR_ dims + fact aggs).
# =====================================================

from datetime import datetime, date, timezone, timedelta
from pyspark.sql import functions as F, types as T
from pyspark.sql import SparkSession

spark = SparkSession.builder.getOrCreate()
spark.conf.set("spark.sql.shuffle.partitions", "32")

DVR_DIM_DATE      = "DVR_Dim_Date"
DVR_DIM_FILE      = "DVR_Dim_File"
DVR_DIM_ELEMENT   = "DVR_Dim_Element"
DVR_FACT_SCORE    = "DVR_Fact_FileScore"
DVR_FACT_RESULT   = "DVR_Fact_RuleResult"
DVR_DIM_RULE      = "DVR_Dim_Rule"

IFC_ALLFILES      = "ifcproject_allfiles"
IFC_ELEMENTS      = "ifc_elements"
IFC_ELEMENT_PROPS = "ifc_element_properties"

def table_exists(n):
    try: spark.table(n).limit(1).schema; return True
    except: return False


# ======================================================
# 1. DVR_Dim_Date
# ======================================================
print("📅 Building DVR_Dim_Date...")

start_date = date(2020, 1, 1)
end_date   = date(2030, 12, 31)
n_days     = (end_date - start_date).days + 1

date_rows = [(start_date + timedelta(days=i),) for i in range(n_days)]
date_schema = T.StructType([T.StructField("Date", T.DateType(), False)])

dim_date = (
    spark.createDataFrame(date_rows, schema=date_schema)
    .withColumn("DateKey",       F.date_format("Date","yyyyMMdd").cast("int"))
    .withColumn("Year",          F.year("Date"))
    .withColumn("Quarter",       F.quarter("Date"))
    .withColumn("QuarterLabel",  F.concat(F.lit("Q"), F.quarter("Date").cast("string")))
    .withColumn("Month",         F.month("Date"))
    .withColumn("MonthName",     F.date_format("Date","MMMM"))
    .withColumn("MonthShort",    F.date_format("Date","MMM"))
    .withColumn("WeekOfYear",    F.weekofyear("Date"))
    .withColumn("DayOfWeek",     F.dayofweek("Date"))
    .withColumn("DayName",       F.date_format("Date","EEEE"))
    .withColumn("IsWeekend",     F.dayofweek("Date").isin(1, 7))
    .withColumn("YearMonth",     F.date_format("Date","yyyy-MM"))
    .withColumn("YearWeek",      F.concat(F.year("Date").cast("string"),
                                          F.lit("-W"),
                                          F.lpad(F.weekofyear("Date").cast("string"),2,"0")))
    .withColumn("YearQuarter",   F.concat(F.year("Date").cast("string"),
                                          F.lit("-"),
                                          F.concat(F.lit("Q"), F.quarter("Date").cast("string"))))
)

dim_date.write.format("delta").mode("overwrite").option("overwriteSchema","true").saveAsTable(DVR_DIM_DATE)
print(f"   ✅ {DVR_DIM_DATE}: {n_days} rows")


# ======================================================
# 2. DVR_Dim_File
# ======================================================
print("📁 Building DVR_Dim_File...")

allfiles = spark.table(IFC_ALLFILES)

# Latest metadata per file
w_file = F.window_spec = (
    __import__("pyspark.sql", fromlist=["Window"])
    .Window.partitionBy("Source_File").orderBy(F.col("IngestedAtUtc").desc())
)
from pyspark.sql import Window
w_latest = Window.partitionBy("Source_File").orderBy(F.col("IngestedAtUtc").desc())

dim_file = (
    allfiles
    .withColumn("rn", F.row_number().over(w_latest))
    .filter(F.col("rn") == 1).drop("rn")
    .select(
        F.col("Source_File"),
        F.col("Name").alias("File_DisplayName"),
        F.col("Version"),
        F.col("UpdatedBy").alias("LastModifiedBy"),
        F.col("FileUpdateTime"),
        F.col("FileSize").cast("long").alias("FileSizeBytes"),
        F.col("Run_Id").alias("Last_Run_Id"),
        F.col("IngestedAtUtc").alias("Last_Ingested_At"),
        # Discipline from filename: e.g. XX-XX-XX-XX_XX_XX-YYY → token 3 (0-based)
        F.regexp_extract(F.col("Source_File"), r"^(?:[^-]+-){3}([^-_]+)", 1).alias("Discipline_Code"),
        # Project from L1
        F.upper(F.regexp_extract(F.col("Source_File"), r"^[^-]+-[^-]+-[^-]+-([^_]+)_", 1)).alias("L1_Code"),
        # File category: IFC schema version if known
        F.when(F.col("Source_File").contains("IFC4"), F.lit("IFC4"))
         .when(F.col("Source_File").contains("IFC2x3"), F.lit("IFC2x3"))
         .otherwise(F.lit("Unknown")).alias("IFC_Schema"),
    )
)

# Score rollup: overall pass% per file from DVR_Fact_RuleResult
if table_exists(DVR_FACT_RESULT):
    file_score = (
        spark.table(DVR_FACT_RESULT)
        # most recent run per file
        .withColumn("rn", F.row_number().over(
            Window.partitionBy("Source_File","RuleId")
                  .orderBy(F.col("Run_Timestamp").desc())
        ))
        .filter(F.col("rn") == 1).drop("rn")
        .groupBy("Source_File")
        .agg(
            F.count("*").alias("Total_Rules_Applied"),
            F.sum("Score").alias("Total_Score"),
            F.round((F.sum("Score") / F.count("*")) * 100, 1).alias("Overall_Compliance_Pct"),
            F.sum(F.when(F.col("Result") == "FAIL", 1).otherwise(0)).alias("Total_Failures"),
        )
        .withColumn("RAG_Status",
            F.when(F.col("Overall_Compliance_Pct") >= 95, F.lit("GREEN"))
             .when(F.col("Overall_Compliance_Pct") >= 75, F.lit("AMBER"))
             .otherwise(F.lit("RED"))
        )
    )
    dim_file = dim_file.join(file_score, "Source_File", "left")
else:
    dim_file = (dim_file
        .withColumn("Total_Rules_Applied", F.lit(None).cast("long"))
        .withColumn("Total_Score", F.lit(None).cast("long"))
        .withColumn("Overall_Compliance_Pct", F.lit(None).cast("double"))
        .withColumn("Total_Failures", F.lit(None).cast("long"))
        .withColumn("RAG_Status", F.lit(None).cast("string")))

dim_file.write.format("delta").mode("overwrite").option("overwriteSchema","true").saveAsTable(DVR_DIM_FILE)
print(f"   ✅ {DVR_DIM_FILE}: {dim_file.count()} rows")


# ======================================================
# 3. DVR_Dim_Element
# ======================================================
print("🧱 Building DVR_Dim_Element...")

from pyspark.sql import Window as W
w_el = W.partitionBy("ElementKey").orderBy(F.col("IngestedAtUtc").desc())

dim_element = (
    spark.table(IFC_ELEMENTS)
    .withColumn("rn", F.row_number().over(w_el))
    .filter(F.col("rn") == 1).drop("rn")
    .select(
        "ElementKey", "Source_File", "GlobalId", "ExpressID",
        F.col("Name").alias("Element_Name"),
        "Class", "Tag",
        "PredefinedType", "ObjectType",
        "SpaceName", "StoreyName",
        "FacilityName", "FacilityType",
        "SiteName", "ProjectName",
        "X", "Y", "Z",
        "Layers",
        "MaterialSummary",
        "ClassificationSummary",
        "IngestedAtUtc",
    )
)

dim_element.write.format("delta").mode("overwrite").option("overwriteSchema","true").saveAsTable(DVR_DIM_ELEMENT)
print(f"   ✅ {DVR_DIM_ELEMENT}: {dim_element.count()} rows")


# ======================================================
# 4. DVR_Fact_FileScore  (aggregated fact, current state)
# ======================================================
print("📊 Building DVR_Fact_FileScore...")

if not table_exists(DVR_FACT_RESULT):
    print("   ⚠️  DVR_Fact_RuleResult not yet created — skipping DVR_Fact_FileScore")
else:
    # Use only the most-recent result per (Source_File, ElementKey, RuleId)
    w_latest_result = (
        Window.partitionBy("Source_File","ElementKey","RuleId")
              .orderBy(F.col("Run_Timestamp").desc())
    )

    latest_results = (
        spark.table(DVR_FACT_RESULT)
        .withColumn("rn", F.row_number().over(w_latest_result))
        .filter(F.col("rn") == 1).drop("rn")
    )

    # Join rule metadata
    dim_rule = spark.table(DVR_DIM_RULE) if table_exists(DVR_DIM_RULE) else None

    if dim_rule:
        latest_results = latest_results.join(
            F.broadcast(dim_rule.select("RuleId","Category","Severity")),
            "RuleId", "left"
        )
    else:
        latest_results = (
            latest_results
            .withColumn("Category",
                F.when(F.col("RuleId").rlike("^SBN|^FILE"), F.lit("SPATIAL"))
                 .when(F.col("RuleId").startswith("PSET"), F.lit("PSET"))
                 .when(F.col("RuleId").startswith("CAT"),  F.lit("CATALOGUE"))
                 .otherwise(F.lit("OTHER")))
            .withColumn("Severity", F.lit("HARD"))
        )

    # File × Category grain
    fact_file_score = (
        latest_results
        .groupBy("Source_File", "Category")
        .agg(
            F.count("*").alias("Rules_Applied"),
            F.sum("Score").alias("Rules_Passed"),
            F.sum(F.when(F.col("Result") == "FAIL", 1).otherwise(0)).alias("Rules_Failed"),
            F.sum(F.when(F.col("Result") == "UNRESOLVED", 1).otherwise(0)).alias("Rules_Unresolved"),
            F.sum(F.when(F.col("Result") == "NOT_APPLICABLE", 1).otherwise(0)).alias("Rules_NA"),
            F.round(
                F.sum("Score") * 100.0 /
                F.greatest(F.count("*") - F.sum(F.when(F.col("Result") == "NOT_APPLICABLE", 1).otherwise(0)),
                           F.lit(1)),
                1
            ).alias("Score_Pct"),
            F.max("Run_Timestamp").alias("As_Of"),
        )
        .withColumn("RAG",
            F.when(F.col("Score_Pct") >= 95, F.lit("GREEN"))
             .when(F.col("Score_Pct") >= 75, F.lit("AMBER"))
             .otherwise(F.lit("RED")))
    )

    # Also add an ALL-category row
    fact_overall = (
        latest_results
        .groupBy("Source_File")
        .agg(
            F.lit("ALL").alias("Category"),
            F.count("*").alias("Rules_Applied"),
            F.sum("Score").alias("Rules_Passed"),
            F.sum(F.when(F.col("Result") == "FAIL", 1).otherwise(0)).alias("Rules_Failed"),
            F.sum(F.when(F.col("Result") == "UNRESOLVED", 1).otherwise(0)).alias("Rules_Unresolved"),
            F.sum(F.when(F.col("Result") == "NOT_APPLICABLE", 1).otherwise(0)).alias("Rules_NA"),
            F.round(
                F.sum("Score") * 100.0 /
                F.greatest(F.count("*") - F.sum(F.when(F.col("Result") == "NOT_APPLICABLE", 1).otherwise(0)),
                           F.lit(1)),
                1
            ).alias("Score_Pct"),
            F.max("Run_Timestamp").alias("As_Of"),
        )
        .withColumn("RAG",
            F.when(F.col("Score_Pct") >= 95, F.lit("GREEN"))
             .when(F.col("Score_Pct") >= 75, F.lit("AMBER"))
             .otherwise(F.lit("RED")))
    )

    fact_union = fact_file_score.unionByName(fact_overall)
    fact_union.write.format("delta").mode("overwrite").option("overwriteSchema","true").saveAsTable(DVR_FACT_SCORE)
    print(f"   ✅ {DVR_FACT_SCORE}: {fact_union.count()} rows")

print("🎉 DVR semantic layer complete")
print(f"""
Tables ready:
  {DVR_DIM_DATE}     — calendar spine
  {DVR_DIM_FILE}     — file metadata + compliance score
  {DVR_DIM_ELEMENT}  — element dimension
  {DVR_DIM_RULE}     — rule catalogue (from notebook 02)
  {DVR_FACT_SCORE}   — aggregated compliance per file × category
  {DVR_FACT_RESULT}  — grain-level rule results (from validators)
""")
