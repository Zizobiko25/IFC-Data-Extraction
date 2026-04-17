# =====================================================
# 05_validate_catalogue.py
# Component catalogue validator → DVR_Fact_RuleResult
#
# Rule IDs emitted (one row per element per rule):
#   CAT.EXISTS         – element Name exists in catalogue
#   CAT.LAYER_MATCH    – element Layers match catalogue Layer
#   CAT.IFC_CLASS      – IFC class matches catalogue (no IfcElementProxy)
#   CAT.UNICLASS       – ClassificationSummary matches cleansed catalogue Uniclass
#   CAT.ASSET_CLASS    – LTC.AssetClass matches catalogue asset_class
#   CAT.ASSET_CODE     – LTC.AssetCode  matches catalogue asset_code
#   CAT.ASSET_NAME     – LTC.AssetName  matches catalogue asset_name
#   CAT.ASSET_SUBCLASS – LTC.AssetSubClass matches catalogue asset_subclass
#
# Also writes helper tables (unchanged names, non-DVR_ prefix) so the
# legacy catalogue-check logic keeps working:
#   ifc_element_component_catalogue_checks
#   ifc_element_component_catalogue_checks_summary
#   component_catalogue_issues
# =====================================================

import re, uuid
from datetime import datetime, timezone
from pyspark.sql import functions as F
from pyspark.sql import types as T
from delta.tables import DeltaTable

FORCE_FULL      = False
RUN_ID          = str(uuid.uuid4())
RUN_STARTED     = datetime.now(timezone.utc)

ELEMENT_TABLE   = "ifc_elements"
PROPS_TABLE     = "ifc_element_properties"
CATALOGUE_TABLE = "BMJV_Data_Ingestion_Stage.bmjv_morta_lakehouse.dbo.iep_t_a_digital_component_catalogue"
LTC_PSET        = "LowerThamesCrossing"
LTC_PROPS       = ["AssetClass","AssetCode","AssetName","AssetSubClass","Function"]
DVR_FACT_RESULT = "DVR_Fact_RuleResult"
DVR_RUN_LOG     = "Dvr_Run_Log"

ELEM_CHECKS_TABLE   = "ifc_element_component_catalogue_checks"
CHECK_SUMMARY_TABLE = "ifc_element_component_catalogue_checks_summary"
CAT_ISSUES_TABLE    = "component_catalogue_issues"

def table_exists(n):
    try: spark.table(n).limit(1).schema; return True
    except: return False

# ---------- incremental scope ----------
scope_files = None
if not FORCE_FULL and table_exists(DVR_RUN_LOG):
    last = (spark.table(DVR_RUN_LOG)
               .filter(F.col("Run_Type") == "extract")
               .orderBy(F.col("Started_At").desc()).limit(1).collect())
    if last:
        ts = last[0]["Started_At"]
        scope_files = (spark.table("ifcproject_allfiles")
                           .filter(F.col("IngestedAtUtc") >= F.lit(ts.isoformat()))
                           .select("Source_File").distinct())
        print(f"⏩ incremental: {scope_files.count()} changed files")

# ---------- UDF: cleanse Uniclass string ----------
@F.udf(T.StringType())
def cleanse_uniclass(v):
    if v is None: return None
    s = re.sub(r'^\s*\[[^\]]*\]\s*', '', v)
    parts = s.split(":", 1)
    if len(parts) == 2:
        return f"{parts[0].strip()} {parts[1].strip()}".strip()
    return s.strip()

# ---------- load ----------
df_el = spark.table(ELEMENT_TABLE).select(
    F.col("GlobalId").alias("element_id"),
    "Source_File", "Name", "Layers",
    F.col("Class").alias("IfcClass"),
    "ClassificationSummary", "ElementKey"
)
if scope_files is not None:
    df_el = df_el.join(F.broadcast(scope_files), "Source_File", "inner")

df_props_raw = spark.table(PROPS_TABLE)
if scope_files is not None:
    df_props_raw = df_props_raw.join(F.broadcast(scope_files), "Source_File", "inner")

df_cat = (
    spark.table(CATALOGUE_TABLE)
    .select(
        F.col("element_name"),
        F.col("Layer").alias("cat_Layer"),
        F.col("IfcClass").alias("cat_IfcClass"),
        F.col("Uniclass_Value").alias("cat_Uniclass_Value"),
        F.col("asset_class").alias("cat_AssetClass"),
        F.col("asset_code").alias("cat_AssetCode"),
        F.col("asset_name").alias("cat_AssetName"),
        F.col("asset_subclass").alias("cat_AssetSubClass"),
    )
    .withColumn("cat_Uniclass_Cleansed", cleanse_uniclass(F.col("cat_Uniclass_Value")))
)

# pivot LTC properties
df_props_ltc = (
    df_props_raw
    .filter((F.col("PropertySet") == LTC_PSET) & F.col("PropertyName").isin(LTC_PROPS))
    .groupBy("GlobalId")
    .pivot("PropertyName", LTC_PROPS)
    .agg(F.first("PropertyValue"))
    .withColumnRenamed("GlobalId", "element_id")
)

# ---------- join ----------
df = (
    df_el.alias("e")
    .join(F.broadcast(df_cat).alias("c"), F.col("e.Name") == F.col("c.element_name"), "left")
    .join(df_props_ltc.alias("p"), on="element_id", how="left")
    .withColumn("e_Layers_trim",         F.trim("Layers"))
    .withColumn("c_Layer_trim",          F.trim("cat_Layer"))
    .withColumn("e_IfcClass_trim",       F.trim("IfcClass"))
    .withColumn("c_IfcClass_trim",       F.trim("cat_IfcClass"))
    .withColumn("e_ClassSummary_trim",   F.trim("ClassificationSummary"))
    .withColumn("c_UniclassClean_trim",  F.trim("cat_Uniclass_Cleansed"))
    .withColumn("AssetClass_trim",       F.trim(F.col("AssetClass")))
    .withColumn("AssetCode_trim",        F.trim(F.col("AssetCode")))
    .withColumn("AssetName_trim",        F.trim(F.col("AssetName")))
    .withColumn("AssetSubClass_trim",    F.trim(F.col("AssetSubClass")))
    .withColumn("cat_AssetClass_trim",   F.trim("cat_AssetClass"))
    .withColumn("cat_AssetCode_trim",    F.trim("cat_AssetCode"))
    .withColumn("cat_AssetName_trim",    F.trim("cat_AssetName"))
    .withColumn("cat_AssetSubClass_trim",F.trim("cat_AssetSubClass"))
)

# ---------- helper: build a DVR result row ----------
def dvr_row(rule_id, result_expr, actual_expr, expected_expr, details_expr=None):
    return df.select(
        F.lit(RUN_ID).alias("Run_Id"),
        F.lit(RUN_STARTED).alias("Run_Timestamp"),
        F.col("e.Source_File"),
        F.col("e.ElementKey"),
        F.col("e.element_id").alias("GlobalId"),
        F.col("e.IfcClass").alias("Class"),
        F.lit(rule_id).alias("RuleId"),
        result_expr.alias("Result"),
        F.when(result_expr == "PASS", F.lit(1)).otherwise(F.lit(0)).cast("int").alias("Score"),
        actual_expr.cast("string").alias("ActualValue"),
        expected_expr.cast("string").alias("ExpectedValue"),
        (details_expr if details_expr is not None else F.lit(None)).cast("string").alias("Details"),
    )

# ---------- build rule rows ----------
dvr_rows = []

# CAT.EXISTS
dvr_rows.append(dvr_row(
    "CAT.EXISTS",
    F.when(F.col("c.element_name").isNotNull(), F.lit("PASS")).otherwise(F.lit("FAIL")),
    F.col("e.Name"),
    F.lit("Name present in component catalogue"),
    F.when(F.col("c.element_name").isNull(), F.lit("Element name not found in component catalogue")),
))

# CAT.LAYER_MATCH
dvr_rows.append(dvr_row(
    "CAT.LAYER_MATCH",
    F.when(F.col("c.element_name").isNull(), F.lit("NOT_APPLICABLE"))
     .when(F.col("cat_Layer").isNull(), F.lit("CATALOGUE_ISSUE"))
     .when(F.col("e_Layers_trim") == F.col("c_Layer_trim"), F.lit("PASS"))
     .otherwise(F.lit("FAIL")),
    F.col("e_Layers_trim"),
    F.coalesce(F.col("c_Layer_trim"), F.lit("Layer not in catalogue")),
    F.when(F.col("cat_Layer").isNull(), F.lit("Layer not populated in component catalogue"))
     .when(F.col("e_Layers_trim") != F.col("c_Layer_trim"), F.lit("Layer in model does not match catalogue")),
))

# CAT.IFC_CLASS
dvr_rows.append(dvr_row(
    "CAT.IFC_CLASS",
    F.when(F.col("c.element_name").isNull(), F.lit("NOT_APPLICABLE"))
     .when(F.lower(F.col("e_IfcClass_trim")) == F.lit("ifcelementproxy"), F.lit("FAIL"))
     .when(F.col("cat_IfcClass").isNull(), F.lit("CATALOGUE_ISSUE"))
     .when(F.col("e_IfcClass_trim") == F.col("c_IfcClass_trim"), F.lit("PASS"))
     .otherwise(F.lit("FAIL")),
    F.col("e_IfcClass_trim"),
    F.coalesce(F.col("c_IfcClass_trim"), F.lit("IfcClass not in catalogue")),
    F.when(F.lower(F.col("e_IfcClass_trim")) == F.lit("ifcelementproxy"),
           F.lit("IfcElementProxy used — specific class required"))
     .when(F.col("cat_IfcClass").isNull(), F.lit("IfcClass not populated in catalogue"))
     .when(F.col("e_IfcClass_trim") != F.col("c_IfcClass_trim"),
           F.lit("IFC class mismatch")),
))

# CAT.UNICLASS
dvr_rows.append(dvr_row(
    "CAT.UNICLASS",
    F.when(F.col("c.element_name").isNull(), F.lit("NOT_APPLICABLE"))
     .when(F.col("cat_Uniclass_Cleansed").isNull(), F.lit("CATALOGUE_ISSUE"))
     .when(F.col("e_ClassSummary_trim") == F.col("c_UniclassClean_trim"), F.lit("PASS"))
     .otherwise(F.lit("FAIL")),
    F.col("e_ClassSummary_trim"),
    F.coalesce(F.col("c_UniclassClean_trim"), F.lit("Uniclass not in catalogue")),
    F.when(F.col("cat_Uniclass_Cleansed").isNull(), F.lit("Uniclass not populated in catalogue"))
     .when(F.col("e_ClassSummary_trim") != F.col("c_UniclassClean_trim"),
           F.lit("ClassificationSummary does not match cleansed catalogue Uniclass")),
))

# LTC property checks helper
def ltc_check(rule_id, model_col, cat_col, cat_issue, model_issue, mismatch):
    return dvr_row(
        rule_id,
        F.when(F.col("c.element_name").isNull(), F.lit("NOT_APPLICABLE"))
         .when(F.col(cat_col).isNull(),   F.lit("CATALOGUE_ISSUE"))
         .when(F.col(model_col).isNull(), F.lit("FAIL"))
         .when(F.col(model_col) == F.col(cat_col), F.lit("PASS"))
         .otherwise(F.lit("FAIL")),
        F.col(model_col),
        F.coalesce(F.col(cat_col), F.lit("Not in catalogue")),
        F.when(F.col(cat_col).isNull(),   F.lit(cat_issue))
         .when(F.col(model_col).isNull(), F.lit(model_issue))
         .when(F.col(model_col) != F.col(cat_col), F.lit(mismatch)),
    )

dvr_rows.extend([
    ltc_check("CAT.ASSET_CLASS",    "AssetClass_trim",    "cat_AssetClass_trim",
              "asset_class missing in catalogue", "AssetClass missing on element", "AssetClass mismatch"),
    ltc_check("CAT.ASSET_CODE",     "AssetCode_trim",     "cat_AssetCode_trim",
              "asset_code missing in catalogue",  "AssetCode missing on element",  "AssetCode mismatch"),
    ltc_check("CAT.ASSET_NAME",     "AssetName_trim",     "cat_AssetName_trim",
              "asset_name missing in catalogue",  "AssetName missing on element",  "AssetName mismatch"),
    ltc_check("CAT.ASSET_SUBCLASS", "AssetSubClass_trim", "cat_AssetSubClass_trim",
              "asset_subclass missing in catalogue","AssetSubClass missing on element","AssetSubClass mismatch"),
])

from functools import reduce
all_dvr = reduce(lambda a, b: a.unionByName(b), dvr_rows)

# ---------- write DVR_Fact_RuleResult ----------
if table_exists(DVR_FACT_RESULT):
    dt = DeltaTable.forName(spark, DVR_FACT_RESULT)
    if FORCE_FULL:
        dt.delete(F.col("RuleId").rlike("^CAT\\."))
    else:
        scope_list = [r.Source_File for r in all_dvr.select("Source_File").distinct().collect()]
        dt.delete(F.col("RuleId").rlike("^CAT\\.") & F.col("Source_File").isin(scope_list))
    all_dvr.write.format("delta").mode("append").saveAsTable(DVR_FACT_RESULT)
else:
    all_dvr.write.format("delta").mode("overwrite") \
        .option("overwriteSchema","true").partitionBy("Source_File") \
        .saveAsTable(DVR_FACT_RESULT)

# ---------- legacy helper tables (unchanged) ----------
legacy_cols = ["element_id","Name","check_name","status","issue_type",
               "model_value","catalogue_value","details"]

legacy_rows = []
for r in dvr_rows:
    rule_id_val = r.select("RuleId").first()["RuleId"]
    legacy = r.select(
        F.col("GlobalId").alias("element_id"),
        F.col("ActualValue").alias("Name"),
        F.col("RuleId").alias("check_name"),
        F.col("Result").alias("status"),
        F.when(F.col("Result").isin("FAIL","CATALOGUE_ISSUE"), F.col("Details")).alias("issue_type"),
        F.col("ActualValue").alias("model_value"),
        F.col("ExpectedValue").alias("catalogue_value"),
        F.col("Details").alias("details"),
    )
    legacy_rows.append(legacy)

legacy_all = reduce(lambda a, b: a.unionByName(b), legacy_rows)

(legacy_all.withColumn("run_timestamp", F.current_timestamp())
    .write.format("delta").mode("overwrite").saveAsTable(ELEM_CHECKS_TABLE))

(legacy_all.groupBy("check_name","status","issue_type")
    .agg(F.count("*").alias("element_count"))
    .withColumn("run_timestamp", F.current_timestamp())
    .write.format("delta").mode("overwrite").saveAsTable(CHECK_SUMMARY_TABLE))

(legacy_all.filter(F.col("issue_type").contains("CATALOGUE"))
    .groupBy("Name","check_name","issue_type","catalogue_value")
    .agg(F.count("*").alias("affected_elements"))
    .withColumn("run_timestamp", F.current_timestamp())
    .write.format("delta").mode("overwrite").saveAsTable(CAT_ISSUES_TABLE))

# ---------- log ----------
log = spark.createDataFrame([(
    RUN_ID, "validate_catalogue", RUN_STARTED, datetime.now(timezone.utc),
    None, None, None, None, "success",
)], ["Run_Id","Run_Type","Started_At","Finished_At",
     "Files_Seen","Files_Processed","Files_Skipped","Files_Failed","Status"])
log.write.format("delta").mode("append").saveAsTable(DVR_RUN_LOG)
print(f"✅ catalogue validation done  run={RUN_ID}")
