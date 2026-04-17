# =====================================================
# 04_validate_psets.py
# Pset completeness validator → DVR_Fact_RuleResult
#
# Emits two rule IDs per element × required property pair:
#   PSET.PSET_PRESENT  – critical: the PropertySet exists at all on the element
#   PSET.HARD_COMPLETE – hard: the individual property value is populated
#
# Source of required properties: DVR_Dim_Rule drives category/severity;
# the morta_pset_requirements table drives which (Pset, Property) pairs
# are required per IFC class (ValidForSchemeDesign = true).
#
# Incremental: scoped to files changed in the latest extract run unless
# FORCE_FULL = True.
# =====================================================

import uuid
from datetime import datetime, timezone
from pyspark.sql import functions as F
from delta.tables import DeltaTable

FORCE_FULL            = False
RUN_ID                = str(uuid.uuid4())
RUN_STARTED           = datetime.now(timezone.utc)

PROPS_TABLE           = "ifc_element_properties"
ELEMENTS_TABLE        = "ifc_elements"
MORTA_REQ_TABLE       = "morta_pset_requirements"
DVR_FACT_RESULT       = "DVR_Fact_RuleResult"
DVR_RUN_LOG           = "Dvr_Run_Log"

NA_EQUIVALENTS        = ["N/A", "NA", "NOT APPLICABLE", "NOT_APPLICABLE"]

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
        n = scope_files.count()
        print(f"⏩ incremental: {n} changed files")

# ---------- load ----------
props_raw = spark.table(PROPS_TABLE)
elems_raw = spark.table(ELEMENTS_TABLE)
reqs_raw  = spark.table(MORTA_REQ_TABLE)

if scope_files is not None:
    props_raw = props_raw.join(F.broadcast(scope_files), "Source_File", "inner")
    elems_raw = elems_raw.join(F.broadcast(scope_files), "Source_File", "inner")

# ---------- resolve value column ----------
val_col = next(
    (c for c in ["PropertyValue","Value","NominalValue","Property_Value"] if c in props_raw.columns),
    None
)
if val_col is None:
    raise RuntimeError(f"Cannot find value column in {PROPS_TABLE}")

# ---------- normalise Morta requirements ----------
# morta_pset_requirements uses "Pset" and "Property" columns (written by 01_morta_rules_sync)
# ValidForSchemeDesign drives hard-requirement; Applicability drives IFC class scope.

reqs = (
    reqs_raw
    .withColumn("PropertySet_Name", F.trim(F.col("Pset")))
    .withColumn("Property_Name",    F.trim(F.col("Property")))
    .withColumn("Appl_Raw",         F.trim(F.coalesce(F.col("Applicability"), F.lit(""))))
    .withColumn(
        "Appl_List",
        F.when(
            F.col("Appl_Raw").isNull() | (F.col("Appl_Raw") == ""),
            F.array(F.lit("ALL"))
        ).otherwise(F.split(F.col("Appl_Raw"), r"\|"))
    )
    # hard-required = ValidForSchemeDesign is true
    .filter(F.col("ValidForSchemeDesign") == True)
    .filter(F.col("PropertySet_Name").isNotNull() & (F.col("PropertySet_Name") != ""))
    .filter(F.col("Property_Name").isNotNull()    & (F.col("Property_Name")    != ""))
    .withColumn("IFC_Class", F.explode("Appl_List"))
    .withColumn("IFC_Class", F.trim(F.col("IFC_Class")))
    .select("IFC_Class", "PropertySet_Name", "Property_Name")
    .dropDuplicates()
)

reqs_all   = reqs.filter(F.upper(F.col("IFC_Class")) == "ALL").drop("IFC_Class")
reqs_typed = reqs.filter(F.upper(F.col("IFC_Class")) != "ALL")

print(f"Hard requirements — ALL class: {reqs_all.count()}  class-specific: {reqs_typed.count()}")

# ---------- elements ----------
elems = (
    elems_raw
    .select("Source_File", "GlobalId", "ElementKey",
            F.col("Name").alias("Element_Name"),
            F.col("Class").alias("IFC_Class"),
            "Tag")
    .dropDuplicates(["Source_File", "GlobalId"])
)

# Element × requirement matrix
elem_reqs_typed = (
    elems.join(reqs_typed, elems["IFC_Class"] == reqs_typed["IFC_Class"], "inner")
    .select("Source_File","GlobalId","ElementKey","Element_Name","IFC_Class","Tag",
            reqs_typed["PropertySet_Name"].alias("Required_PropertySet"),
            reqs_typed["Property_Name"].alias("Required_Property"))
)
elem_reqs_all = (
    elems.crossJoin(
        reqs_all.select(
            F.col("PropertySet_Name").alias("Required_PropertySet"),
            F.col("Property_Name").alias("Required_Property")
        )
    )
    .select("Source_File","GlobalId","ElementKey","Element_Name","IFC_Class","Tag",
            "Required_PropertySet","Required_Property")
)
full_matrix = (
    elem_reqs_typed.unionByName(elem_reqs_all)
    .dropDuplicates(["Source_File","GlobalId","Required_PropertySet","Required_Property"])
)
print(f"Requirement matrix: {full_matrix.count()} element-property pairs")

# ---------- actual populated values ----------
actual = (
    props_raw
    .select(
        "Source_File", "GlobalId",
        F.trim(F.col("PropertySet")).alias("PropertySet"),
        F.trim(F.col("PropertyName")).alias("PropertyName"),
        F.col(val_col).cast("string").alias("RawValue"),
    )
    .withColumn(
        "PropertyValue",
        F.when(F.upper(F.trim(F.col("RawValue"))).isin([x.upper() for x in NA_EQUIVALENTS]),
               F.lit("N/A"))
         .otherwise(F.col("RawValue"))
    )
    .withColumn(
        "Is_Populated",
        F.col("PropertyValue").isNotNull() & (F.trim(F.col("PropertyValue")) != "")
    )
    .drop("RawValue")
)

populated = (
    actual.filter(F.col("Is_Populated"))
    .dropDuplicates(["Source_File","GlobalId","PropertySet","PropertyName"])
)

# psets that exist (any property in it is present)
existing_psets = (
    actual
    .select("Source_File","GlobalId",
            F.col("PropertySet").alias("Required_PropertySet"))
    .distinct()
    .withColumn("Pset_Exists", F.lit(True))
)

# ---------- join actuals into matrix ----------
graded = (
    full_matrix.alias("m")
    .join(
        populated.select(
            "Source_File","GlobalId",
            F.col("PropertySet").alias("Required_PropertySet"),
            F.col("PropertyName").alias("Required_Property"),
            F.col("PropertyValue").alias("Actual_Value"),
        ).alias("p"),
        ["Source_File","GlobalId","Required_PropertySet","Required_Property"],
        "left"
    )
    .join(
        existing_psets.alias("ps"),
        ["Source_File","GlobalId","Required_PropertySet"],
        "left"
    )
    .withColumn("Pset_Exists",  F.coalesce(F.col("Pset_Exists"), F.lit(False)))
    .withColumn("Prop_Populated",
        F.col("Actual_Value").isNotNull() & (F.trim(F.col("Actual_Value")) != ""))
)

# ---------- PSET.PSET_PRESENT rows ----------
pset_present = (
    graded
    .select(
        F.lit(RUN_ID).alias("Run_Id"),
        F.lit(RUN_STARTED).alias("Run_Timestamp"),
        F.col("m.Source_File"),
        F.col("m.ElementKey"),
        F.col("m.GlobalId"),
        F.col("m.IFC_Class").alias("Class"),
        F.lit("PSET.PSET_PRESENT").alias("RuleId"),
        F.when(F.col("Pset_Exists"), F.lit("PASS")).otherwise(F.lit("FAIL")).alias("Result"),
        F.when(F.col("Pset_Exists"), F.lit(1)).otherwise(F.lit(0)).cast("int").alias("Score"),
        F.col("m.Required_PropertySet").alias("ActualValue"),
        F.lit("PropertySet present on element").alias("ExpectedValue"),
        F.when(~F.col("Pset_Exists"),
               F.concat(F.lit("Missing Pset: "), F.col("m.Required_PropertySet")))
         .alias("Details"),
    )
    # one row per element × pset (not per property)
    .dropDuplicates(["Run_Id","Source_File","ElementKey","RuleId","ActualValue"])
)

# ---------- PSET.HARD_COMPLETE rows ----------
pset_hard = (
    graded
    .select(
        F.lit(RUN_ID).alias("Run_Id"),
        F.lit(RUN_STARTED).alias("Run_Timestamp"),
        F.col("m.Source_File"),
        F.col("m.ElementKey"),
        F.col("m.GlobalId"),
        F.col("m.IFC_Class").alias("Class"),
        # embed Pset.Property in RuleId so each property is independently scoreable
        F.concat(F.lit("PSET.PROP."),
                 F.col("m.Required_PropertySet"), F.lit("."),
                 F.col("m.Required_Property")).alias("RuleId"),
        F.when(F.col("Prop_Populated"), F.lit("PASS")).otherwise(F.lit("FAIL")).alias("Result"),
        F.when(F.col("Prop_Populated"), F.lit(1)).otherwise(F.lit(0)).cast("int").alias("Score"),
        F.coalesce(F.col("Actual_Value"), F.lit("")).alias("ActualValue"),
        F.concat(F.col("m.Required_PropertySet"), F.lit("."),
                 F.col("m.Required_Property"),    F.lit(" populated")).alias("ExpectedValue"),
        F.when(~F.col("Prop_Populated"),
               F.concat(F.lit("Missing: "),
                        F.col("m.Required_PropertySet"), F.lit("."),
                        F.col("m.Required_Property")))
         .alias("Details"),
    )
)

all_results = pset_present.unionByName(pset_hard)

# ---------- write ----------
pset_rule_ids_like = ["PSET.%"]

if table_exists(DVR_FACT_RESULT):
    dt = DeltaTable.forName(spark, DVR_FACT_RESULT)
    if FORCE_FULL:
        dt.delete(F.col("RuleId").rlike("^PSET\\."))
    else:
        scope_files_list = (
            [r.Source_File for r in
             all_results.select("Source_File").distinct().collect()]
        )
        dt.delete(
            F.col("RuleId").rlike("^PSET\\.") &
            F.col("Source_File").isin(scope_files_list)
        )
    all_results.write.format("delta").mode("append").saveAsTable(DVR_FACT_RESULT)
else:
    all_results.write.format("delta").mode("overwrite") \
        .option("overwriteSchema","true").partitionBy("Source_File") \
        .saveAsTable(DVR_FACT_RESULT)

# ---------- log ----------
log = spark.createDataFrame([(
    RUN_ID, "validate_psets", RUN_STARTED, datetime.now(timezone.utc),
    None, None, None, None, "success",
)], ["Run_Id","Run_Type","Started_At","Finished_At",
     "Files_Seen","Files_Processed","Files_Skipped","Files_Failed","Status"])
log.write.format("delta").mode("append").saveAsTable(DVR_RUN_LOG)
print(f"✅ pset validation done  run={RUN_ID}  rows={all_results.count()}")
