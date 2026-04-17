# =====================================================
# 03_validate_spatial.py
# Spatial (SBN.*) validator → DVR_Fact_RuleResult
#
# Incremental: only processes elements whose Source_File was extracted
# in this run (join against Dvr_Run_Log latest 'extract' row).
# For a full re-validation, set FORCE_FULL = True.
#
# Reuses legacy ifc_elements_validated source-of-truth logic but
# emits in normalised grain (one row per element × rule). The legacy
# wide tables are still written by the legacy notebook; this one
# only adds the DVR layer.
# =====================================================

import uuid
from datetime import datetime, timezone
from pyspark.sql import functions as F

FORCE_FULL          = False
RUN_ID              = str(uuid.uuid4())
RUN_STARTED         = datetime.now(timezone.utc)
DVR_FACT_RESULT     = "DVR_Fact_RuleResult"
DVR_RUN_LOG         = "Dvr_Run_Log"

IFC_ELEMENTS        = "ifc_elements"
IFC_PROJECT         = "ifc_project"
IFC_SITE            = "ifc_site"
IFC_FACILITY        = "ifc_facility"
IFC_ALLFILES        = "ifcproject_allfiles"
IFC_ELEMENT_PROPS   = "ifc_element_properties"

L1_TABLE  = "BMJV_Data_Ingestion_Stage.bmjv_morta_lakehouse.dbo.ltc_spatial_breakdown_l1_he540039_ltc_gen_ep_szz_zz_re_im_090004"
L2_TABLE  = "BMJV_Data_Ingestion_Stage.bmjv_morta_lakehouse.dbo.ltc_spatial_breakdown_l2_he540039_ltc_gen_ep_szz_zz_re_im_090005"
L3_TABLE  = "BMJV_Data_Ingestion_Stage.bmjv_morta_lakehouse.dbo.ltc_spatial_breakdown_l3_he540039_ltc_gen_ep_szz_zz_re_im_090006"
L4_MAP    = "BMJV_Data_Ingestion_Stage.bmjv_morta_lakehouse.dbo.idp_mapping_spatial_breakdown"

def first_col(df, candidates):
    cs = set(df.columns)
    for c in candidates:
        if c in cs: return c
    return None

def blank(c):
    return F.col(c).isNull() | (F.trim(F.col(c)) == "")

def table_exists(n):
    try: spark.table(n).limit(1).schema; return True
    except: return False


# ---------- load sources ----------
el = spark.table(IFC_ELEMENTS)
pj = spark.table(IFC_PROJECT).select("Source_File").distinct().withColumn("Has_IfcProject", F.lit(1))
st = spark.table(IFC_SITE).select("Source_File").distinct().withColumn("Has_IfcSite", F.lit(1))
fa = spark.table(IFC_FACILITY).select("Source_File").distinct().withColumn("Has_IfcFacility", F.lit(1))
af = spark.table(IFC_ALLFILES)
ep = spark.table(IFC_ELEMENT_PROPS)

l1 = spark.table(L1_TABLE); l2 = spark.table(L2_TABLE); l3 = spark.table(L3_TABLE); l4 = spark.table(L4_MAP)

l1_code = first_col(l1, ["spatial_breakdown_l1_code_only","Spatial Breakdown L1 Code Only","Spatial_Breakdown_L1_Code_Only"])
l1_desc = first_col(l1, ["Spatial Breakdown L1 Code and Description","spatial_breakdown_l1_code_and_description"])
l2_code = first_col(l2, ["spatial_breakdown_l2_code_only","Spatial Breakdown L2 Code Only","Spatial_Breakdown_L2_Code_Only"])
l2_desc = first_col(l2, ["Spatial Breakdown L2 Code and Description","spatial_breakdown_l2_code_and_description"])
l3_code = first_col(l3, ["spatial_breakdown_l3_code_only","Spatial Breakdown L3 Code Only","Spatial_Breakdown_L3_Code_Only"])
l3_desc = first_col(l3, ["Spatial Breakdown L3 Code and Description","spatial_breakdown_l3_code_and_description","spatail_breakdown_l3_code_and_description"])
l4_l3   = first_col(l4, ["spatial_breakdown_l3","Spatial_Breakdown_L3","Spatial Breakdown L3"])
l4_val  = first_col(l4, ["spatial_breakdown_l4_temp","Spatial_Breakdown_L4_Temp","Spatial Breakdown L4 Temp"])

val_col = next((c for c in ["PropertyValue","Value","NominalValue","Property_Value"] if c in ep.columns), None)

# ---------- incremental scope ----------
if not FORCE_FULL and table_exists(DVR_RUN_LOG):
    last_extract = (
        spark.table(DVR_RUN_LOG)
             .filter(F.col("Run_Type") == "extract")
             .orderBy(F.col("Started_At").desc()).limit(1)
             .collect()
    )
    if last_extract:
        last_extract_ts = last_extract[0]["Started_At"]
        changed_files = (
            spark.table(IFC_ALLFILES)
                 .filter(F.col("IngestedAtUtc") >= F.lit(last_extract_ts.isoformat()))
                 .select("Source_File").distinct()
        )
        el = el.join(F.broadcast(changed_files), "Source_File", "inner")
        ep = ep.join(F.broadcast(changed_files), "Source_File", "inner")
        print(f"⏩ incremental scope: {changed_files.count()} changed files since last extract")

# ---------- Morta lookups (broadcast) ----------
l1_lookup = F.broadcast(l1.select(F.upper(F.trim(F.col(l1_code))).alias("L1_Code"),
                                  F.trim(F.col(l1_desc)).alias("Expected_ProjectName")).dropDuplicates(["L1_Code"]))
l2_lookup = F.broadcast(l2.select(F.upper(F.trim(F.col(l2_code))).alias("L2_Code"),
                                  F.trim(F.col(l2_desc)).alias("Expected_SiteName")).dropDuplicates(["L2_Code"]))
l3_lookup = F.broadcast(l3.select(F.upper(F.trim(F.col(l3_code))).alias("L3_Code"),
                                  F.trim(F.col(l3_desc)).alias("Expected_FacilityName")).dropDuplicates(["L3_Code"]))
l3_vals   = F.broadcast(l3.select(F.upper(F.trim(F.col(l3_desc))).alias("L3_Target_Value"))
                           .where(F.col(l3_desc).isNotNull()).dropDuplicates(["L3_Target_Value"]))
l4_allow  = F.broadcast(
    l4.select(F.upper(F.trim(F.col(l4_l3))).alias("Allowed_L3_Code"),
              F.upper(F.trim(F.col(l4_val))).alias("Allowed_L4_Value"))
      .where(F.col(l4_l3).isNotNull() & F.col(l4_val).isNotNull())
      .dropDuplicates(["Allowed_L3_Code","Allowed_L4_Value"])
      .groupBy("Allowed_L3_Code")
      .agg(F.concat_ws(", ", F.sort_array(F.collect_set("Allowed_L4_Value"))).alias("Allowed_L4_List"))
)
l4_check = F.broadcast(
    l4.select(F.upper(F.trim(F.col(l4_l3))).alias("Check_L3_Code"),
              F.upper(F.trim(F.col(l4_val))).alias("Check_L4_Value"))
      .dropDuplicates(["Check_L3_Code","Check_L4_Value"])
)

# L4 property
l4_prop = (
    ep.filter((F.col("PropertySet") == "LowerThamesCrossing") & (F.col("PropertyName") == "SpatialBreakdownL4"))
      .select(
          F.col("Source_File").alias("P_SF"),
          F.col("ElementKey").alias("P_EK"),
          F.upper(F.trim(F.col(val_col).cast("string"))).alias("Actual_L4"),
      )
      .dropDuplicates(["P_SF","P_EK"])
)

# ---------- parse filename codes ----------
v = el.withColumn("NoExt", F.regexp_replace("Source_File", r"\.[^.]+$", "")) \
      .withColumn("Block", F.regexp_extract("NoExt", r"^[^-]+-[^-]+-[^-]+-([^-]+)-.*$", 1)) \
      .withColumn("Parts", F.split("Block", "_")) \
      .withColumn("Expected_L1_Code", F.upper(F.when(F.size("Parts") >= 1, F.col("Parts").getItem(0)))) \
      .withColumn("Expected_L2_Code", F.upper(F.when(F.size("Parts") >= 2, F.col("Parts").getItem(1)))) \
      .withColumn("Expected_L3_Code_Raw", F.upper(F.when(F.size("Parts") >= 3, F.col("Parts").getItem(2)))) \
      .withColumn("Expected_L3_Code", F.when(F.col("Expected_L3_Code_Raw") == "ZZ", F.lit(None)).otherwise(F.col("Expected_L3_Code_Raw"))) \
      .drop("NoExt","Block","Parts")

v = v.join(l1_lookup, F.upper(F.trim(F.col("Expected_L1_Code"))) == F.col("L1_Code"), "left").drop("L1_Code")
v = v.join(l2_lookup, F.upper(F.trim(F.col("Expected_L2_Code"))) == F.col("L2_Code"), "left").drop("L2_Code")
v = v.join(l3_lookup, F.upper(F.trim(F.col("Expected_L3_Code"))) == F.col("L3_Code"), "left").drop("L3_Code")
v = v.join(l3_vals,   F.upper(F.trim(F.col("FacilityName"))) == F.col("L3_Target_Value"), "left")
v = v.join(l4_prop,   (v["Source_File"] == l4_prop["P_SF"]) & (v["ElementKey"] == l4_prop["P_EK"]), "left") \
     .drop("P_SF", "P_EK")
v = v.join(l4_allow, F.upper(F.trim(F.col("Expected_L3_Code_Raw"))) == F.col("Allowed_L3_Code"), "left")
v = v.join(l4_check,
           (F.upper(F.trim(F.col("Expected_L3_Code_Raw"))) == F.col("Check_L3_Code")) &
           (F.col("Actual_L4") == F.col("Check_L4_Value")), "left")

v = v.join(F.broadcast(pj), "Source_File", "left") \
     .join(F.broadcast(st), "Source_File", "left") \
     .join(F.broadcast(fa), "Source_File", "left") \
     .withColumn("Has_IfcProject",  F.coalesce("Has_IfcProject",  F.lit(0))) \
     .withColumn("Has_IfcSite",     F.coalesce("Has_IfcSite",     F.lit(0))) \
     .withColumn("Has_IfcFacility", F.coalesce("Has_IfcFacility", F.lit(0)))


# ---------- emit one row per rule ----------
def emit(rule_id, result_col, actual_col, expected_col, details_col=None):
    return v.select(
        F.lit(RUN_ID).alias("Run_Id"),
        F.lit(RUN_STARTED).alias("Run_Timestamp"),
        F.col("Source_File"),
        F.col("ElementKey"),
        F.col("GlobalId"),
        F.col("Class"),
        F.lit(rule_id).alias("RuleId"),
        result_col.alias("Result"),
        F.when(result_col == "PASS", F.lit(1)).otherwise(F.lit(0)).cast("int").alias("Score"),
        actual_col.cast("string").alias("ActualValue"),
        expected_col.cast("string").alias("ExpectedValue"),
        (details_col if details_col is not None else F.lit(None)).cast("string").alias("Details"),
    )

def pf(cond):
    return F.when(cond, F.lit("PASS")).otherwise(F.lit("FAIL"))

# FILE-level rules (one row per element but same answer per file)
file_l1 = emit("FILE.L1_IS_TA",
    pf(F.col("Expected_L1_Code") == "TA"),
    F.col("Expected_L1_Code"), F.lit("TA"))

file_l2 = emit("FILE.L2_STARTS_S",
    pf(F.col("Expected_L2_Code").rlike(r"^S.*")),
    F.col("Expected_L2_Code"), F.lit("Starts with 'S'"))

# SBN.01 IfcProject exists
sbn01 = emit("SBN.01",
    pf(F.col("Has_IfcProject") == 1),
    F.when(F.col("Has_IfcProject") == 1, F.lit("IfcProject exists")).otherwise(F.lit("IfcProject missing")),
    F.lit("IfcProject exists"))

# SBN.02 IfcProject.Name matches L1
sbn02 = emit("SBN.02",
    F.when(blank("Expected_ProjectName"), F.lit("UNRESOLVED"))
     .when(blank("ProjectName"), F.lit("FAIL"))
     .when(F.upper(F.trim(F.col("ProjectName"))) == F.upper(F.trim(F.col("Expected_ProjectName"))), F.lit("PASS"))
     .otherwise(F.lit("FAIL")),
    F.col("ProjectName"), F.col("Expected_ProjectName"))

# SBN.03 IfcSite exists & populated (combined file + field)
sbn03 = emit("SBN.03",
    F.when(F.col("Has_IfcSite") == 0, F.lit("FAIL"))
     .when(blank("SiteName"), F.lit("FAIL"))
     .otherwise(F.lit("PASS")),
    F.col("SiteName"),
    F.lit("IfcSite present and non-empty"))

# SBN.04
sbn04 = emit("SBN.04",
    F.when(blank("Expected_SiteName"), F.lit("UNRESOLVED"))
     .when(blank("SiteName"), F.lit("FAIL"))
     .when(F.upper(F.trim(F.col("SiteName"))) == F.upper(F.trim(F.col("Expected_SiteName"))), F.lit("PASS"))
     .otherwise(F.lit("FAIL")),
    F.col("SiteName"), F.col("Expected_SiteName"))

# SBN.05
sbn05 = emit("SBN.05",
    F.when(F.col("Has_IfcFacility") == 0, F.lit("FAIL"))
     .when(blank("FacilityName"), F.lit("FAIL"))
     .otherwise(F.lit("PASS")),
    F.col("FacilityName"),
    F.lit("Facility present and non-empty"))

# SBN.06
sbn06 = emit("SBN.06",
    F.when(blank("FacilityName"), F.lit("FAIL"))
     .when((F.col("Expected_L3_Code_Raw") == "ZZ") & F.col("L3_Target_Value").isNotNull(), F.lit("PASS"))
     .when((F.col("Expected_L3_Code_Raw") == "ZZ") & F.col("L3_Target_Value").isNull(), F.lit("FAIL"))
     .when(blank("Expected_FacilityName"), F.lit("UNRESOLVED"))
     .when(F.upper(F.trim(F.col("FacilityName"))) == F.upper(F.trim(F.col("Expected_FacilityName"))), F.lit("PASS"))
     .otherwise(F.lit("FAIL")),
    F.col("FacilityName"),
    F.when(F.col("Expected_L3_Code_Raw") == "ZZ", F.lit("Must exist in MORTA L3 target table")).otherwise(F.col("Expected_FacilityName")))

# SBN.07
sbn07 = emit("SBN.07",
    F.when(blank("Allowed_L4_List"), F.lit("PASS"))
     .when(F.col("Check_L4_Value").isNotNull(), F.lit("PASS"))
     .when(blank("Actual_L4"), F.lit("FAIL"))
     .otherwise(F.lit("FAIL")),
    F.col("Actual_L4"),
    F.when(blank("Allowed_L4_List"), F.lit("No applicable L4 values for this L3")).otherwise(F.col("Allowed_L4_List")))

all_results = (
    file_l1.unionByName(file_l2)
           .unionByName(sbn01).unionByName(sbn02)
           .unionByName(sbn03).unionByName(sbn04)
           .unionByName(sbn05).unionByName(sbn06)
           .unionByName(sbn07)
)

# ---------- write (delete RuleId+Source_File scope then append) ----------
def table_exists_f(n):
    try: spark.table(n).limit(1).schema; return True
    except: return False

if table_exists_f(DVR_FACT_RESULT):
    from delta.tables import DeltaTable
    dt = DeltaTable.forName(spark, DVR_FACT_RESULT)
    rule_ids = [r.RuleId for r in all_results.select("RuleId").distinct().collect()]
    if FORCE_FULL:
        dt.delete(F.col("RuleId").isin(rule_ids))
    else:
        scope_files = [r.Source_File for r in all_results.select("Source_File").distinct().collect()]
        dt.delete(F.col("RuleId").isin(rule_ids) & F.col("Source_File").isin(scope_files))
    all_results.write.format("delta").mode("append").saveAsTable(DVR_FACT_RESULT)
else:
    all_results.write.format("delta").mode("overwrite") \
        .option("overwriteSchema","true").partitionBy("Source_File") \
        .saveAsTable(DVR_FACT_RESULT)

# ---------- log ----------
log_df = spark.createDataFrame([(
    RUN_ID, "validate_spatial", RUN_STARTED, datetime.now(timezone.utc),
    None, None, None, None, "success",
)], ["Run_Id","Run_Type","Started_At","Finished_At","Files_Seen","Files_Processed","Files_Skipped","Files_Failed","Status"])
log_df.write.format("delta").mode("append").saveAsTable(DVR_RUN_LOG)
print(f"✅ spatial validation done  run={RUN_ID}")
