# =====================================================
# 02_morta_rules_sync.py
# Sync rule catalogue from Morta → DVR_Dim_Rule
#
# DVR_Dim_Rule is the single source of truth for the rule set that
# every validator scores against. Editing rules in Morta avoids code
# changes when thresholds, severities or descriptions evolve.
#
# Morta view structure expected (columns — synonyms accepted):
#   RuleId          e.g. SBN.01, PSET.HRD.Attributes.AssetCode, CAT.LAYER_MATCH
#   RuleName        short human title
#   Category        SPATIAL | PSET | CATALOGUE
#   Severity        CRITICAL | HARD | SOFT | INFO
#   Description     long-form description
#   Expected        expected value / condition
#   Remediation     what the CAD user must do to pass
#   Enabled         true/false
#
# Seeding: if Morta is unreachable or empty, the notebook writes a
# baseline rule set (SBN.01–07, core PSET, core CAT rules) so the
# rest of the pipeline remains runnable.
# =====================================================

import json
from datetime import datetime, timezone
from pyspark.sql import functions as F

import requests
import pandas as pd

MORTA_BASE_URL   = "https://api.morta.io/v1"
MORTA_RULES_VIEW = ""  # TODO: set to the Morta view ID that holds DVR rules
MORTA_API_KEY    = ""  # or fetch from Key Vault
DVR_DIM_RULE     = "DVR_Dim_Rule"

run_ts = datetime.now(timezone.utc).isoformat(timespec="seconds")

SYNONYMS = {
    "RuleId":      ["RuleId", "Rule_Id", "Rule ID", "ruleid", "rule_id"],
    "RuleName":    ["RuleName", "Rule Name", "rule_name", "Title", "title"],
    "Category":    ["Category", "category"],
    "Severity":    ["Severity", "severity"],
    "Description": ["Description", "description"],
    "Expected":    ["Expected", "ExpectedValue", "expected_value", "expected"],
    "Remediation": ["Remediation", "Remediation_Action", "remediation", "Action"],
    "Enabled":     ["Enabled", "enabled", "Active", "active"],
}

def pick(d, keys, default=""):
    for k in keys:
        if k in d and d[k] not in (None, ""):
            return d[k]
    return default

def as_bool(v, default=True):
    if isinstance(v, bool): return v
    if v is None: return default
    s = str(v).strip().lower()
    if s in ("true", "yes", "y", "1"):  return True
    if s in ("false","no","n","0"):     return False
    return default


SEED_RULES = [
    # id, name, category, severity, description, expected, remediation
    ("SBN.01", "IfcProject exists in file",        "SPATIAL",  "CRITICAL",
     "Every IFC file must contain exactly one IfcProject entity.",
     "IfcProject present",
     "Ensure the authoring tool exports a root IfcProject."),
    ("SBN.02", "IfcProject.Name matches L1",       "SPATIAL",  "HARD",
     "IfcProject.Name must match the project name resolved from filename L1 code.",
     "Resolved MORTA L1 description",
     "Align IfcProject.Name with MORTA spatial breakdown L1."),
    ("SBN.03", "IfcSite exists & populated",       "SPATIAL",  "CRITICAL",
     "Exactly one IfcSite with a non-empty Name must exist.",
     "IfcSite present with non-empty Name",
     "Author must create an IfcSite and give it a Name."),
    ("SBN.04", "IfcSite.Name matches L2",          "SPATIAL",  "HARD",
     "IfcSite.Name must match project-wide site name (MORTA L2).",
     "Resolved MORTA L2 description",
     "Align IfcSite.Name with MORTA spatial breakdown L2."),
    ("SBN.05", "IfcFacility exists & populated",   "SPATIAL",  "CRITICAL",
     "IfcBuilding/Bridge/Road must exist with a non-empty Name.",
     "Facility present with non-empty Name",
     "Author must create a facility entity with a Name."),
    ("SBN.06", "Facility.Name matches L3",         "SPATIAL",  "HARD",
     "Facility name must match MORTA L3 description (or exist when ZZ).",
     "Resolved MORTA L3 description",
     "Align Facility.Name with MORTA spatial breakdown L3."),
    ("SBN.07", "SpatialBreakdownL4 is allowed",    "SPATIAL",  "HARD",
     "LowerThamesCrossing.SpatialBreakdownL4 must be in allowed L4 list for this L3.",
     "One of allowed L4 values",
     "Set LowerThamesCrossing.SpatialBreakdownL4 to an allowed value."),
    ("PSET.HARD_COMPLETE", "Hard Pset properties populated", "PSET", "HARD",
     "Hard-requirement properties (ValidForSchemeDesign=true) must be populated.",
     "Non-empty value or N/A",
     "Populate required property in the authoring tool."),
    ("PSET.PSET_PRESENT",  "Required PropertySet present",   "PSET", "CRITICAL",
     "Required PropertySet must exist on the element.",
     "PropertySet present",
     "Attach the required PropertySet to the element."),
    ("CAT.EXISTS",         "Element in component catalogue", "CATALOGUE", "HARD",
     "Element Name must exist in the Arup component catalogue.",
     "Name present in catalogue",
     "Rename element to match catalogue or add to catalogue."),
    ("CAT.LAYER_MATCH",    "Model Layer matches catalogue",  "CATALOGUE", "HARD",
     "Element Layers must match the catalogue Layer.",
     "Layer matches catalogue",
     "Correct the element's layer assignment."),
    ("CAT.IFC_CLASS",      "IFC class matches catalogue",    "CATALOGUE", "HARD",
     "Element IFC class must match catalogue (no IfcElementProxy).",
     "Specific IfcClass matching catalogue",
     "Replace IfcElementProxy with catalogue-mandated class."),
    ("CAT.UNICLASS",       "Uniclass matches catalogue",     "CATALOGUE", "HARD",
     "ClassificationSummary must match cleansed catalogue Uniclass.",
     "Matches catalogue Uniclass",
     "Fix Uniclass classification on the element."),
    ("CAT.ASSET_CLASS",    "LTC.AssetClass matches catalogue","CATALOGUE","HARD",
     "LowerThamesCrossing.AssetClass must equal catalogue asset_class.",
     "Matches catalogue asset_class",
     "Correct LowerThamesCrossing.AssetClass property value."),
    ("CAT.ASSET_CODE",     "LTC.AssetCode matches catalogue", "CATALOGUE","HARD",
     "LowerThamesCrossing.AssetCode must equal catalogue asset_code.",
     "Matches catalogue asset_code",
     "Correct LowerThamesCrossing.AssetCode property value."),
    ("CAT.ASSET_NAME",     "LTC.AssetName matches catalogue", "CATALOGUE","HARD",
     "LowerThamesCrossing.AssetName must equal catalogue asset_name.",
     "Matches catalogue asset_name",
     "Correct LowerThamesCrossing.AssetName property value."),
    ("CAT.ASSET_SUBCLASS", "LTC.AssetSubClass matches catalogue","CATALOGUE","HARD",
     "LowerThamesCrossing.AssetSubClass must equal catalogue asset_subclass.",
     "Matches catalogue asset_subclass",
     "Correct LowerThamesCrossing.AssetSubClass property value."),
    ("FILE.L1_IS_TA",      "Filename L1 is TA",              "SPATIAL", "HARD",
     "First code in filename (L1) must be 'TA'.",
     "TA",
     "Rename the file so the L1 token equals TA."),
    ("FILE.L2_STARTS_S",   "Filename L2 starts with S",      "SPATIAL", "HARD",
     "Second code in filename (L2) must start with the letter 'S'.",
     "Starts with 'S'",
     "Rename the file so the L2 token begins with S."),
]

def seed_to_rows():
    return [
        {
            "RuleId": r[0], "RuleName": r[1], "Category": r[2], "Severity": r[3],
            "Description": r[4], "Expected": r[5], "Remediation": r[6], "Enabled": True,
            "Source": "seed", "IngestedAtUtc": run_ts,
        }
        for r in SEED_RULES
    ]

rows = []
fetched_from_morta = False
if MORTA_API_KEY and MORTA_RULES_VIEW:
    try:
        r = requests.get(
            f"{MORTA_BASE_URL}/table/views/{MORTA_RULES_VIEW}/rows",
            headers={"Authorization": f"Bearer {MORTA_API_KEY.strip()}", "Accept": "application/json"},
            timeout=120,
        )
        if r.ok:
            for row in (r.json() or {}).get("data", []):
                rd = row.get("rowData") or {}
                rid = str(pick(rd, SYNONYMS["RuleId"])).strip()
                if not rid: continue
                rows.append({
                    "RuleId":      rid,
                    "RuleName":    str(pick(rd, SYNONYMS["RuleName"])).strip(),
                    "Category":    str(pick(rd, SYNONYMS["Category"], "UNCATEGORISED")).strip().upper(),
                    "Severity":    str(pick(rd, SYNONYMS["Severity"], "HARD")).strip().upper(),
                    "Description": str(pick(rd, SYNONYMS["Description"])).strip(),
                    "Expected":    str(pick(rd, SYNONYMS["Expected"])).strip(),
                    "Remediation": str(pick(rd, SYNONYMS["Remediation"])).strip(),
                    "Enabled":     as_bool(pick(rd, SYNONYMS["Enabled"], True)),
                    "Source":      "morta",
                    "IngestedAtUtc": run_ts,
                })
            fetched_from_morta = len(rows) > 0
            print(f"✅ fetched {len(rows)} rules from Morta")
        else:
            print(f"⚠️  Morta {r.status_code}: {r.text[:200]}")
    except Exception as e:
        print(f"⚠️  Morta fetch failed: {e}")

if not rows:
    rows = seed_to_rows()
    print(f"🌱 seeded {len(rows)} baseline rules (Morta unavailable/empty)")

pdf = pd.DataFrame(rows)
sdf = spark.createDataFrame(pdf)

# add Rule_Sort_Key for stable ordering in visuals
category_order = F.when(F.col("Category") == "SPATIAL", 1) \
                  .when(F.col("Category") == "PSET", 2) \
                  .when(F.col("Category") == "CATALOGUE", 3) \
                  .otherwise(9)
severity_order = F.when(F.col("Severity") == "CRITICAL", 1) \
                  .when(F.col("Severity") == "HARD", 2) \
                  .when(F.col("Severity") == "SOFT", 3) \
                  .otherwise(9)
sdf = sdf.withColumn("Category_Sort", category_order) \
         .withColumn("Severity_Sort", severity_order)

(
    sdf.write.format("delta")
       .mode("overwrite").option("overwriteSchema", "true")
       .saveAsTable(DVR_DIM_RULE)
)
print(f"✅ {DVR_DIM_RULE} refreshed  (source={'morta' if fetched_from_morta else 'seed'}, rows={sdf.count()})")
display(sdf.orderBy("Category_Sort", "Severity_Sort", "RuleId"))
