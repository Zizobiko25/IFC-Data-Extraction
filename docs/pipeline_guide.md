# IFC Data Validation Pipeline — Operations Guide

## Architecture

```
ProjectWise
    │
    ▼
01_extract_ifc.py          →  Ifc_* raw tables  +  Dvr_Run_Log
    │
    ├── 02_morta_rules_sync.py  →  DVR_Dim_Rule  (run after any Morta rule change)
    │
    ├── 03_validate_spatial.py  ─┐
    ├── 04_validate_psets.py    ─┤→  DVR_Fact_RuleResult
    └── 05_validate_catalogue.py─┘
    │
    ├── 06_dvr_semantic_layer.py →  DVR_Dim_* + DVR_Fact_FileScore
    │
    └── 07_weekly_snapshot.py   →  DVR_Fact_Snapshot_Weekly  (run weekly)
```

## Tables produced

### Raw extraction (existing — untouched)
| Table | Description |
|---|---|
| `Ifc_Elements` | All elements, enriched with spatial + layer info |
| `Ifc_Element_Properties` | Every property set/property/value triplet |
| `Ifc_Classifications` | Uniclass / classification references |
| `Ifc_Materials` | Material associations |
| `Ifc_Layers` | Presentation layer assignments |
| `Ifc_Project / Site / Space / BuildingStorey / Facility` | Spatial hierarchy |
| `Ifc_Header` | IFC file header strings |
| `Ifc_Pset_Properties` | Unique pset × property structure per file |
| `Ifc_Element_Properties_Pivot` | Pivoted properties for key psets |
| `IfcProject_AllFiles` | File metadata incl. `FileContentHash`, `Run_Id` |
| `Dvr_Run_Log` | Every notebook run timestamped |

### Existing validation (untouched)
`ifc_elements_validated`, `ifc_elements_validation_results_wide`,
`ifc_elements_validation_summary`, `Ifc_Pset_Completeness_Detail`,
`Ifc_Pset_Completeness_Score`, `ifc_element_component_catalogue_checks`,
`ifc_element_component_catalogue_checks_summary`, `component_catalogue_issues`

### DVR_ semantic layer (new)
| Table | Description |
|---|---|
| `DVR_Dim_Date` | Calendar spine 2020–2030 |
| `DVR_Dim_File` | One row per IFC file, incl. compliance KPIs |
| `DVR_Dim_Element` | One row per element (latest snapshot) |
| `DVR_Dim_Rule` | Rule catalogue (from Morta or seeded defaults) |
| `DVR_Fact_RuleResult` | **Grain:** element × rule × run. Score 0/1, Result, ActualValue, ExpectedValue, Details |
| `DVR_Fact_FileScore` | Aggregated score per file × category (current) |
| `DVR_Fact_Snapshot_Weekly` | Weekly compliance snapshot with WoW delta and Trend |

## Rule IDs

| ID | Rule | Category | Severity |
|---|---|---|---|
| `FILE.L1_IS_TA` | Filename L1 = TA | SPATIAL | HARD |
| `FILE.L2_STARTS_S` | Filename L2 starts with S | SPATIAL | HARD |
| `SBN.01` | IfcProject exists | SPATIAL | CRITICAL |
| `SBN.02` | IfcProject.Name matches L1 | SPATIAL | HARD |
| `SBN.03` | IfcSite exists & populated | SPATIAL | CRITICAL |
| `SBN.04` | IfcSite.Name matches L2 | SPATIAL | HARD |
| `SBN.05` | Facility exists & populated | SPATIAL | CRITICAL |
| `SBN.06` | Facility.Name matches L3 | SPATIAL | HARD |
| `SBN.07` | SpatialBreakdownL4 valid | SPATIAL | HARD |
| `PSET.PSET_PRESENT` | Required Pset exists | PSET | CRITICAL |
| `PSET.PROP.<pset>.<prop>` | Individual property populated | PSET | HARD |
| `CAT.EXISTS` | Element in catalogue | CATALOGUE | HARD |
| `CAT.LAYER_MATCH` | Layer matches catalogue | CATALOGUE | HARD |
| `CAT.IFC_CLASS` | IFC class matches catalogue | CATALOGUE | HARD |
| `CAT.UNICLASS` | Uniclass matches catalogue | CATALOGUE | HARD |
| `CAT.ASSET_CLASS/CODE/NAME/SUBCLASS` | LTC properties match | CATALOGUE | HARD |

## Scoring

- Each rule result = `Score` of **1 (PASS)** or **0 (FAIL / UNRESOLVED / NOT_APPLICABLE)**
- `NOT_APPLICABLE` rows are excluded from the denominator so they don't reduce scores
- `Compliance % = Rules_Passed / (Rules_Applied - Rules_NA)`
- RAG: **GREEN ≥ 95 %**, **AMBER ≥ 75 %**, **RED < 75 %**
- Weighted Risk Score = Σ (CRITICAL failures × 3 + HARD × 2 + SOFT × 1)

## Running the pipeline

### First time (full refresh)
Set `FORCE_FULL = True` in notebook 01, then run 01 → 02 → 03 → 04 → 05 → 06 → 07.
Reset `FORCE_FULL = False` afterwards.

### Normal run (incremental)
Run 01 → 03 → 04 → 05 → 06 in sequence.  
Notebook 01 skips files whose SHA-256 hash matches the last run.  
Validators 03–05 scope to files ingested since the last extract run.

### Rule catalogue update
Run only notebook 02 (`02_morta_rules_sync.py`) after changing rules in Morta,  
then re-run 03–06 to re-score with the updated rule set.

### Weekly snapshot
Run notebook 07 once per week. It is idempotent — re-running on the same week is safe.

## Power BI report (PBIP)

File: `powerbi/IFC_DVR_Report.pbip`

Open with **Power BI Desktop ≥ April 2023**.

Pages:
| Page | Primary audience |
|---|---|
| 📊 Executive Overview | Senior management — KPI cards, RAG donut, top failing rules |
| 📁 File Scorecard | BIM Managers — compliance heatmap by file × rule, category gauges |
| 🔧 CAD User Drilldown | CAD/Revit users — element-level failure table with location, remediation |
| 📋 Rule Explorer | QA leads — rule-level drill, description & remediation reference |
| 📈 Trend & Progress | PMO / leads — weekly compliance trend, WoW movers, stagnant files |

### Connecting to your Fabric Lakehouse
1. Open the PBIP in Power BI Desktop.
2. **Transform Data → Data source settings** → update the Fabric SQL endpoint.
3. All DVR_ tables are read via DirectLake or Import depending on your capacity settings.

## F2 capacity notes
- `spark.sql.shuffle.partitions` is set to **32** (not default 200) — keeps tasks right-sized for F2.
- Delta MERGE (`DELETE` then `APPEND`) is used instead of full overwrites for large tables.
- Morta lookups are broadcast-joined (they are small).
- Avoid running all notebooks concurrently on F2 — run sequentially per the order above.
