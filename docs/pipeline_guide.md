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

## Scoring

- Each rule result = `Score` of **1 (PASS)** or **0 (FAIL / UNRESOLVED / NOT_APPLICABLE)**
- `NOT_APPLICABLE` rows are excluded from the denominator
- `Compliance % = Rules_Passed / (Rules_Applied - Rules_NA)`
- RAG: **GREEN ≥ 95 %**, **AMBER ≥ 75 %**, **RED < 75 %**
- Weighted Risk Score = Σ (CRITICAL × 3 + HARD × 2 + SOFT × 1)

## Running the pipeline

### First time (full refresh)
Set `FORCE_FULL = True` in notebook 01, then run 01 → 02 → 03 → 04 → 05 → 06 → 07.

### Normal run (incremental)
Run 01 → 03 → 04 → 05 → 06 in sequence. Notebook 01 skips files whose SHA-256 hash matches the last run.

### Weekly snapshot
Run notebook 07 once per week. It is idempotent.

## F2 capacity notes
- `spark.sql.shuffle.partitions` = **32** (not 200)
- Delta MERGE (DELETE + APPEND) instead of full overwrites
- Morta lookups broadcast-joined
- Run notebooks sequentially on F2
