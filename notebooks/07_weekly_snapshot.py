# =====================================================
# 07_weekly_snapshot.py
# Weekly compliance snapshot → DVR_Fact_Snapshot_Weekly
#
# Run this notebook once per week (e.g. Monday morning via
# a Fabric pipeline trigger or Power Automate).
#
# Logic:
#   1. Compute the ISO week key for today (YYYY-Www).
#   2. If a snapshot for this week already exists for every file,
#      skip (idempotent — safe to re-run on the same day).
#   3. Otherwise compute the current compliance state from
#      DVR_Fact_FileScore and DVR_Fact_RuleResult and APPEND
#      a new partition of rows.
#
# Output table: DVR_Fact_Snapshot_Weekly
#   Columns: Snapshot_YearWeek, Snapshot_Date, Source_File,
#            Category, Rules_Applied, Rules_Passed, Rules_Failed,
#            Score_Pct, RAG, Delta_Score_Pct (vs. prior week),
#            Trend (IMPROVING | DECLINING | STABLE | NEW)
# =====================================================

from datetime import datetime, date, timezone
from pyspark.sql import functions as F, Window

SNAPSHOT_TABLE  = "DVR_Fact_Snapshot_Weekly"
SCORE_TABLE     = "DVR_Fact_FileScore"
DVR_RUN_LOG     = "Dvr_Run_Log"

today      = date.today()
iso_year, iso_week, _ = today.isocalendar()
year_week  = f"{iso_year}-W{iso_week:02d}"
snap_date  = datetime.combine(today, datetime.min.time()).replace(tzinfo=timezone.utc)

print(f"📸 Snapshot week: {year_week}  ({today})")

def table_exists(n):
    try: spark.table(n).limit(1).schema; return True
    except: return False

if not table_exists(SCORE_TABLE):
    raise RuntimeError(f"{SCORE_TABLE} not found — run 06_dvr_semantic_layer.py first")

# ---------- idempotency check ----------
already_done = False
if table_exists(SNAPSHOT_TABLE):
    existing_weeks = (
        spark.table(SNAPSHOT_TABLE)
             .select("Snapshot_YearWeek").distinct()
             .filter(F.col("Snapshot_YearWeek") == year_week)
             .count()
    )
    if existing_weeks > 0:
        already_done = True
        print(f"✅ Snapshot for {year_week} already exists — skipping (idempotent)")

if not already_done:
    # ---------- current scores ----------
    current = spark.table(SCORE_TABLE)

    # ---------- prior week scores (for delta) ----------
    prev_iso_year, prev_iso_week, _ = (today - __import__("datetime").timedelta(weeks=1)).isocalendar()
    prev_year_week = f"{prev_iso_year}-W{prev_iso_week:02d}"

    if table_exists(SNAPSHOT_TABLE):
        prior = (
            spark.table(SNAPSHOT_TABLE)
                 .filter(F.col("Snapshot_YearWeek") == prev_year_week)
                 .select(
                     F.col("Source_File").alias("p_Source_File"),
                     F.col("Category").alias("p_Category"),
                     F.col("Score_Pct").alias("Prior_Score_Pct"),
                 )
        )
    else:
        schema_prior = "p_Source_File string, p_Category string, Prior_Score_Pct double"
        prior = spark.createDataFrame([], schema_prior)

    # ---------- build snapshot rows ----------
    snap = (
        current.alias("c")
        .join(
            prior.alias("p"),
            (F.col("c.Source_File") == F.col("p.p_Source_File")) &
            (F.col("c.Category")    == F.col("p.p_Category")),
            "left"
        )
        .select(
            F.lit(year_week).alias("Snapshot_YearWeek"),
            F.lit(snap_date).alias("Snapshot_Date"),
            F.lit(iso_year).alias("Snapshot_Year"),
            F.lit(iso_week).alias("Snapshot_Week"),
            F.col("c.Source_File"),
            F.col("c.Category"),
            F.col("c.Rules_Applied"),
            F.col("c.Rules_Passed"),
            F.col("c.Rules_Failed"),
            F.col("c.Rules_Unresolved"),
            F.col("c.Score_Pct"),
            F.col("c.RAG"),
            F.col("p.Prior_Score_Pct"),
            F.round(F.col("c.Score_Pct") - F.coalesce(F.col("p.Prior_Score_Pct"), F.col("c.Score_Pct")), 1)
             .alias("Delta_Score_Pct"),
            F.when(F.col("p.Prior_Score_Pct").isNull(), F.lit("NEW"))
             .when(F.col("c.Score_Pct") > F.col("p.Prior_Score_Pct") + 0.5, F.lit("IMPROVING"))
             .when(F.col("c.Score_Pct") < F.col("p.Prior_Score_Pct") - 0.5, F.lit("DECLINING"))
             .otherwise(F.lit("STABLE")).alias("Trend"),
        )
    )

    snap.write.format("delta").mode("append").saveAsTable(SNAPSHOT_TABLE)
    row_count = snap.count()
    print(f"✅ Appended {row_count} snapshot rows for {year_week}")

    # ---------- log ----------
    import uuid
    log = spark.createDataFrame([(
        str(uuid.uuid4()), "snapshot", snap_date, datetime.now(timezone.utc),
        None, None, None, None, "success",
    )], ["Run_Id","Run_Type","Started_At","Finished_At",
         "Files_Seen","Files_Processed","Files_Skipped","Files_Failed","Status"])
    log.write.format("delta").mode("append").saveAsTable(DVR_RUN_LOG)

# ---------- display recent trend ----------
if table_exists(SNAPSHOT_TABLE):
    print("\n📈 Last 4 weeks — overall compliance by file:")
    display(
        spark.table(SNAPSHOT_TABLE)
             .filter(F.col("Category") == "ALL")
             .orderBy(F.col("Source_File"), F.col("Snapshot_YearWeek").desc())
             .select("Source_File","Snapshot_YearWeek","Score_Pct","Delta_Score_Pct","Trend","RAG")
             .limit(100)
    )
