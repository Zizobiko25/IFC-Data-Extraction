# =====================================================
# 01_extract_ifc.py
# IFC ProjectWise → OneLake Delta (F2-optimised)
#
# Changes vs. legacy notebook:
#   * SHA-256 file-content hash stored in IfcProject_AllFiles.
#     Files whose bytes are identical to the last run are SKIPPED
#     even if FileUpdateTime changed. Saves parse time on re-uploads.
#   * Run log table Dvr_Run_Log records every extraction invocation
#     (Run_Id, Started_At, Finished_At, Files_Processed, Files_Skipped).
#   * Delta MERGE replaces overwrite-everything pattern on large
#     tables (Ifc_Element_Properties, Ifc_Elements) to cut F2 memory.
#   * Single-pass index over IfcElement preserved from legacy code.
#   * Partitioning by Source_File on hot tables to enable pruning.
# =====================================================

%pip install --quiet ifcopenshell

import os, time, tempfile, hashlib, uuid
from datetime import datetime, timezone
from collections import defaultdict

import requests
import ifcopenshell
from ifcopenshell.util.placement import get_local_placement
import pandas as pd
from pyspark.sql import SparkSession, Window
import pyspark.sql.functions as F
from delta.tables import DeltaTable

spark = SparkSession.builder.getOrCreate()
# F2: enable adaptive + skew handling
spark.conf.set("spark.sql.adaptive.enabled", "true")
spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "true")
spark.conf.set("spark.sql.shuffle.partitions", "32")  # F2 default is 200; too many for small data

RUN_ID       = str(uuid.uuid4())
RUN_STARTED  = datetime.now(timezone.utc)
INGEST_STR   = RUN_STARTED.isoformat()

# ---------- config ----------
USE_MORTA          = False
HARDCODED_PW_TOKEN = ""

BASE_URL       = "https://arup-uk-pw-ws.bentley.com/ws/v2.8/"
REPOSITORY_ID  = "Bentley.PW--arup-uk-pw.bentley.com~3Aarup-uk-pw-04"
FOLDER_GUID    = "485e77ac-d65f-4d9f-a1f8-c490bedeed6f"
METADATA_TABLE = "IfcProject_AllFiles"
RUN_LOG_TABLE  = "Dvr_Run_Log"

# ---------- auth ----------
if USE_MORTA:
    vault_url         = "https://fabric-integration.vault.azure.net/"
    morta_api_key     = mssparkutils.credentials.getSecret(vault_url, "morta-api-key")
    resp = requests.get(
        "https://api.morta.io/v1/hub/97b82a45-52c1-4564-815d-2695c349f9fd/secrets",
        headers={"Authorization": f"Bearer {morta_api_key}", "Accept": "application/json"},
        timeout=60,
    )
    resp.raise_for_status()
    pw_token = next(
        (i["value"] for i in resp.json().get("secrets", []) if i.get("name") == "pw-token"),
        None,
    )
    if not pw_token:
        raise RuntimeError("PW token not found in Morta secrets")
else:
    pw_token = HARDCODED_PW_TOKEN

if not pw_token:
    raise RuntimeError("PW token empty")

session = requests.Session()
session.headers.update({"Authorization": pw_token, "Accept": "application/json"})


# ---------- helpers ----------
def safe_str(v):
    if v is None:                           return ""
    if isinstance(v, (list, tuple, set)):   return "|".join(safe_str(x) for x in v)
    if isinstance(v, dict):                 return ";".join(f"{safe_str(k)}={safe_str(vv)}" for k, vv in v.items())
    if "entity_instance" in type(v).__name__:
        for a in ("GlobalId", "Identification", "Name", "ItemReference"):
            val = getattr(v, a, None)
            if val not in (None, ""):
                return str(val)
    return str(v)


def parse_properties(props_raw):
    if isinstance(props_raw, dict):
        return {k: "" if v is None else str(v) for k, v in props_raw.items()}
    if not isinstance(props_raw, str):
        return {}
    out = {}
    for p in props_raw.strip("^@{} ").split(";"):
        if "=" in p:
            k, v = p.split("=", 1)
            out[k.replace("mailto:", "").strip()] = v.strip()
    return out


def parse_iso(s):
    if not s: return None
    try:
        dt = datetime.fromisoformat(s.replace("Z", "+00:00"))
        return dt.astimezone(timezone.utc).replace(tzinfo=None) if dt.tzinfo else dt
    except Exception:
        return None


def safe_by_type(ifc, t):
    try:    return ifc.by_type(t)
    except: return []


def get_location(obj):
    try:
        p = getattr(obj, "ObjectPlacement", None)
        if not p: return "", "", ""
        m = get_local_placement(p)
        return m[0][3], m[1][3], m[2][3]
    except Exception:
        return "", "", ""


def extract_header(path):
    lines, inside = [], False
    with open(path, "r", encoding="utf-8", errors="ignore") as f:
        for line in f:
            u = line.strip().upper()
            if not inside and u == "HEADER;": inside = True
            if inside:
                lines.append(line.rstrip("\n"))
                if u == "ENDSEC;": break
    return "\n".join(lines)


def sha256_bytes(b):
    h = hashlib.sha256()
    h.update(b)
    return h.hexdigest()


def table_exists(name):
    try:
        spark.table(name).limit(1).schema
        return True
    except Exception:
        return False


def upsert_by_file(table, rows, cols, partition_by=None):
    """
    Incremental by Source_File using Delta MERGE when target exists.
    On F2 this dramatically beats full-overwrite for large tables.
    """
    if not rows:
        return
    pdf = pd.DataFrame(rows, columns=cols)
    sdf = spark.createDataFrame(pdf)

    if not table_exists(table):
        w = sdf.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
        if partition_by:
            w = w.partitionBy(*partition_by)
        w.saveAsTable(table)
        return

    # delete matching files then append (cheaper than MERGE for this grain)
    files = [r["Source_File"] for _, r in pdf[["Source_File"]].drop_duplicates().iterrows()]
    dt = DeltaTable.forName(spark, table)
    dt.delete(F.col("Source_File").isin(files))
    sdf.write.format("delta").mode("append").saveAsTable(table)


def build_all_indexes(ifc):
    """One-pass indexer: spatial, layers, materials, classifications, psets."""
    parent_of = {}
    for rel in safe_by_type(ifc, "IfcRelContainedInSpatialStructure"):
        for el in (rel.RelatedElements or []):
            parent_of[el.id()] = rel.RelatingStructure
    for rel in safe_by_type(ifc, "IfcRelAggregates"):
        for c in (rel.RelatedObjects or []):
            parent_of.setdefault(c.id(), rel.RelatingObject)

    FACILITY = {"IfcBuilding", "IfcBridge", "IfcRoad"}

    def resolve(ent):
        out = dict.fromkeys(
            ["SpaceName","SpaceGlobalId","StoreyName","StoreyGlobalId",
             "FacilityName","FacilityType","FacilityGlobalId","SiteName","ProjectName"],
            "",
        )
        seen, cur = set(), ent
        while cur and cur.id() not in seen:
            seen.add(cur.id())
            cls, nm, gid = cur.is_a(), safe_str(getattr(cur,"Name","")), safe_str(getattr(cur,"GlobalId",""))
            if   cls == "IfcSpace"          and not out["SpaceName"]:    out["SpaceName"], out["SpaceGlobalId"] = nm, gid
            elif cls == "IfcBuildingStorey" and not out["StoreyName"]:   out["StoreyName"], out["StoreyGlobalId"] = nm, gid
            elif cls in FACILITY            and not out["FacilityName"]: out["FacilityName"], out["FacilityType"], out["FacilityGlobalId"] = nm, cls, gid
            elif cls == "IfcSite"           and not out["SiteName"]:     out["SiteName"] = nm
            elif cls == "IfcProject"        and not out["ProjectName"]:  out["ProjectName"] = nm
            cur = parent_of.get(cur.id())
        return out

    layer_map = defaultdict(list)
    for rel in safe_by_type(ifc, "IfcPresentationLayerAssignment"):
        lname = safe_str(getattr(rel, "Name", ""))
        for item in (rel.AssignedItems or []):
            eid = getattr(item, "id", lambda: None)()
            if eid and lname:
                layer_map[eid].append(lname)

    mat_map = defaultdict(list)
    for rel in safe_by_type(ifc, "IfcRelAssociatesMaterial"):
        mat = rel.RelatingMaterial
        if not mat: continue
        mt = mat.is_a(); mp = ""
        try:
            if   mat.is_a("IfcMaterial"):               mp = f"Name: {mat.Name}"
            elif mat.is_a("IfcMaterialList"):           mp = " | ".join(f"Name: {m.Name}" for m in mat.Materials)
            elif mat.is_a("IfcMaterialLayerSetUsage"):  mp = " | ".join(f"Name: {ly.Material.Name}" for ly in mat.ForLayerSet.MaterialLayers)
            elif mat.is_a("IfcMaterialLayerSet"):       mp = " | ".join(f"Name: {ly.Material.Name}" for ly in mat.MaterialLayers)
        except Exception:
            pass
        for el in (rel.RelatedObjects or []):
            mat_map[el.id()].append((mt, mp))

    cls_map = defaultdict(list)
    for rel in safe_by_type(ifc, "IfcRelAssociatesClassification"):
        ref = rel.RelatingClassification
        if not ref or not ref.is_a("IfcClassificationReference"): continue
        src = getattr(ref, "ReferencedSource", None)
        cls_map_tuple = (
            safe_str(ref.is_a()),
            safe_str(getattr(ref, "Identification", "")),
            safe_str(getattr(ref, "Name", "")),
            safe_str(getattr(ref, "Description", "")),
            safe_str(getattr(src, "Name", ""))        if src else "",
            safe_str(getattr(src, "Source", ""))      if src else "",
            safe_str(getattr(src, "Edition", ""))     if src else "",
            safe_str(getattr(src, "EditionDate", "")) if src else "",
            safe_str(getattr(src, "Location", ""))    if src else "",
            safe_str(getattr(src, "Description", "")) if src else "",
        )
        for el in (rel.RelatedObjects or []):
            cls_map[el.id()].append(cls_map_tuple)

    prop_map = defaultdict(list)
    for rel in safe_by_type(ifc, "IfcRelDefinesByProperties"):
        pd_ = rel.RelatingPropertyDefinition
        if not pd_.is_a("IfcPropertySet"): continue
        pname = safe_str(getattr(pd_, "Name", ""))
        for p in (pd_.HasProperties or []):
            try:
                nv = getattr(p, "NominalValue", None)
                v  = safe_str(getattr(nv, "wrappedValue", "")) if nv else ""
                vt = nv.is_a() if nv else ""
            except Exception:
                v, vt = "", ""
            t = (pname, safe_str(getattr(p, "Name", "")), v, vt)
            for el in (rel.RelatedObjects or []):
                prop_map[el.id()].append(t)

    spatial = {el.id(): resolve(parent_of.get(el.id())) for el in safe_by_type(ifc, "IfcElement")}
    return spatial, layer_map, mat_map, cls_map, prop_map


# ---------- incremental decision ----------
FORCE_FULL = not table_exists("Ifc_Elements")
last_hash_by_file = {}
last_update_by_file = {}
if table_exists(METADATA_TABLE) and not FORCE_FULL:
    meta_df = spark.table(METADATA_TABLE).select("Source_File", "FileContentHash", "FileUpdateTime").distinct()
    # small dim, collect to driver is fine
    for r in meta_df.collect():
        last_hash_by_file[r["Source_File"]]   = r["FileContentHash"]
        last_update_by_file[r["Source_File"]] = r["FileUpdateTime"]

print(f"🟢 Run {RUN_ID}  FORCE_FULL={FORCE_FULL}  known_files={len(last_hash_by_file)}")

# ---------- fetch PW metadata ----------
query = (
    f"{BASE_URL}/Repositories/{REPOSITORY_ID}/PW_WSG/Document!poly"
    f"?api.ancestor=PW_WSG.Project-{FOLDER_GUID}"
    f"&$filter=(FileName like '*.ifc' and IsLatest eq true)"
)
ifc_files = session.get(query, timeout=60).json().get("instances", [])
print(f"📊 PW returned {len(ifc_files)} IFC files")

meta_rows     = []
to_download   = []   # [(instance_id, source_file, pw_update_str)]
skipped_count = 0

for f in ifc_files:
    props  = parse_properties(f.get("properties", {}))
    src    = safe_str(props.get("FileName", "unknown"))
    pw_upd = props.get("FileUpdateTime")
    if not FORCE_FULL and src in last_update_by_file and last_update_by_file[src] == safe_str(pw_upd):
        skipped_count += 1
        continue
    to_download.append((safe_str(f.get("instanceId")), src, pw_upd, props))

print(f"📥 {len(to_download)} to download, {skipped_count} skipped (FileUpdateTime unchanged)")

# ---------- download + hash gate + parse ----------
header_rows, project_rows, site_rows, space_rows, storey_rows, facility_rows = [], [], [], [], [], []
layer_rows, element_rows, element_prop_rows, classification_rows = [], [], [], []
material_rows, pset_prop_rows = [], []

processed = failed = hash_skipped = 0
parse_start = time.time()

for instance_id, src, pw_upd, props in to_download:
    url = f"{BASE_URL}/Repositories/{REPOSITORY_ID}/PW_WSG/Document/{instance_id}/$file"
    try:
        resp = session.get(url, timeout=300)
        resp.raise_for_status()
        content = resp.content
        content_hash = sha256_bytes(content)
    except Exception as e:
        failed += 1
        print(f"❌ {src}: download failed {e}")
        continue

    # hash gate — skip even if PW says updated
    if not FORCE_FULL and last_hash_by_file.get(src) == content_hash:
        hash_skipped += 1
        # still refresh metadata row (new PW FileUpdateTime value)
        meta_rows.append([
            safe_str(instance_id), safe_str(props.get("Name")),
            safe_str(props.get("Description") or props.get("Name") or "unknown"),
            "IfcProject", "IFC4", src,
            safe_str(props.get("FileSize")), safe_str(props.get("Version")),
            safe_str(props.get("UpdatedBy")), safe_str(props.get("CreateTime")),
            safe_str(pw_upd), content_hash, RUN_ID, INGEST_STR,
        ])
        continue

    try:
        with tempfile.NamedTemporaryFile(suffix=".ifc", delete=False) as tmp:
            tmp.write(content); tmp_path = tmp.name
        try:
            ifc = ifcopenshell.open(tmp_path)
            header = extract_header(tmp_path)
        finally:
            os.remove(tmp_path)
        processed += 1
    except Exception as e:
        failed += 1
        print(f"❌ {src}: parse failed {e}")
        continue

    meta_rows.append([
        safe_str(instance_id), safe_str(props.get("Name")),
        safe_str(props.get("Description") or props.get("Name") or "unknown"),
        "IfcProject", "IFC4", src,
        safe_str(props.get("FileSize")), safe_str(props.get("Version")),
        safe_str(props.get("UpdatedBy")), safe_str(props.get("CreateTime")),
        safe_str(pw_upd), content_hash, RUN_ID, INGEST_STR,
    ])

    spatial, layer_map, mat_map, cls_map, prop_map = build_all_indexes(ifc)

    header_rows.append([src, safe_str(header), INGEST_STR])

    for p in safe_by_type(ifc, "IfcProject"):
        project_rows.append([src, safe_str(p.id()), safe_str(getattr(p,"GlobalId","")),
            safe_str(getattr(p,"Name","")), safe_str(getattr(p,"Description","")),
            safe_str(getattr(p,"LongName","")), safe_str(getattr(p,"Phase","")), INGEST_STR])

    for s in safe_by_type(ifc, "IfcSite"):
        site_rows.append([src, safe_str(s.id()), safe_str(getattr(s,"GlobalId","")),
            safe_str(getattr(s,"Name","")), safe_str(getattr(s,"Description","")),
            safe_str(getattr(s,"LongName","")), safe_str(getattr(s,"RefLatitude","")),
            safe_str(getattr(s,"RefLongitude","")), safe_str(getattr(s,"RefElevation","")), INGEST_STR])

    for sp in safe_by_type(ifc, "IfcSpace"):
        space_rows.append([src, safe_str(sp.id()), safe_str(getattr(sp,"GlobalId","")),
            safe_str(getattr(sp,"Name","")), safe_str(getattr(sp,"LongName","")),
            safe_str(getattr(sp,"PredefinedType","")), safe_str(getattr(sp,"ObjectType","")), INGEST_STR])

    for st in safe_by_type(ifc, "IfcBuildingStorey"):
        storey_rows.append([src, safe_str(st.id()), safe_str(getattr(st,"GlobalId","")),
            safe_str(getattr(st,"Name","")), safe_str(getattr(st,"LongName","")),
            safe_str(getattr(st,"Elevation","")), INGEST_STR])

    for cls_name in ("IfcBuilding", "IfcBridge", "IfcRoad"):
        for fa in safe_by_type(ifc, cls_name):
            facility_rows.append([src, safe_str(fa.id()), safe_str(getattr(fa,"GlobalId","")),
                safe_str(getattr(fa,"Name","")), cls_name, INGEST_STR])

    seen = set()
    for tuples in prop_map.values():
        for pset, pname, _, _ in tuples:
            if (pset, pname) not in seen:
                seen.add((pset, pname))
                pset_prop_rows.append([src, pset, pname, INGEST_STR])

    for el in safe_by_type(ifc, "IfcElement"):
        eid, guid, nm, cls_, tag = el.id(), safe_str(getattr(el,"GlobalId","")), safe_str(getattr(el,"Name","")), safe_str(el.is_a()), safe_str(getattr(el,"Tag",""))
        x, y, z = get_location(el)
        sp = spatial.get(eid, {})
        layers_str = "|".join(layer_map.get(eid, []))
        mats = mat_map.get(eid, [])
        mat_summary = " | ".join(f"{mt}: {mp}" for mt, mp in mats) if mats else ""
        clss = cls_map.get(eid, [])
        cls_summary = " | ".join(f"{c[1]} {c[2]}" for c in clss if c[1] or c[2]) if clss else ""
        element_key = f"{eid}_{guid}"

        element_rows.append([
            src, safe_str(eid), guid, safe_str(getattr(el,"PredefinedType","")),
            nm, cls_, "", safe_str(getattr(el,"ObjectType","")), tag,
            safe_str(x), safe_str(y), safe_str(z),
            sp.get("SpaceName",""),    sp.get("SpaceGlobalId",""),
            sp.get("StoreyName",""),   sp.get("StoreyGlobalId",""),
            sp.get("FacilityName",""), sp.get("FacilityType",""), sp.get("FacilityGlobalId",""),
            sp.get("SiteName",""),     sp.get("ProjectName",""),
            layers_str, mat_summary, cls_summary,
            element_key, INGEST_STR,
        ])

        for lname in layer_map.get(eid, []):
            layer_rows.append([src, safe_str(eid), guid, nm, cls_, lname, element_key, INGEST_STR])

        for pset_name, prop_name, v, vt in prop_map.get(eid, []):
            element_prop_rows.append([src, guid, safe_str(eid), nm, tag, cls_, pset_name, prop_name, v, vt, element_key, INGEST_STR])

        for mt, mp in mat_map.get(eid, []):
            material_rows.append([src, guid, safe_str(eid), nm, mt, mp, element_key, INGEST_STR])

        for c in cls_map.get(eid, []):
            classification_rows.append([src, guid, safe_str(eid), nm, c[0],c[1],c[2],c[3],c[4],c[5],c[6],c[7],c[8],c[9], element_key, INGEST_STR])

parse_dur = time.time() - parse_start
print(f"✅ parsed={processed} failed={failed} hash_skipped={hash_skipped} t={parse_dur:.1f}s")

# ---------- write ----------
meta_cols = ["ExpressID","GlobalId","Name","Class","ifc_schema","Source_File",
             "FileSize","Version","UpdatedBy","CreateTime","FileUpdateTime",
             "FileContentHash","Run_Id","IngestedAtUtc"]

if meta_rows:
    upsert_by_file(METADATA_TABLE, meta_rows, meta_cols)

if processed > 0:
    upsert_by_file("Ifc_Header", header_rows,
        ["Source_File","IFC_Header_String","IngestedAtUtc"])

    upsert_by_file("Ifc_Project", project_rows,
        ["Source_File","ExpressID","GlobalId","Name","Description","LongName","Phase","IngestedAtUtc"])

    upsert_by_file("Ifc_Site", site_rows,
        ["Source_File","ExpressID","GlobalId","Name","Description","LongName",
         "RefLatitude","RefLongitude","RefElevation","IngestedAtUtc"])

    upsert_by_file("Ifc_Space", space_rows,
        ["Source_File","ExpressID","GlobalId","Name","LongName","PredefinedType","ObjectType","IngestedAtUtc"])

    upsert_by_file("Ifc_BuildingStorey", storey_rows,
        ["Source_File","ExpressID","GlobalId","Name","LongName","Elevation","IngestedAtUtc"])

    upsert_by_file("Ifc_Facility", facility_rows,
        ["Source_File","ExpressID","GlobalId","Name","FacilityType","IngestedAtUtc"])

    upsert_by_file("Ifc_Layers", layer_rows,
        ["Source_File","ExpressID","GlobalId","Name","Class","LayerName","ElementKey","IngestedAtUtc"],
        partition_by=["Source_File"])

    upsert_by_file("Ifc_Elements", element_rows,
        ["Source_File","ExpressID","GlobalId","PredefinedType","Name","Class","Level",
         "ObjectType","Tag","X","Y","Z",
         "SpaceName","SpaceGlobalId","StoreyName","StoreyGlobalId",
         "FacilityName","FacilityType","FacilityGlobalId","SiteName","ProjectName",
         "Layers","MaterialSummary","ClassificationSummary","ElementKey","IngestedAtUtc"],
        partition_by=["Source_File"])

    upsert_by_file("Ifc_Element_Properties", element_prop_rows,
        ["Source_File","GlobalId","ExpressID","ElementName","Tag","Class","PropertySet",
         "PropertyName","PropertyValue","PropertyType","ElementKey","IngestedAtUtc"],
        partition_by=["Source_File"])

    upsert_by_file("Ifc_Materials", material_rows,
        ["Source_File","GlobalId","ExpressID","Name","MaterialType","MaterialProperties","ElementKey","IngestedAtUtc"])

    upsert_by_file("Ifc_Classifications", classification_rows,
        ["Source_File","GlobalId","ExpressID","Name","ClassificationType","Identification",
         "ClassificationName","ClassificationDescription","ParentClassificationName",
         "ParentClassificationSource","Edition","EditionDate","Location",
         "AdditionalDescription","ElementKey","IngestedAtUtc"])

    upsert_by_file("Ifc_Pset_Properties", pset_prop_rows,
        ["Source_File","PropertySetName","PropertyName","IngestedAtUtc"])

# ---------- pivot (only if anything processed) ----------
if processed > 0:
    sdf = spark.table("Ifc_Element_Properties")
    filter_sets = ["IfcClassification","IfcMaterial","ifcQuantities","IfcQuantities","LowerThamesCrossing"]
    id_cols = ["Source_File","ElementKey","GlobalId","ExpressID","ElementName","Tag","Class"]
    wp = Window.partitionBy("ElementKey","PropNameNorm").orderBy("Source_File")
    we = Window.partitionBy("ElementKey").orderBy("Source_File")
    piv = (
        sdf.filter(F.col("PropertySet").isin(filter_sets) & F.col("Source_File").isNotNull())
           .withColumn("PropNameNorm", F.lower(F.concat_ws(".", "PropertySet", "PropertyName")))
           .withColumn("rn_p", F.row_number().over(wp)).filter("rn_p = 1").drop("rn_p")
           .select(*id_cols, "PropNameNorm", "PropertyValue")
           .groupBy(*id_cols).pivot("PropNameNorm").agg(F.first("PropertyValue"))
           .withColumn("rn", F.row_number().over(we)).filter("rn = 1").drop("rn")
    )
    invalid = [' ',',',';','{','}','(',')','\n','\t','=']
    for c in piv.columns:
        nc = c
        for ch in invalid: nc = nc.replace(ch, '_')
        if nc != c: piv = piv.withColumnRenamed(c, nc)
    piv.write.format("delta").mode("overwrite").option("overwriteSchema","true").saveAsTable("Ifc_Element_Properties_Pivot")

# ---------- run log ----------
run_log_row = [(
    RUN_ID, "extract", RUN_STARTED, datetime.now(timezone.utc),
    len(ifc_files), processed, skipped_count + hash_skipped, failed,
    "success" if failed == 0 else ("partial" if processed > 0 else "failed"),
)]
run_log_df = spark.createDataFrame(run_log_row, [
    "Run_Id","Run_Type","Started_At","Finished_At",
    "Files_Seen","Files_Processed","Files_Skipped","Files_Failed","Status"
])
if table_exists(RUN_LOG_TABLE):
    run_log_df.write.format("delta").mode("append").saveAsTable(RUN_LOG_TABLE)
else:
    run_log_df.write.format("delta").mode("overwrite").saveAsTable(RUN_LOG_TABLE)

print(f"🎉 Run {RUN_ID} done  processed={processed}  skipped={skipped_count + hash_skipped}  failed={failed}")
