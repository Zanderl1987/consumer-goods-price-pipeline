# Databricks notebook source
# MAGIC %md
# MAGIC # Gas and grocery prices: how fast do wholesale costs reach the shelf?
# MAGIC
# MAGIC When the wholesale price of gasoline rises, pump prices follow. When it falls, do they follow just as
# MAGIC fast? This notebook rebuilds the tables of
# MAGIC [`consumer-goods-price-pipeline`](https://github.com/Zanderl1987/consumer-goods-price-pipeline) as
# MAGIC Delta tables in Unity Catalog, then asks the same question of gasoline (nine US regions) and of
# MAGIC groceries (farm price against shelf price).
# MAGIC
# MAGIC | Source | What it gives | Grain |
# MAGIC |---|---|---|
# MAGIC | EIA gasoline spot | wholesale price at three trading hubs | day |
# MAGIC | EIA gasoline retail | regular pump price, US and 8 regions | week (Mondays) |
# MAGIC | USDA NASS prices received | what farmers are paid | month |
# MAGIC | BLS average prices | what shoppers pay in stores | month |
# MAGIC
# MAGIC ```
# MAGIC  4 public sources ──> pipeline (local) ──> Hugging Face dataset (pinned revision)
# MAGIC   this notebook:  bronze (raw copy + lineage) ──> silver (typed, de-duplicated, constrained)
# MAGIC                   ──> gold (retail vs wholesale per week; farm vs shelf per month)
# MAGIC ```
# MAGIC
# MAGIC **Sections**
# MAGIC 1. Bronze: land the Hugging Face tables with lineage columns
# MAGIC 2. Silver: types, de-duplication, CHECK constraints
# MAGIC 3. Gold: weekly gas retail vs wholesale, monthly farm vs shelf
# MAGIC 4. Gasoline: the history and the lag length (chosen once, on pre-2010 US data)
# MAGIC 5. The model per area: Spark SQL features, Spark ML fit, numpy cross-check
# MAGIC 6. Rockets and feathers: the pre-registered verdict, pass-through curves, MLflow
# MAGIC 7. Farm to shelf: farm and shelf prices indexed, the best lag, egg farm share
# MAGIC 8. Unity Catalog: a SQL function and a dashboard view
# MAGIC 9. What the data does and doesn't say
# MAGIC
# MAGIC Run on **Serverless** compute (not a SQL warehouse). Widgets set the catalog, the schema, whether
# MAGIC tables are written to Unity Catalog or kept as session views, and the dataset revision to read.

# COMMAND ----------

# MAGIC %pip install -q "plotly>=5.22" "mlflow-skinny[databricks]>=2.16" "huggingface_hub>=0.24"

# COMMAND ----------

try:
    dbutils.library.restartPython()  # noqa: F821  (Databricks only)
except NameError:
    pass

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC Widgets, the Spark session, a chart theme, and small helpers. `sql()` runs Spark SQL with
# MAGIC `{table}` placeholders resolved to the full Unity Catalog name (or a session view when Delta
# MAGIC writes are off). The dataset revision is resolved to a commit sha and printed, so a rerun reads
# MAGIC exactly the same files.

# COMMAND ----------

import math
import os
import sys
import time
from datetime import datetime, timezone
from statistics import NormalDist

import numpy as np
import pandas as pd
import plotly.graph_objects as go
import plotly.io as pio
from plotly.subplots import make_subplots

ON_DATABRICKS = "dbutils" in globals()

if ON_DATABRICKS:
    dbutils.widgets.text("catalog", "workspace", "Catalog")  # noqa: F821
    dbutils.widgets.text("schema", "consumer_goods", "Schema")  # noqa: F821
    dbutils.widgets.dropdown("write_delta", "yes", ["yes", "no"], "Write Delta tables")  # noqa: F821
    dbutils.widgets.text("hf_revision", "main", "Hugging Face revision")  # noqa: F821
    W = {k: dbutils.widgets.get(k) for k in ["catalog", "schema", "write_delta", "hf_revision"]}  # noqa: F821
else:
    W = {"catalog": "workspace", "schema": "consumer_goods", "write_delta": "no", "hf_revision": "main"}
    from pyspark.sql import SparkSession
    spark = (SparkSession.builder.master("local[4]").appName("consumer_goods_lakehouse")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.execution.arrow.pyspark.enabled", "true")
             .config("spark.sql.shuffle.partitions", "8")
             .config("spark.ui.enabled", "false").config("spark.ui.showConsoleProgress", "false").getOrCreate())

from pyspark.sql import DataFrame as SparkDF  # noqa: E402
from pyspark.sql import Window  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

CATALOG, SCHEMA = W["catalog"], W["schema"]
WRITE_DELTA = W["write_delta"] == "yes" and ON_DATABRICKS
if WRITE_DELTA:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA} "
              "COMMENT 'Gas and grocery price pass-through, from consumer-goods-price-pipeline'")

TABLES: set[str] = set()


def N(name: str) -> str:
    """Full name of a notebook table: catalog.schema.name for Delta, else the session view name."""
    return f"{CATALOG}.{SCHEMA}.{name}" if WRITE_DELTA else name


def sql(q: str) -> SparkDF:
    """Spark SQL with {table} placeholders filled in from the tables this notebook created."""
    return spark.sql(q.format(**{t: N(t) for t in TABLES}))


def land(sdf: SparkDF, name: str, comment: str, cluster_by: list[str] | None = None) -> SparkDF:
    """Write a Spark DataFrame as a Delta table (with comment and liquid clustering) or a session view."""
    TABLES.add(name)
    if WRITE_DELTA:
        w = sdf.write.mode("overwrite").option("overwriteSchema", "true")
        alter_cluster = False
        if cluster_by:
            try:
                w = w.clusterBy(*cluster_by)
            except AttributeError:  # DataFrameWriter.clusterBy is missing on older Serverless clients
                alter_cluster = True
        w.saveAsTable(N(name))
        if alter_cluster:
            spark.sql(f"ALTER TABLE {N(name)} CLUSTER BY ({', '.join(cluster_by)})")
        spark.sql(f"COMMENT ON TABLE {N(name)} IS '{comment.replace(chr(39), chr(39) * 2)}'")
    elif ON_DATABRICKS:
        sdf.createOrReplaceTempView(name)
    else:
        sdf.cache().createOrReplaceTempView(name)  # local Spark only; serverless has no DataFrame cache
    return spark.table(N(name))


# ---- chart theme: the same palette as the other pipeline notebooks ----
PALETTE = ["#2a78d6", "#eb6834", "#1baf7a", "#eda100", "#e87ba4", "#008300", "#6250d6", "#e34948"]
SEQ = ["#cde2fb", "#9ec5f4", "#6da7ec", "#3987e5", "#256abf", "#184f95", "#0d366b"]
SEQ_SCALE = [[i / (len(SEQ) - 1), c] for i, c in enumerate(SEQ)]
NEG, NEUTRAL, POS = "#e34948", "#a8a69e", "#2a78d6"
INK, INK2, MUTED, GRID, AXIS, SURFACE = "#0b0b0b", "#52514e", "#898781", "#e1e0d9", "#c3c2b7", "#fcfcfb"


_axis = dict(gridcolor=GRID, linecolor=AXIS, zerolinecolor=AXIS, tickfont=dict(color=MUTED),
             title=dict(font=dict(color=INK2)))
pio.templates["pipelines"] = go.layout.Template(layout=dict(
    font=dict(family="system-ui, -apple-system, Segoe UI, sans-serif", color=INK, size=13),
    paper_bgcolor=SURFACE, plot_bgcolor=SURFACE, colorway=PALETTE, xaxis=_axis, yaxis=_axis,
    hovermode="closest", title=dict(font=dict(size=17), x=0, xanchor="left"),
    legend=dict(orientation="v", x=1.02, xanchor="left", y=1, yanchor="top", title=None),
    margin=dict(l=60, r=30, t=80, b=50), hoverlabel=dict(bgcolor="white", font=dict(color=INK))))
pio.templates.default = "pipelines"


def show(fig, height=480, subtitle=None):
    if subtitle:
        t = fig.layout.title.text or ""
        fig.update_layout(title=dict(text=f"{t}<br><span style='font-size:12px;color:{INK2}'>{subtitle}</span>"),
                          margin=dict(t=105 + 30 * subtitle.count("<br>")))
    fig.update_layout(height=height, legend_title_text="")
    fig.update_xaxes(automargin=True)
    fig.update_yaxes(automargin=True)
    fig.show()


def html(s: str):
    if ON_DATABRICKS:
        displayHTML(s)  # noqa: F821
    else:
        from IPython.display import HTML, display as _d
        _d(HTML(s))


def table(df, n=50):
    if isinstance(df, SparkDF):
        df = df.limit(n).toPandas()
    if ON_DATABRICKS:
        display(df.head(n))  # noqa: F821
    else:
        print(df.head(n).to_string())


def tiles(items):
    """Row of stat tiles: [(label, value, note), ...]."""
    cells = "".join(
        f"<div style='flex:1;min-width:150px;padding:14px 16px;border:1px solid rgba(11,11,11,.10);"
        f"border-radius:10px;background:{SURFACE}'><div style='font-size:12px;color:{INK2}'>{label}</div>"
        f"<div style='font-size:28px;font-weight:600;color:{INK};margin-top:2px'>{value}</div>"
        f"<div style='font-size:12px;color:{MUTED};margin-top:2px'>{note}</div></div>"
        for label, value, note in items)
    html(f"<div style='display:flex;flex-wrap:wrap;gap:12px;font-family:system-ui,sans-serif'>{cells}</div>")


# ---- Tufte sparkline tables: word-sized lines inside a table, numbers beside them ----
GLANCE_CSS = (
    "<style>.gl{font-family:system-ui,-apple-system,'Segoe UI',sans-serif;font-size:13px;color:" + INK + ";"
    "border-collapse:collapse;font-variant-numeric:tabular-nums;margin:4px 0 12px}"
    ".gl th{font-weight:600;color:" + INK2 + ";text-align:right;padding:4px 0 4px 18px;"
    "border-bottom:1px solid " + AXIS + "}"
    ".gl td{text-align:right;padding:3px 0 3px 18px;vertical-align:middle}"
    ".gl th:first-child,.gl td:first-child{text-align:left;padding-left:0}"
    ".gl td.sp{padding-left:14px}.gl .mut{color:" + MUTED + "}"
    ".gl tr.grp td{padding-top:10px;font-weight:600;color:" + INK2 + ";text-align:left}"
    ".glcap{font-family:system-ui,sans-serif;font-size:12px;color:" + INK2 + ";margin:0 0 4px}</style>")


def spark_svg(values, w=130, h=22, color=MUTED, accent=None):
    """A sparkline: the series as a thin line, the middle half of its values as a faint band (the
    'normal range'), and the latest value as a dot. No axes: the table cells beside it carry the numbers."""
    v = np.asarray(values, dtype=float)
    v = v[np.isfinite(v)]
    if len(v) < 2:
        return ""
    lo, hi = float(v.min()), float(v.max())
    span = (hi - lo) or 1.0

    def y(val):
        return h - 2.5 - (val - lo) / span * (h - 5)

    xs = np.linspace(1.5, w - 3.5, len(v))
    q1, q3 = np.percentile(v, [25, 75])
    pts = " ".join(f"{a:.1f},{y(b):.1f}" for a, b in zip(xs, v))
    return (f'<svg width="{w}" height="{h}" viewBox="0 0 {w} {h}" style="vertical-align:middle">'
            f'<rect x="0" y="{y(q3):.1f}" width="{w}" height="{max(y(q1) - y(q3), 0.5):.1f}" '
            f'fill="{GRID}" opacity="0.7"/>'
            f'<polyline points="{pts}" fill="none" stroke="{color}" stroke-width="1.2" stroke-linejoin="round"/>'
            f'<circle cx="{xs[-1]:.1f}" cy="{y(v[-1]):.1f}" r="2.3" fill="{accent or PALETTE[0]}"/></svg>')


def glance(headers, rows, caption=None):
    """Render a sparkline table. rows: lists of cell HTML; a row given as a plain string is a group label."""
    body = "".join(f'<tr class="grp"><td colspan="{len(headers)}">{r}</td></tr>' if isinstance(r, str)
                   else "<tr>" + "".join(f'<td class="sp">{c}</td>' if str(c).startswith("<svg") else f"<td>{c}</td>"
                                         for c in r) + "</tr>" for r in rows)
    cap = f'<div class="glcap">{caption}</div>' if caption else ""
    html(GLANCE_CSS + cap + '<table class="gl"><tr>' + "".join(f"<th>{x}</th>" for x in headers) + "</tr>"
         + body + "</table>")


def pct_cell(x, digits=0):
    """A signed percent change in text ink: the sign carries direction, so color is not needed."""
    return "&ndash;" if x is None or not np.isfinite(x) else f"{x:+.{digits}%}"



# ---- what to study: gas areas and their wholesale series; farm-to-shelf pairs ----
AREAS: dict[str, tuple[str, str]] = {
    "NUS": ("US average", "EER_EPMRU_PF4_RGC_DPG"),
    "R10": ("East Coast", "EER_EPMRU_PF4_Y35NY_DPG"),
    "R1X": ("New England", "EER_EPMRU_PF4_Y35NY_DPG"),
    "R1Y": ("Central Atlantic", "EER_EPMRU_PF4_Y35NY_DPG"),
    "R1Z": ("Lower Atlantic", "EER_EPMRU_PF4_Y35NY_DPG"),
    "R20": ("Midwest", "EER_EPMRU_PF4_RGC_DPG"),
    "R30": ("Gulf Coast", "EER_EPMRU_PF4_RGC_DPG"),
    "R40": ("Rocky Mountain", "EER_EPMRU_PF4_RGC_DPG"),
    "R50": ("West Coast", "EER_EPMRR_PF4_Y05LA_DPG"),
}
# pair -> (USDA description prefix, BLS series id)
PAIRS: dict[str, tuple[str, str]] = {
    "eggs": ("EGGS, TABLE - PRICE RECEIVED, MEASURED IN $ / DOZEN", "APU0000708111"),
    "chicken": ("CHICKENS, BROILERS - PRICE RECEIVED, MEASURED IN $ / LB", "APU0000706111"),
    "bacon": ("HOGS - PRICE RECEIVED, MEASURED IN $ / CWT", "APU0000704111"),
    "ground beef": ("CATTLE, STEERS & HEIFERS, GE 500 LBS - PRICE RECEIVED, MEASURED IN $ / CWT", "APU0000703112"),
    "milk": ("MILK - PRICE RECEIVED, MEASURED IN $ / CWT", "APU0000709112"),
    "flour": ("WHEAT - PRICE RECEIVED, MEASURED IN $ / BU", "APU0000701111"),
    "potatoes": ("POTATOES, FRESH MARKET - PRICE RECEIVED, MEASURED IN $ / CWT", "APU0000712112"),
    "oranges": ("ORANGES, FRESH MARKET - PRICE RECEIVED, MEASURED IN $ / BOX, FOB", "APU0000711311"),
    "strawberries": ("STRAWBERRIES, FRESH MARKET - PRICE RECEIVED, MEASURED IN $ / CWT", "APU0000711415"),
    "tomatoes": ("TOMATOES, IN THE OPEN, FRESH MARKET - PRICE RECEIVED, MEASURED IN $", "APU0000712311"),
    "rice": ("RICE, LONG GRAIN - PRICE RECEIVED, MEASURED IN $ / CWT", "APU0000701312"),
}

from huggingface_hub import HfApi, hf_hub_download  # noqa: E402

REPO = "ZanderL1337/consumer-goods-price-pipeline"
HF_SHA = HfApi().dataset_info(REPO, revision=W["hf_revision"]).sha
sys.path.insert(0, os.getcwd())
import passthrough  # noqa: E402

print(f"spark {spark.version} | Delta writes: {WRITE_DELTA} | target: {CATALOG}.{SCHEMA}")
print(f"dataset {REPO} | revision '{W['hf_revision']}' -> commit {HF_SHA}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Bronze: land the source tables as-is
# MAGIC Bronze keeps the source rows untouched and adds three lineage columns: which file a row came from,
# MAGIC which dataset commit, and when it was loaded. Each table is one Parquet file in the Hugging Face
# MAGIC dataset; pandas reads it and `createDataFrame` hands it to Spark through Arrow.

# COMMAND ----------

LOADED_AT = datetime.now(timezone.utc).isoformat(timespec="seconds")
BRONZE = {
    "bronze_gas_spot": ("eia_gas_spot", "EIA daily wholesale gasoline spot prices, raw copy"),
    "bronze_gas_retail": ("eia_gas_retail", "EIA weekly retail gasoline prices by region and grade, raw copy"),
    "bronze_prices_received": ("usda_prices_received", "USDA NASS monthly prices received by farmers, raw copy"),
    "bronze_avg_prices": ("bls_avg_prices", "BLS monthly average retail prices of grocery items, raw copy"),
}
t0 = time.time()
for name, (src, comment) in BRONZE.items():
    path = hf_hub_download(REPO, f"{src}/{src}.parquet", repo_type="dataset", revision=HF_SHA)
    pdf = pd.read_parquet(path)
    sdf = (spark.createDataFrame(pdf)
           .withColumn("_source_file", F.lit(f"{src}/{src}.parquet"))
           .withColumn("_hf_revision", F.lit(HF_SHA))
           .withColumn("_loaded_at", F.lit(LOADED_AT)))
    land(sdf, name, comment)
print(f"bronze landed in {time.time() - t0:.1f}s")
table(sql("""
    SELECT 'bronze_gas_spot' AS table_name, COUNT(*) AS n_rows FROM {bronze_gas_spot}
    UNION ALL SELECT 'bronze_gas_retail', COUNT(*) FROM {bronze_gas_retail}
    UNION ALL SELECT 'bronze_prices_received', COUNT(*) FROM {bronze_prices_received}
    UNION ALL SELECT 'bronze_avg_prices', COUNT(*) FROM {bronze_avg_prices}
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Silver: typed, de-duplicated, constrained
# MAGIC - Timestamps and date strings become real `DATE`s; the source `month` and `year` columns are dropped
# MAGIC   (they describe when a file was fetched, not the price).
# MAGIC - Gas retail keeps regular grade only (`EPMR`); farm and shelf prices keep only the 11 pinned pairs.
# MAGIC - A re-fetch can store the same observation twice. Silver keeps the most recently fetched copy of
# MAGIC   each natural key and prints how many rows that removed.
# MAGIC - Delta tables get a `CHECK (price > 0)` constraint, so a bad write is rejected instead of charted.

# COMMAND ----------


def dedupe(sdf: SparkDF, keys: list[str], label: str) -> SparkDF:
    """Keep the latest-fetched row per natural key (window, because local Spark has no QUALIFY)."""
    rest = [c for c in sdf.columns if c not in keys and c != "fetched_at"]
    w = Window.partitionBy(*keys).orderBy(F.col("fetched_at").desc(), *[F.col(c).desc() for c in rest])
    out = sdf.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn", "fetched_at")
    n_in, n_out = sdf.count(), out.count()
    print(f"{label}: {n_in:,} rows in, {n_out:,} out, {n_in - n_out:,} duplicates removed")
    return out


spot = dedupe(sql("""
    SELECT to_date(date) AS obs_date, series, CAST(price_usd_gallon AS DOUBLE) AS price, fetched_at
    FROM {bronze_gas_spot} WHERE price_usd_gallon IS NOT NULL
"""), ["series", "obs_date"], "silver_gas_spot")
spot = land(spot, "silver_gas_spot", "Daily wholesale gasoline spot price in USD per gallon, one row per series and day")

retail = dedupe(sql("""
    SELECT to_date(date) AS obs_date, duoarea, CAST(price_usd_gallon AS DOUBLE) AS price, fetched_at
    FROM {bronze_gas_retail} WHERE product = 'EPMR' AND price_usd_gallon IS NOT NULL
"""), ["duoarea", "obs_date"], "silver_gas_retail")
retail = land(retail, "silver_gas_retail", "Weekly regular-grade retail gasoline price in USD per gallon, one row per area and Monday")

pair_map = spark.createDataFrame(
    [(p, usda, bls) for p, (usda, bls) in PAIRS.items()], "pair string, usda_prefix string, bls_series string")
matched = (sql("SELECT DISTINCT description FROM {bronze_prices_received}")
           .join(pair_map, F.col("description").startswith(F.col("usda_prefix")))
           .groupBy("pair").agg(F.countDistinct("description").alias("n_desc")).toPandas())
bad_match = matched[matched["n_desc"] != 1]
assert len(matched) == len(PAIRS) and bad_match.empty, (
    "each pair must match exactly one USDA description: " + matched.to_string())
farm = dedupe(
    sql("SELECT * FROM {bronze_prices_received}")
    .join(pair_map, F.col("description").startswith(F.col("usda_prefix")))
    .select("pair", F.to_date("date").alias("obs_month"), F.col("value").cast("double").alias("farm_price"),
            F.col("unit").alias("farm_unit"), "fetched_at")
    .where("farm_price IS NOT NULL"), ["pair", "obs_month"], "silver_farm")
land(farm, "silver_farm", "Monthly national price received by farmers per pair, in the unit USDA reports")

shelf = dedupe(
    sql("SELECT * FROM {bronze_avg_prices}")
    .join(pair_map, F.col("series_id") == F.col("bls_series"))
    .select("pair", F.to_date("date").alias("obs_month"), F.col("price").cast("double").alias("retail_price"),
            "fetched_at")
    .where("retail_price IS NOT NULL"), ["pair", "obs_month"], "silver_retail_food")
land(shelf, "silver_retail_food", "Monthly BLS average shelf price per pair, USD per the item's unit")

if WRITE_DELTA:
    for t, col in [("silver_gas_spot", "price"), ("silver_gas_retail", "price"),
                   ("silver_farm", "farm_price"), ("silver_retail_food", "retail_price")]:
        spark.sql(f"ALTER TABLE {N(t)} DROP CONSTRAINT IF EXISTS {col}_positive")
        spark.sql(f"ALTER TABLE {N(t)} ADD CONSTRAINT {col}_positive CHECK ({col} > 0)")

# COMMAND ----------

gates = sql("""
    SELECT 'duplicate spot (series, day)' AS gate, COUNT(*) - COUNT(DISTINCT series, obs_date) AS failures FROM {silver_gas_spot}
    UNION ALL SELECT 'duplicate retail (area, week)', COUNT(*) - COUNT(DISTINCT duoarea, obs_date) FROM {silver_gas_retail}
    UNION ALL SELECT 'duplicate farm (pair, month)', COUNT(*) - COUNT(DISTINCT pair, obs_month) FROM {silver_farm}
    UNION ALL SELECT 'duplicate shelf (pair, month)', COUNT(*) - COUNT(DISTINCT pair, obs_month) FROM {silver_retail_food}
    UNION ALL SELECT 'non-positive spot gas', COUNT_IF(price <= 0) FROM {silver_gas_spot}
    UNION ALL SELECT 'non-positive retail gas', COUNT_IF(price <= 0) FROM {silver_gas_retail}
    UNION ALL SELECT 'non-positive farm prices', COUNT_IF(farm_price <= 0) FROM {silver_farm}
    UNION ALL SELECT 'non-positive shelf prices', COUNT_IF(retail_price <= 0) FROM {silver_retail_food}
    UNION ALL SELECT 'dates in the future', COUNT_IF(obs_date > current_date()) FROM {silver_gas_retail}
""").toPandas()
table(gates)
bad = gates[gates["failures"] > 0]
assert bad.empty, f"data-quality gates failed:\n{bad.to_string()}"
n_pairs = sql("SELECT COUNT(DISTINCT pair) AS n FROM {silver_farm}").toPandas()["n"][0]
assert n_pairs == len(PAIRS), f"only {n_pairs} of {len(PAIRS)} farm pairs matched a USDA description"
print("all silver gates passed")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Gold: retail against wholesale
# MAGIC **Gas, one row per area and week.** The retail survey happens on a Monday, so the wholesale price that
# MAGIC matters is the one stations saw in the week before: the mean of daily spot prices dated Monday minus 7
# MAGIC days through Monday minus 1 (`passthrough.weekly_wholesale`). The spread is retail minus wholesale. Weeks
# MAGIC with no spot price in that window are dropped, never filled with zero. West Coast wholesale (LA
# MAGIC reformulated gasoline) only starts in 2003, so that area has a shorter history.
# MAGIC
# MAGIC **Groceries, one row per item and month.** The farm price and the shelf price for the same month, kept
# MAGIC only where both exist.

# COMMAND ----------

spot_pd = spot.select("series", "obs_date", "price").toPandas().rename(columns={"obs_date": "date"})
retail_pd = retail.select("duoarea", "obs_date", "price").toPandas()
parts, dropped = [], {}
for duoarea, (area_name, series) in AREAS.items():
    r = retail_pd[retail_pd["duoarea"] == duoarea].sort_values("obs_date").reset_index(drop=True)
    wholesale = passthrough.weekly_wholesale(spot_pd[spot_pd["series"] == series][["date", "price"]], r["obs_date"])
    g = pd.DataFrame({"obs_date": r["obs_date"], "duoarea": duoarea, "area_name": area_name,
                      "retail": r["price"], "wholesale": wholesale})
    dropped[duoarea] = int(g["wholesale"].isna().sum())
    parts.append(g.dropna(subset=["wholesale"]))
gas = pd.concat(parts, ignore_index=True)
gas["spread"] = gas["retail"] - gas["wholesale"]
gas["obs_date"] = pd.to_datetime(gas["obs_date"])
print(f"weeks dropped for lack of spot prices: {sum(dropped.values())} "
      f"({', '.join(f'{k} {v}' for k, v in dropped.items() if v) or 'none'})")

gold_gas = land(spark.createDataFrame(gas).withColumn("obs_date", F.to_date("obs_date")),
                "gold_gas_weekly",
                "Weekly regular retail gasoline vs mean wholesale of the prior 7 days, USD per gallon, by area",
                ["duoarea"])

summary = (gas.groupby(["duoarea", "area_name"]).agg(weeks=("obs_date", "size"), first_week=("obs_date", "min"),
                                                    last_week=("obs_date", "max"), mean_spread=("spread", "mean"))
           .reset_index())
summary["first_week"] = summary["first_week"].dt.strftime("%Y-%m-%d")
summary["last_week"] = summary["last_week"].dt.strftime("%Y-%m-%d")
table(summary.round({"mean_spread": 3}))

assert gas["duoarea"].nunique() == 9, f"expected 9 areas in gold, found {gas['duoarea'].nunique()}"
short = summary[summary["weeks"] < 500]
assert short.empty, f"areas with fewer than 500 weeks of both prices:\n{short.to_string()}"
assert gas["wholesale"].notna().all(), "NULL wholesale reached gold_gas_weekly"
print(f"gold_gas_weekly: {len(gas):,} rows, {gas['duoarea'].nunique()} areas, "
      f"min weeks per area {summary['weeks'].min()}")
print("R50 starts " + summary.set_index("duoarea").loc["R50", "first_week"])

# COMMAND ----------

usda_counts = sql("SELECT pair, COUNT(*) AS usda_points FROM {silver_farm} GROUP BY pair").toPandas()
few = usda_counts[usda_counts["usda_points"] < 48]
print("pairs with fewer than 48 USDA monthly points (dropped from the farm-to-shelf table): "
      + (", ".join(f"{r.pair} ({r.usda_points})" for r in few.itertuples()) or "none"))

gold_farm = land(sql("""
    SELECT f.obs_month, f.pair, f.farm_price, r.retail_price
    FROM {silver_farm} f JOIN {silver_retail_food} r USING (pair, obs_month)
    WHERE f.pair IN (SELECT pair FROM {silver_farm} GROUP BY pair HAVING COUNT(*) >= 48)
"""), "gold_farm_shelf", "Monthly farm price received and shelf price for the same item, both in USD", ["pair"])

fs = sql("""
    SELECT pair, COUNT(*) AS months, COUNT(DISTINCT obs_month) AS distinct_months,
           MIN(obs_month) AS first_month, MAX(obs_month) AS last_month
    FROM {gold_farm_shelf} GROUP BY pair ORDER BY pair
""").toPandas()
table(fs)
assert (fs["months"] == fs["distinct_months"]).all(), "gold_farm_shelf has duplicate months"
assert set(fs["pair"]) == set(PAIRS) - set(few["pair"]), "gold_farm_shelf pairs differ from the >= 48-point rule"

# COMMAND ----------

# MAGIC %md
# MAGIC ### At a glance
# MAGIC Every series in gold, one row each. The sparkline is the last ten years (the faint band is the middle half of
# MAGIC those values, the dot is the latest); the numbers beside it are the latest value and its change over one year.
# MAGIC For groceries the farm and shelf lines sit side by side, so the reader can see whether the shelf followed the farm.

# COMMAND ----------

TEN_YEARS = gas["obs_date"].max() - pd.DateOffset(years=10)
rows_ = ["Gasoline, USD per gallon (weekly)"]
for duoarea, (area_name, _) in AREAS.items():
    g = gas[(gas["duoarea"] == duoarea) & (gas["obs_date"] >= TEN_YEARS)].set_index("obs_date").sort_index()
    if g.empty:
        continue
    last = g.iloc[-1]
    yr_ago = g["retail"].asof(g.index[-1] - pd.DateOffset(years=1))
    rows_.append([area_name, spark_svg(g["retail"].values), f"${last['retail']:.2f}", pct_cell(last["retail"] / yr_ago - 1),
                  spark_svg(g["spread"].values, accent=PALETTE[2]), f"${last['spread']:.2f}", f"${g['spread'].mean():.2f}"])
glance(["Area", "Pump price", "Latest", "1-yr change", "Spread over wholesale", "Latest", "10-yr mean"], rows_,
       caption=f"Latest week: {gas['obs_date'].max():%Y-%m-%d}. Spread = pump minus the prior week's wholesale.")

fsd = sql("SELECT obs_month, pair, farm_price, retail_price FROM {gold_farm_shelf} ORDER BY obs_month").toPandas()
fsd["obs_month"] = pd.to_datetime(fsd["obs_month"])
rows_ = ["Groceries, farm price received and shelf price (monthly)"]
for pair in sorted(fsd["pair"].unique()):
    g = fsd[(fsd["pair"] == pair) & (fsd["obs_month"] >= TEN_YEARS)].set_index("obs_month")
    if len(g) < 13:
        continue
    yr = g.index[-1] - pd.DateOffset(years=1)
    rows_.append([pair, spark_svg(g["farm_price"].values, accent=PALETTE[1]),
                  pct_cell(g["farm_price"].iloc[-1] / g["farm_price"].asof(yr) - 1),
                  spark_svg(g["retail_price"].values), f"${g['retail_price'].iloc[-1]:.2f}",
                  pct_cell(g["retail_price"].iloc[-1] / g["retail_price"].asof(yr) - 1), f"{g.index[-1]:%Y-%m}"])
glance(["Item", "Farm price", "1-yr change", "Shelf price", "Latest", "1-yr change", "Through"], rows_,
       caption="Farm prices are in the unit USDA reports, so compare their shapes and changes, not their levels.")

# COMMAND ----------

# The spread by region as small multiples on one scale: where the pump keeps the most over wholesale, and
# whether that margin has widened. The dotted line in each panel is the US average, for reference.
sp = gas.assign(month=gas["obs_date"].dt.to_period("M").dt.to_timestamp()).groupby(["duoarea", "month"])["spread"].mean()
regions = [a for a in AREAS if a != "NUS"]
n_cols = 4
n_rows = -(-len(regions) // n_cols)
fig = make_subplots(rows=n_rows, cols=n_cols, shared_xaxes=True, shared_yaxes=True, vertical_spacing=0.12,
                    horizontal_spacing=0.025, subplot_titles=[AREAS[a][0] for a in regions])
us_sp = sp.loc["NUS"]
for i, a in enumerate(regions):
    r, c = divmod(i, n_cols)
    s_ = sp.loc[a]
    fig.add_scatter(x=us_sp.index, y=us_sp.values, mode="lines", line=dict(color=MUTED, width=1, dash="dot"),
                    showlegend=False, hoverinfo="skip", row=r + 1, col=c + 1)
    fig.add_scatter(x=s_.index, y=s_.values, mode="lines", line=dict(color=PALETTE[0], width=1.4), showlegend=False,
                    hovertemplate="%{x|%b %Y}: $%{y:.2f}<extra>" + AREAS[a][0] + "</extra>", row=r + 1, col=c + 1)
    fig.add_annotation(x=s_.index[-1], y=s_.iloc[-1], text=f"${s_.iloc[-1]:.2f}", showarrow=False, xanchor="left",
                       xshift=3, font=dict(size=10, color=INK2), row=r + 1, col=c + 1)
fig.update_annotations(font=dict(size=11, color=INK2), selector=dict(yref="paper"))
fig.update_yaxes(tickprefix="$", showgrid=False, matches="y", rangemode="tozero")
fig.update_xaxes(nticks=4, tickformat="%Y", showgrid=False)
fig.update_layout(title="Pump price minus wholesale, by region, monthly mean")
show(fig, height=180 * n_rows + 140, subtitle="Same scale in every panel. Dotted line: US average. End label: latest month. "
                                             "The spread covers taxes, distribution and the station's margin.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Gasoline: the history and the lag length
# MAGIC The pump price tracks the wholesale price; the gap between them (the spread) covers taxes, distribution
# MAGIC and the station's margin. The question for the next three sections: when wholesale moves by 10 cents, how many
# MAGIC weeks until the pump has followed, and is it quicker on the way up ("rockets") than on the way down
# MAGIC ("feathers")?
# MAGIC
# MAGIC **The model** (Borenstein, Cameron and Gilbert, 1997). Each week's change in the pump price is explained by:
# MAGIC - this week's and the last L weeks' wholesale changes, with rises and falls as separate terms;
# MAGIC - the last L weeks' pump price changes, again rises and falls separately;
# MAGIC - how far last week's pump price sat above or below its usual level for that wholesale price
# MAGIC   (retail = alpha + phi x wholesale, fitted on the whole sample). A negative weight here pulls the pump
# MAGIC   price back toward that level, which is what makes pass-through finish.
# MAGIC
# MAGIC **L, the number of past weeks, is chosen once and then frozen.** It is the L from 1 to 8 with the lowest
# MAGIC BIC (a fit score that charges for each extra term) on US-average weeks before 2010 only, every L scored on
# MAGIC the same weeks. The same L is then used for every area and every sample split, so L was not picked to suit
# MAGIC the result. That does not make the result hold at other lags: section 6 reruns the test at every L from 1 to 8
# MAGIC and shows where it passes and where it does not.

# COMMAND ----------

us = sql("SELECT obs_date, retail, wholesale, spread FROM {gold_gas_weekly} WHERE duoarea = 'NUS' ORDER BY obs_date").toPandas()
us["obs_date"] = pd.to_datetime(us["obs_date"])
fig = make_subplots(rows=2, cols=1, shared_xaxes=True, row_heights=[0.7, 0.3], vertical_spacing=0.06)
fig.add_scatter(x=us["obs_date"], y=us["retail"], name="pump (retail)", line=dict(color=PALETTE[0], width=1.4),
                hovertemplate="%{x|%Y-%m-%d}: $%{y:.2f}<extra>pump</extra>", row=1, col=1)
fig.add_scatter(x=us["obs_date"], y=us["wholesale"], name="wholesale (Gulf Coast spot)", line=dict(color=PALETTE[1], width=1.4),
                hovertemplate="%{x|%Y-%m-%d}: $%{y:.2f}<extra>wholesale</extra>", row=1, col=1)
fig.add_scatter(x=us["obs_date"], y=us["spread"], name="spread (pump minus wholesale)", line=dict(color=PALETTE[2], width=1.2),
                hovertemplate="%{x|%Y-%m-%d}: $%{y:.2f}<extra>spread</extra>", row=2, col=1)
for yr, text, shift in [(2008, "2008: crude oil peaks, then the financial crisis", -60),
                        (2022, "2022: prices jump after Russia invades Ukraine", -170)]:
    s = us[us["obs_date"].dt.year == yr]
    pk = s.loc[s["retail"].idxmax()]
    fig.add_annotation(x=pk["obs_date"], y=pk["retail"], text=f"{text}<br>pump ${pk['retail']:.2f} on {pk['obs_date']:%b %d}",
                       showarrow=True, arrowhead=0, arrowcolor=INK2, ax=shift, ay=-35, align="left",
                       font=dict(size=11, color=INK2), row=1, col=1)
fig.update_yaxes(title="USD per gallon", tickprefix="$", row=1, col=1)
fig.update_yaxes(title="spread", tickprefix="$", row=2, col=1)
fig.update_layout(title=f"US average: pump price against wholesale gasoline, {us['obs_date'].min():%Y}-{us['obs_date'].max():%Y}")
show(fig, height=600, subtitle="Weekly. Wholesale = mean Gulf Coast spot price over the 7 days before the Monday pump survey. "
                               "The spread pays for distribution, taxes and the station's margin.")

# COMMAND ----------

CAL = sql("""
    SELECT c.duoarea, c.obs_date, g.retail, g.wholesale
    FROM (SELECT duoarea, explode(sequence(first_week, last_week, INTERVAL 7 DAYS)) AS obs_date
          FROM (SELECT duoarea, MIN(obs_date) AS first_week, MAX(obs_date) AS last_week
                FROM {gold_gas_weekly} GROUP BY duoarea)) c
    LEFT JOIN {gold_gas_weekly} g ON g.duoarea = c.duoarea AND g.obs_date = c.obs_date
""")
CAL.createOrReplaceTempView("gas_weeks")
cal_pd = CAL.toPandas()
cal_pd["obs_date"] = pd.to_datetime(cal_pd["obs_date"])
n_gold = sql("SELECT COUNT(*) AS n FROM {gold_gas_weekly}").first()["n"]
assert cal_pd["retail"].notna().sum() == n_gold, "the weekly calendar lost or duplicated gold rows"
FRAMES = {a: cal_pd[cal_pd["duoarea"] == a].sort_values("obs_date").reset_index(drop=True) for a in AREAS}
print(f"weekly calendar: {len(cal_pd):,} area-weeks, {n_gold:,} with both prices, "
      f"{len(cal_pd) - n_gold:,} empty weeks (no change is computed across them)")

nus_pre = FRAMES["NUS"][FRAMES["NUS"]["obs_date"] < "2010-01-01"]
common = passthrough.ecm_frame(nus_pre, 8)[0].index
bic_rows = []
for lag in range(1, 9):
    X, y, _ = passthrough.ecm_frame(nus_pre, lag)
    f = passthrough.ols(X.loc[common], y.loc[common])
    bic_rows.append({"L": lag, "weeks": f.n, "terms": f.k, "BIC": passthrough.bic(f)})
bic_tab = pd.DataFrame(bic_rows)
L = passthrough.select_lag(nus_pre, max_lag=8)
assert L == int(bic_tab.loc[bic_tab["BIC"].idxmin(), "L"]), "select_lag disagrees with the BIC table"
bic_tab["BIC vs best"] = bic_tab["BIC"] - bic_tab["BIC"].min()
table(bic_tab.round({"BIC": 1, "BIC vs best": 1}))
print(f"L = {L}: lowest BIC on US-average weeks before 2010-01-01 "
      f"({nus_pre['obs_date'].min():%Y-%m-%d} to {nus_pre['obs_date'].max():%Y-%m-%d}, {len(common)} weeks scored). "
      "Fixed from here on.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. The model per area: Spark ML, checked against numpy
# MAGIC - **Long run per area.** alpha and phi come from a levels fit (retail on wholesale) over that area's whole sample.
# MAGIC - **Features in Spark SQL.** `gold_gas_features` is built with `LAG` windows partitioned by area and ordered
# MAGIC   by week: rises and falls of wholesale (this week and L back), rises and falls of the pump price (1 to L back),
# MAGIC   last week's distance from the long run (`ect_1`), and a constant.
# MAGIC - **No change across a gap.** Both Spark and numpy read the same weekly calendar: every Monday from an area's
# MAGIC   first to its last week, with the weeks gold dropped (no spot prices, or no survey) left empty. A change is
# MAGIC   never computed across an empty week; rows that would need one are dropped. So `LAG` over rows and pandas'
# MAGIC   shift-by-row see exactly the same weeks, and the cell checks that row by row.
# MAGIC - **Fit.** Spark ML `LinearRegression` (normal equations). The `const` column is fitted as Spark's own intercept:
# MAGIC   without an intercept, Spark sets the weight of any constant feature column to zero, so the two would differ.
# MAGIC   If `pyspark.ml` is missing (some Serverless versions), the same least squares runs in numpy. numpy always
# MAGIC   runs as the reference, and when Spark ran the coefficients must agree to a relative 1e-6.

# COMMAND ----------

REF, LONG_RUN, ROWS = {}, {}, {}
for a in AREAS:
    X, y, lr = passthrough.ecm_frame(FRAMES[a][["retail", "wholesale"]], L)
    REF[a], LONG_RUN[a] = passthrough.ols(X, y), lr
    ROWS[a] = X.assign(dr=y, duoarea=a, obs_date=FRAMES[a].loc[X.index, "obs_date"].to_numpy())
FEATS = list(X.columns)

spark.createDataFrame(pd.DataFrame([(a, lr.alpha, lr.phi) for a, lr in LONG_RUN.items()], columns=["duoarea", "alpha", "phi"]),
                      "duoarea string, alpha double, phi double").createOrReplaceTempView("gas_long_run")


def _pos(e):
    return f"CASE WHEN {e} > 0 THEN {e} WHEN {e} <= 0 THEN 0D END"


def _neg(e):
    return f"CASE WHEN {e} < 0 THEN {e} WHEN {e} >= 0 THEN 0D END"


def _lag(col, k):
    return col if k == 0 else f"LAG({col}, {k}) OVER w"


exprs = ([f"{_pos(_lag('dw', k))} AS dw_pos_{k}" for k in range(L + 1)]
         + [f"{_neg(_lag('dw', k))} AS dw_neg_{k}" for k in range(L + 1)]
         + [f"{_pos(_lag('dr', j))} AS dr_pos_{j}" for j in range(1, L + 1)]
         + [f"{_neg(_lag('dr', j))} AS dr_neg_{j}" for j in range(1, L + 1)]
         + ["LAG(ect, 1) OVER w AS ect_1", "1D AS const"])
assert [c.split(" AS ")[-1] for c in exprs] == FEATS, "Spark feature columns differ from ecm_frame's"
features_sql = f"""
    WITH base AS (
        SELECT c.duoarea, c.obs_date, c.retail, c.wholesale, c.retail - lr.alpha - lr.phi * c.wholesale AS ect
        FROM gas_weeks c JOIN gas_long_run lr ON lr.duoarea = c.duoarea),
    diffs AS (
        SELECT *, wholesale - LAG(wholesale, 1) OVER w AS dw, retail - LAG(retail, 1) OVER w AS dr
        FROM base WINDOW w AS (PARTITION BY duoarea ORDER BY obs_date)),
    feats AS (
        SELECT duoarea, obs_date, dr, {', '.join(exprs)}
        FROM diffs WINDOW w AS (PARTITION BY duoarea ORDER BY obs_date))
    SELECT * FROM feats WHERE dr IS NOT NULL AND {' AND '.join(f'{c} IS NOT NULL' for c in FEATS)}
"""
features = land(spark.sql(features_sql), "gold_gas_features",
                f"Weekly ECM design matrix per gas area (L = {L}): wholesale and pump rises and falls, "
                "lagged distance from the long run, constant", ["duoarea"])

sp = features.toPandas()
sp["obs_date"] = pd.to_datetime(sp["obs_date"])
ref_rows = pd.concat(ROWS.values(), ignore_index=True)
both = ref_rows.merge(sp, on=["duoarea", "obs_date"], how="outer", suffixes=("_np", "_sp"), indicator=True)
assert (both["_merge"] == "both").all(), (
    "Spark and numpy fit different weeks:\n" + both[both["_merge"] != "both"][["duoarea", "obs_date", "_merge"]].head(20).to_string())
feat_diff = max(float((both[f"{c}_np"] - both[f"{c}_sp"]).abs().max()) for c in FEATS + ["dr"])
assert feat_diff < 1e-9, f"Spark and pandas feature values differ by up to {feat_diff:g}"
print(f"gold_gas_features: {len(sp):,} rows; Spark and pandas use the same {len(both):,} area-weeks "
      f"(max feature difference {feat_diff:.1e})")

# COMMAND ----------


def fit_spark_ml():
    from pyspark.ml.feature import VectorAssembler
    from pyspark.ml.regression import LinearRegression
    slopes = [c for c in FEATS if c != "const"]
    va = VectorAssembler(inputCols=slopes, outputCol="features")
    out = {}
    for a in AREAS:
        m = LinearRegression(featuresCol="features", labelCol="dr", solver="normal", fitIntercept=True,
                             standardization=False, regParam=0.0).fit(va.transform(features.where(F.col("duoarea") == a)))
        out[a] = {**dict(zip(slopes, map(float, m.coefficients.toArray()))), "const": float(m.intercept)}
    return out


t0 = time.time()
try:
    SPARK_COEF = fit_spark_ml()
except Exception as e:  # noqa: BLE001  (serverless environments before v4 lack pyspark.ml under Spark Connect)
    SPARK_COEF = None
    print(f"Spark ML unavailable here ({type(e).__name__}: {str(e)[:160]}); falling back to numpy least squares")
if SPARK_COEF is not None:
    ENGINE = "Spark ML LinearRegression (normal equations)"
    COEF = SPARK_COEF
    rel = {a: max(abs(SPARK_COEF[a][c] - REF[a].coef[c]) / abs(REF[a].coef[c]) for c in FEATS) for a in AREAS}
    MAX_REL_DIFF = max(rel.values())
    print(f"max relative coefficient difference, Spark vs numpy: {MAX_REL_DIFF:.1e} (worst area {max(rel, key=rel.get)})")
    assert MAX_REL_DIFF < 1e-6, f"Spark ML and numpy coefficients disagree: {rel}"
else:
    ENGINE = "numpy least squares (passthrough.ols, fallback)"
    COEF = {a: REF[a].coef for a in AREAS}
    MAX_REL_DIFF = None
print(f"engine: {ENGINE} | {len(AREAS)} areas fitted in {time.time() - t0:.1f}s")


def r_squared(a):
    y = ROWS[a]["dr"].to_numpy()
    return 1 - REF[a].rss / float(((y - y.mean()) ** 2).sum())


HC1_SE = {a: dict(zip(FEATS, np.sqrt(np.diag(passthrough.hc1_cov(ROWS[a][FEATS], ROWS[a]["dr"], REF[a])))))
          for a in AREAS}
fit_tab = pd.DataFrame([{
    "area": AREAS[a][0], "duoarea": a, "weeks": REF[a].n, "first_week": ROWS[a]["obs_date"].min().strftime("%Y-%m-%d"),
    "R2": r_squared(a), "phi (long run)": LONG_RUN[a].phi, "alpha": LONG_RUN[a].alpha,
    "ect_1": COEF[a]["ect_1"], "ect_1 se (robust HC1)": HC1_SE[a]["ect_1"]} for a in AREAS])
table(fit_tab.round(4))
print("standard errors: robust (HC1), because weekly pump price changes are far noisier in some weeks than others")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Rockets and feathers: the verdict
# MAGIC **The rule, fixed before any fit was run.** Asymmetry counts as found only if both hold:
# MAGIC 1. two weeks after a wholesale move (week 0 is the week it happens), a larger share of a 10-cent **rise**
# MAGIC    has reached the pump than of a 10-cent **fall**, in at least **7 of the 9** areas; and
# MAGIC 2. the US-average model, refitted separately on weeks before and after 2010-01-01 (same L, each half with
# MAGIC    its own long run), shows that gap with the same sign in both halves.
# MAGIC
# MAGIC Pass-through is simulated from each area's fitted model: wholesale steps up (or down) 10 cents and stays
# MAGIC there, and the curve is the share of the eventual pump move reached by each week. An area whose fit has
# MAGIC no pull back to the long run (`ect_1` outside -2 to 0, or phi <= 0) shows "no convergence" instead of
# MAGIC weeks, and counts as not faster. The verdict is printed first, whatever it is.
# MAGIC
# MAGIC **Does it depend on L?** The verdict above uses the pre-registered L. Right after it, the same test is rerun
# MAGIC with every L from 1 to 8 (all areas and both halves refitted each time). This does not replace the verdict;
# MAGIC it shows whether the verdict would survive a different, equally reasonable lag choice.
# MAGIC
# MAGIC **Intervals.** Week-to-week pump price changes are much noisier in some weeks than others, so the intervals
# MAGIC use robust (HC1) standard errors rather than the textbook ones, which would be too narrow. Coefficients are
# MAGIC drawn from that covariance; the long-run phi is held fixed.

# COMMAND ----------

SHOCK, HORIZON, GAP_WEEK = 0.10, 26, 2


def pp(x):
    return "n/a (no convergence)" if x != x else f"{x * 100:+.1f} pp"


def fall_ahead_from(rise, fall):
    later = [w for w in range(GAP_WEEK + 1, HORIZON) if fall[w] > rise[w]]
    return later[0] if later else None


def fall_90_first(rise, fall):
    r90, f90 = passthrough.weeks_to(rise, 0.9), passthrough.weeks_to(fall, 0.9)
    return f90 is not None and (r90 is None or f90 < r90)


def converges(coef, phi):
    return -2 < coef["ect_1"] < 0 and phi > 0


def week2_gap(coef, phi, lags=L):
    rise = passthrough.simulate_curve(coef, lags, phi, +SHOCK, HORIZON)
    fall = passthrough.simulate_curve(coef, lags, phi, -SHOCK, HORIZON)
    return rise, fall, float(rise[GAP_WEEK] - fall[GAP_WEEK]) if converges(coef, phi) else float("nan")


CURVES, AREA_GAP, CONVERGED = {}, {}, {}
for a in AREAS:
    rise, fall, gap = week2_gap(COEF[a], LONG_RUN[a].phi)
    CURVES[a], AREA_GAP[a], CONVERGED[a] = (rise, fall), gap, converges(COEF[a], LONG_RUN[a].phi)

stab_rows, HALF_FITS = [], {}
for a in AREAS:
    for half, part in [("before 2010", FRAMES[a][FRAMES[a]["obs_date"] < "2010-01-01"]),
                       ("2010 on", FRAMES[a][FRAMES[a]["obs_date"] >= "2010-01-01"])]:
        X, y, lr = passthrough.ecm_frame(part[["retail", "wholesale"]], L)
        f = passthrough.ols(X, y)
        HALF_FITS[a, half] = (f, lr, X, y)
        stab_rows.append({"duoarea": a, "area": AREAS[a][0], "half": half, "weeks": f.n,
                          "converges": converges(f.coef, lr.phi), "gap": week2_gap(f.coef, lr.phi)[2]})
stab = pd.DataFrame(stab_rows)
nus_halves = stab[stab["duoarea"] == "NUS"].set_index("half")["gap"]
HALF_GAP = (float(nus_halves["before 2010"]), float(nus_halves["2010 on"]))
VERDICT = passthrough.asymmetry_verdict(AREA_GAP, HALF_GAP, need=7)


def gap_uncertainty(fit, lr, X, y, draws=2000, seed=0):
    """90% interval and P(gap > 0) for the week-2 gap, coefficients drawn from N(beta, HC1 covariance), phi fixed."""
    cols = list(X.columns)
    cov = passthrough.hc1_cov(X, y, fit)
    beta = np.array([fit.coef[c] for c in cols])
    gaps = []
    for b in np.random.default_rng(seed).multivariate_normal(beta, cov, size=draws):
        coef = dict(zip(cols, b))
        rise = passthrough.simulate_curve(coef, L, lr.phi, +SHOCK, GAP_WEEK + 1)
        fall = passthrough.simulate_curve(coef, L, lr.phi, -SHOCK, GAP_WEEK + 1)
        gaps.append(rise[GAP_WEEK] - fall[GAP_WEEK])
    gaps = np.array(gaps)
    return float(np.quantile(gaps, 0.05)), float(np.quantile(gaps, 0.95)), float((gaps > 0).mean())


HALF_CI = {half: gap_uncertainty(*HALF_FITS["NUS", half]) for half in ("before 2010", "2010 on")}
for half, (lo, hi, p_pos) in HALF_CI.items():
    print(f"US-average week-2 gap, {half}: 90% interval {pp(lo)} to {pp(hi)}, P(gap > 0) = {p_pos:.2f} "
          "(2,000 coefficient draws, seed 0; robust (HC1) errors; long-run phi held fixed)")


reasons = []
if VERDICT.n_faster < 7:
    reasons.append(f"rises were ahead of falls at week {GAP_WEEK} in only {VERDICT.n_faster} of {VERDICT.n_areas} areas "
                   "(the rule needs 7)")
if not VERDICT.halves_same_sign:
    reasons.append(f"the US-average gap does not keep its sign across the halves (before 2010 {pp(HALF_GAP[0])}, "
                   f"2010 on {pp(HALF_GAP[1])})")


def describe_half(half):
    lo, hi, p_pos = HALF_CI[half]
    zero = ", so zero is inside the interval" if lo < 0 < hi else ""
    label = half if half == "before 2010" else "from 2010 on"
    return f"{pp(HALF_GAP[0 if half == 'before 2010' else 1])} {label} (90% interval {pp(lo)} to {pp(hi)}, P(gap > 0) {p_pos:.2f}{zero})"


def verdict_at(lags):
    """The same test rerun with another lag length: every area and both US halves refitted."""
    gaps = {}
    for a in AREAS:
        X, y, lr = passthrough.ecm_frame(FRAMES[a][["retail", "wholesale"]], lags)
        gaps[a] = week2_gap(passthrough.ols(X, y).coef, lr.phi, lags)[2]
    halves = []
    for part in (FRAMES["NUS"][FRAMES["NUS"]["obs_date"] < "2010-01-01"],
                 FRAMES["NUS"][FRAMES["NUS"]["obs_date"] >= "2010-01-01"]):
        X, y, lr = passthrough.ecm_frame(part[["retail", "wholesale"]], lags)
        halves.append(week2_gap(passthrough.ols(X, y).coef, lr.phi, lags)[2])
    v = passthrough.asymmetry_verdict(gaps, tuple(halves), need=7)
    return {"L": lags, "pre-registered": "yes" if lags == L else "", "areas faster at week 2": v.n_faster,
            "US gap before 2010": halves[0], "US gap 2010 on": halves[1], "halves same sign": v.halves_same_sign,
            "rule passes": v.passed}


def lag_list(ls):
    """[1, 3, 4, 5, 8] -> 'L = 1, 3-5 and 8'."""
    runs = []
    for x in sorted(ls):
        if runs and x == runs[-1][-1] + 1:
            runs[-1].append(x)
        else:
            runs.append([x])
    parts = []
    for r in runs:
        parts += [f"{r[0]}-{r[-1]}"] if len(r) > 2 else [str(x) for x in r]
    if not parts:
        return "no L"
    return "L = " + (parts[0] if len(parts) == 1 else ", ".join(parts[:-1]) + " and " + parts[-1])


def sign_groups(col):
    """How a gap column splits by sign across L, e.g. 'positive at L = 2 (+0.2 pp) and negative at L = 1, 3-8 (...)'."""
    out = []
    for word, mask in [("positive", SENS[col] > 0), ("negative", SENS[col] < 0), ("no convergence", SENS[col].isna())]:
        g = SENS[mask]
        if g.empty:
            continue
        vals = g[col].dropna()
        rng = ("" if vals.empty else f" ({pp(vals.iloc[0])})" if len(vals) == 1
               else f" ({pp(vals.min())} to {pp(vals.max())})")
        out.append(f"{word} at {'every L' if len(g) == len(SENS) else lag_list(g['L'])}{rng}")
    return " and ".join(out)


SENS = pd.DataFrame([verdict_at(lag) for lag in range(1, 9)])
own = SENS[SENS["L"] == L].iloc[0]
assert (own["areas faster at week 2"] == VERDICT.n_faster and own["rule passes"] == VERDICT.passed
        and own["halves same sign"] == VERDICT.halves_same_sign), "the L sensitivity rerun disagrees with the verdict"
pass_L = SENS.loc[SENS["rule passes"], "L"].tolist()
same_L = SENS.loc[SENS["halves same sign"], "L"].tolist()
nf_min, nf_max = int(SENS["areas faster at week 2"].min()), int(SENS["areas faster at week 2"].max())
many_L = SENS.loc[SENS["areas faster at week 2"] >= 7, "L"].tolist()
robust = (f"Rerun with every L from 1 to 8, the rule passes at {lag_list(pass_L)} ({len(pass_L)} of {len(SENS)} lag lengths). "
          f"The pre-2010 US gap is {sign_groups('US gap before 2010')}, so the two halves agree in sign at "
          f"{'every L' if len(same_L) == len(SENS) else lag_list(same_L)}. "
          + (f"Rises are ahead of falls at week {GAP_WEEK} in at least {nf_min} of {VERDICT.n_areas} areas at every L"
             if nf_min >= 7 else
             f"Rises are ahead at week {GAP_WEEK} in 7 or more of {VERDICT.n_areas} areas at {lag_list(many_L)}, "
             f"in as few as {nf_min} elsewhere")
          + f", and the 2010-on US gap is {sign_groups('US gap 2010 on')}.")


pre_zero, post_zero = [HALF_CI[h][0] < 0 < HALF_CI[h][1] for h in ("before 2010", "2010 on")]
cross = fall_ahead_from(*CURVES["NUS"]) if CONVERGED["NUS"] else None
narrow = " narrowly" if (pre_zero or post_zero) else ""
if VERDICT.passed:
    headline = (f"Pre-registered test: passed{narrow}, and only at L = {L}" if pass_L == [L]
                else f"Pre-registered test: passed{narrow}, at every L from 1 to 8" if len(pass_L) == len(SENS)
                else f"Pre-registered test: passed{narrow} at L = {L}, and at {len(pass_L) - 1} of the other {len(SENS) - 1} lags")
    lead = (f"Rises lead falls only through week {cross - 1}: " if cross is not None else "")
    where = (" So the asymmetry shows up from 2010 on, not before." if pre_zero and not post_zero
             else " So the asymmetry shows up before 2010, not after." if post_zero and not pre_zero else "")
    sentence = (lead + f"at week {GAP_WEEK}, more of a rise than of a fall had reached the pump in {VERDICT.n_faster} of "
                f"{VERDICT.n_areas} areas (the rule needs 7). The US-average gap is {describe_half('before 2010')} and "
                f"{describe_half('2010 on')}." + where)
else:
    headline = "Rockets and feathers: the pre-registered test FAILED" + (f" (it passes at {lag_list(pass_L)})" if pass_L else "")
    sentence = ("The asymmetry is not established by the rule fixed before fitting: " + "; and ".join(reasons) + ". "
                "The rule is not changed after seeing this result.")


conv = [a for a in AREAS if CONVERGED[a]]
n_fall_first = sum(fall_90_first(*CURVES[a]) for a in conv)
after = ""
if CONVERGED["NUS"]:
    nr, nf = CURVES["NUS"]
    after = ((f"After week {GAP_WEEK} the curves cross: in the US average a fall is further along than a rise from week {cross} on"
              if cross is not None else f"In the US average a rise stays ahead of a fall through week {HORIZON - 1}")
             + f" (week 8: {nf[8]:.0%} of a fall vs {nr[8]:.0%} of a rise), and in {n_fall_first} of {len(conv)} areas a fall "
             f"reaches 90% sooner than a rise. The rule looks at week {GAP_WEEK} only; this does not change the verdict.")
color = POS if VERDICT.passed else NEG
html(f"<div style='font-family:system-ui,sans-serif;border-left:6px solid {color};padding:12px 18px;background:{SURFACE};"
     f"border-radius:6px'><div style='font-size:22px;font-weight:700;color:{color}'>{headline}</div>"
     f"<div style='font-size:15px;color:{INK};margin-top:6px'>{sentence}</div>"
     f"<div style='font-size:15px;color:{INK};margin-top:6px'>{robust}</div>"
     f"<div style='font-size:14px;color:{INK2};margin-top:8px'>{after}</div></div>")
print(f"VERDICT: passed={VERDICT.passed} | areas faster at week {GAP_WEEK}: {VERDICT.n_faster}/{VERDICT.n_areas} (need 7) | "
      f"US halves same sign: {VERDICT.halves_same_sign} (before 2010 {pp(HALF_GAP[0])}, 2010 on {pp(HALF_GAP[1])}) | "
      f"L={L} | engine: {ENGINE}")
print(headline + ". " + sentence)
print(f"The same test at every lag length L from 1 to 8 (the verdict above is the pre-registered L = {L}):")
table(SENS.assign(**{c: SENS[c].map(pp) for c in ("US gap before 2010", "US gap 2010 on")},
                  **{"areas faster at week 2": SENS["areas faster at week 2"].map(lambda n: f"{n} of {VERDICT.n_areas}")}))
print(robust)
if after:
    print(after)

# COMMAND ----------


def fmt_weeks(w):
    return "not reached" if w is None else f"{w} wk"


nus_rise, nus_fall = CURVES["NUS"]
wk = {(d, lv): passthrough.weeks_to(c, lv) for d, c in [("rise", nus_rise), ("fall", nus_fall)] for lv in (0.5, 0.9)}
lr_cents = LONG_RUN["NUS"].phi * 10
ect = COEF["NUS"]["ect_1"]
half_life = math.log(0.5) / math.log(1 + ect) if -1 < ect < 0 else None
PULL_WEAK = half_life is not None and half_life > 8
PULL_WORD = "weak" if PULL_WEAK else "not weak"


def in_weeks(w):
    return f"{w} weeks" if w is not None else f"more than {HORIZON - 1} weeks"


if CONVERGED["NUS"]:
    tiles([("10-cent rise: 50% at the pump", fmt_weeks(wk["rise", 0.5]), f"weeks after the move (0 = same week), of {lr_cents:.1f} cents"),
           ("10-cent fall: 50% at the pump", fmt_weeks(wk["fall", 0.5]), f"weeks after the move, of {lr_cents:.1f} cents"),
           ("10-cent rise: 90% at the pump", fmt_weeks(wk["rise", 0.9]), f"weeks after the move ({HORIZON} simulated), of {lr_cents:.1f} cents"),
           ("10-cent fall: 90% at the pump", fmt_weeks(wk["fall", 0.9]), f"weeks after the move ({HORIZON} simulated), of {lr_cents:.1f} cents"),
           ("long-run pass-through", f"{lr_cents:.1f} cents", "of a 10-cent wholesale move (phi x 10)")])
    print(f"US average: weeks to 50% rise/fall {fmt_weeks(wk['rise', 0.5])}/{fmt_weeks(wk['fall', 0.5])}, "
          f"90% rise/fall {fmt_weeks(wk['rise', 0.9])}/{fmt_weeks(wk['fall', 0.9])}, long run {lr_cents:.2f} cents per 10")
    half_r90 = {}
    for half in ("before 2010", "2010 on"):
        f, lr, *_ = HALF_FITS["NUS", half]
        r90 = passthrough.weeks_to(passthrough.simulate_curve(f.coef, L, lr.phi, +SHOCK, HORIZON), 0.9)
        half_r90[half] = f"{r90} weeks" if r90 is not None else f"not within {HORIZON} weeks"
    phi_us = LONG_RUN["NUS"].phi
    r90, f90 = wk["rise", 0.9], wk["fall", 0.9]
    pull = (f"the pull back to the long run is {PULL_WORD} (ect_1 = {ect:.3f}"
            + (f", so whatever gap is left halves {'only ' if PULL_WEAK else ''}every {half_life:.0f} weeks)" if half_life else ")"))
    scale = (f"100% here means the full long-run move of {lr_cents:.1f} cents, "
             f"{'more than' if phi_us > 1 else 'less than' if phi_us < 1 else 'the same as'} the 10-cent wholesale step")
    w_rise = ", ".join(f"{COEF['NUS'][f'dr_pos_{j}']:.2f}" for j in range(1, L + 1))
    w_fall = ", ".join(f"{COEF['NUS'][f'dr_neg_{j}']:.2f}" for j in range(1, L + 1))
    swapped = {**COEF["NUS"], **{f"dr_neg_{j}": COEF["NUS"][f"dr_pos_{j}"] for j in range(1, L + 1)}}
    f90_swapped = passthrough.weeks_to(passthrough.simulate_curve(swapped, L, phi_us, -SHOCK, HORIZON), 0.9)
    momentum = f90_swapped is None or (f90 is not None and f90_swapped > f90)
    if r90 is None or (f90 is not None and f90 < r90):
        causes = ([pull] if PULL_WEAK else []) + ([scale] if phi_us > 1 else [])
        tail = ("Why a rise is slow to finish: " + ", and ".join(causes) + "." if causes
                else f"A rise is slower to finish than a fall; {pull}, and {scale}.")
        tail += (f" A fall faces the same pull (the same ect_1) but reaches 90% in {in_weeks(f90)}, against {in_weeks(r90)} "
                 f"for a rise. The difference is momentum in the pump price: the weights on the last {L} weeks' pump falls "
                 f"are {w_fall}, against {w_rise} for pump rises, so a fall keeps carrying into the next weeks"
                 if momentum else
                 f" A fall reaches 90% in {in_weeks(f90)}, against {in_weeks(r90)} for a rise. The weights on the last {L} "
                 f"weeks' pump falls ({w_fall}) and rises ({w_rise}) do not explain that difference")
        tail += (f". Given the rise weights instead, a fall would take {in_weeks(f90_swapped)} to reach 90%." if momentum
                 else f" (with the rise weights, a fall would take {in_weeks(f90_swapped)}).")
    else:
        tail = f"A rise reaches 90% in {in_weeks(r90)} and a fall in {in_weeks(f90)}; {pull}, and {scale}."
    tail += (f" Refitted with each half's own long run, a rise reaches 90% in {half_r90['before 2010']} before 2010 and "
             f"{half_r90['2010 on']} from 2010 on.")
    html(f"<p style='font-family:system-ui,sans-serif;font-size:14px;color:{INK2};max-width:900px'>{tail}</p>")
    print(tail)
else:
    tiles([("US average", "no convergence", "ect_1 outside (-2, 0) or phi <= 0"),
           ("long-run pass-through", f"{lr_cents:.1f} cents", "of a 10-cent wholesale move (phi x 10)")])
    print(f"US average: no convergence; long run {lr_cents:.2f} cents per 10")

weeks = np.arange(HORIZON)
fig = go.Figure()
fig.add_scatter(x=weeks, y=nus_rise, name="10-cent wholesale rise", line=dict(color=NEG, width=2.4),
                hovertemplate="week %{x}: %{y:.0%}<extra>rise</extra>")
fig.add_scatter(x=weeks, y=nus_fall, name="10-cent wholesale fall", line=dict(color=POS, width=2.4),
                hovertemplate="week %{x}: %{y:.0%}<extra>fall</extra>")
for lv in (0.5, 0.9):
    fig.add_hline(y=lv, line=dict(color=MUTED, dash="dot", width=1), annotation_text=f"{lv:.0%}",
                  annotation_position="right", annotation_font_color=MUTED)
fig.add_vline(x=GAP_WEEK, line=dict(color=AXIS, dash="dash", width=1), annotation_text="week 2 (the test)",
              annotation_position="top", annotation_font_color=INK2)
fig.update_xaxes(title="weeks after the wholesale move (0 = the same week)", dtick=2)
fig.update_yaxes(title="share of the long-run pump move", tickformat=".0%")
fig.update_layout(title=f"US average: after {GAP_WEEK} weeks, {nus_rise[GAP_WEEK]:.0%} of a rise and "
                        f"{nus_fall[GAP_WEEK]:.0%} of a fall has reached the pump")
show(fig, height=500, subtitle=f"Simulated from the fitted model (L = {L}, {ENGINE}). In the long run a 10-cent wholesale "
                               f"move ends as {lr_cents:.1f} cents at the pump; 100% on this chart means that much.")
US_CURVE_FIG = fig

# COMMAND ----------

curve_rows = [(a, d, int(w), float(s)) for a in AREAS if CONVERGED[a]
              for d, c in zip(("rise", "fall"), CURVES[a]) for w, s in enumerate(c)]
land(spark.createDataFrame(curve_rows, "duoarea string, direction string, week int, share double"), "gold_gas_curves",
     "Simulated share of a 10-cent wholesale gasoline move reached at the pump, by area, direction (rise or fall) and week",
     ["duoarea"])
no_conv = [a for a in AREAS if not CONVERGED[a]]
print(f"gold_gas_curves: {len(curve_rows)} rows, {len(AREAS) - len(no_conv)} areas"
      + (f"; left out for no convergence: {', '.join(no_conv)}" if no_conv else ""))

fig = make_subplots(rows=3, cols=3, shared_xaxes=True, shared_yaxes=True, vertical_spacing=0.09, horizontal_spacing=0.04,
                    subplot_titles=[f"{AREAS[a][0]} ({pp(AREA_GAP[a])})" for a in AREAS])
for i, a in enumerate(AREAS):
    r, c = i // 3 + 1, i % 3 + 1
    if not CONVERGED[a]:
        fig.add_annotation(text="no convergence", x=HORIZON / 2, y=0.5, showarrow=False, font=dict(color=MUTED), row=r, col=c)
        continue
    rise, fall = CURVES[a]
    fig.add_scatter(x=weeks, y=rise, name="rise", line=dict(color=NEG, width=1.8), showlegend=i == 0,
                    hovertemplate="week %{x}: %{y:.0%}<extra>rise</extra>", row=r, col=c)
    fig.add_scatter(x=weeks, y=fall, name="fall", line=dict(color=POS, width=1.8), showlegend=i == 0,
                    hovertemplate="week %{x}: %{y:.0%}<extra>fall</extra>", row=r, col=c)
    fig.add_vline(x=GAP_WEEK, line=dict(color=AXIS, dash="dash", width=1), row=r, col=c)
fig.update_yaxes(tickformat=".0%")
fig.update_annotations(font_size=12)
fig.update_layout(title=f"Rise vs fall pass-through by area: rises ahead at week {GAP_WEEK} in {VERDICT.n_faster} of "
                        f"{VERDICT.n_areas}")
overshoot = any(max(CURVES[a][0].max(), CURVES[a][1].max()) > 1.02 for a in conv)
show(fig, height=720, subtitle="Share of the long-run pump move reached by each week after a 10-cent wholesale step. "
                               "In brackets: rise minus fall at week 2, in percentage points."
                               + ("<br>Above 100%: the simulated pump move overshoots its long-run level and drifts back slowly."
                                  if overshoot else ""))
AREA_CURVE_FIG = fig


def area_weeks(a):
    if not CONVERGED[a]:
        return {k: "no convergence" for k in ("rise 50%", "fall 50%", "rise 90%", "fall 90%")}
    rise, fall = CURVES[a]
    return {f"{d} {int(lv * 100)}%": fmt_weeks(passthrough.weeks_to(c, lv))
            for lv in (0.5, 0.9) for d, c in (("rise", rise), ("fall", fall))}


area_tab = pd.DataFrame([{"area": AREAS[a][0], "duoarea": a, "weeks fitted": REF[a].n,
                          "long run (cents per 10)": round(LONG_RUN[a].phi * 10, 2), **area_weeks(a),
                          "gap at week 2": pp(AREA_GAP[a]), "rise faster": bool(AREA_GAP[a] > 0),
                          "fall ahead, first week after 2": (str(fall_ahead_from(*CURVES[a]) or "never") if CONVERGED[a]
                                                             else "no convergence")} for a in AREAS])
table(area_tab)
print("Stability by half (each half fits its own long run with the same L; only the US-average row enters the verdict):")
table(stab.assign(gap=stab["gap"].map(pp)))

# COMMAND ----------

# MAGIC %md
# MAGIC **MLflow.** One parent run holds L, the engine, the verdict and the curve charts; one child run per area holds
# MAGIC its coefficients, its number of weeks and its R-squared. The US-average model is logged as a small Python model:
# MAGIC give it a wholesale `shock` (in dollars) and a `horizon` (in weeks) and it returns the pass-through curve. On
# MAGIC Databricks it is registered in Unity Catalog as `gas_passthrough`; locally registration is skipped.

# COMMAND ----------

try:
    import mlflow
    import mlflow.pyfunc
    from mlflow.models import infer_signature
except ImportError:
    mlflow = None
    print("mlflow not installed here: runs not logged")

if mlflow is not None:
    class GasPassthroughModel(mlflow.pyfunc.PythonModel):
        """Rows of (shock, horizon) in, the share of the long-run pump move by week out (one block per row)."""

        def __init__(self, coef, lags, phi):
            self.coef, self.lags, self.phi = dict(coef), int(lags), float(phi)

        def predict(self, context, model_input, params=None):
            import passthrough as pt
            out = []
            for i, row in enumerate(model_input.itertuples(index=False)):
                c = pt.simulate_curve(self.coef, self.lags, self.phi, float(row.shock), int(row.horizon))
                out.append(pd.DataFrame({"input_row": i, "week": np.arange(len(c)), "share": c}))
            return pd.concat(out, ignore_index=True)

    if ON_DATABRICKS:
        mlflow.set_tracking_uri("databricks")
        user = spark.sql("SELECT current_user()").first()[0]
        mlflow.set_experiment(f"/Users/{user}/consumer_goods_passthrough")
    else:
        os.environ.setdefault("MLFLOW_ALLOW_FILE_STORE", "true")  # local runs only; Databricks tracks the run
        mlflow.set_tracking_uri("file:" + os.path.abspath("mlruns_local"))
        mlflow.set_experiment("consumer_goods_passthrough")

    with mlflow.start_run(run_name=f"gas_passthrough_L{L}") as parent:
        mlflow.log_params({"L": L, "engine": ENGINE, "lag_rule": "lowest BIC, L in 1..8, NUS weeks before 2010-01-01",
                           "shock_usd": SHOCK, "horizon_weeks": HORIZON, "gap_week": GAP_WEEK, "areas_needed": 7,
                           "hf_revision": HF_SHA, "verdict_passed": VERDICT.passed, "verdict_n_faster": VERDICT.n_faster,
                           "verdict_n_areas": VERDICT.n_areas, "verdict_halves_same_sign": VERDICT.halves_same_sign})
        metrics = {"verdict_n_faster": VERDICT.n_faster, "n_lags_rule_passes": len(pass_L), "half_gap_before_2010": HALF_GAP[0],
                   "half_gap_2010_on": HALF_GAP[1], "nus_long_run_cents_per_10": lr_cents}
        if MAX_REL_DIFF is not None:
            metrics["max_rel_coef_diff_spark_vs_numpy"] = MAX_REL_DIFF
        if CONVERGED["NUS"]:
            metrics.update({f"nus_weeks_to_{int(lv * 100)}_{d}": w for (d, lv), w in wk.items() if w is not None})
        mlflow.log_metrics({k: float(v) for k, v in metrics.items() if v == v})
        mlflow.log_figure(US_CURVE_FIG, "us_passthrough_curves.html")
        mlflow.log_figure(AREA_CURVE_FIG, "area_passthrough_curves.html")
        mlflow.log_text(bic_tab.to_csv(index=False), "lag_choice_bic.csv")
        mlflow.log_text(stab.to_csv(index=False), "stability_by_half.csv")
        mlflow.log_text(SENS.to_csv(index=False), "lag_sensitivity.csv")

        for a in AREAS:
            with mlflow.start_run(run_name=f"area_{a}", nested=True):
                mlflow.log_params({"duoarea": a, "area_name": AREAS[a][0], "L": L, "engine": ENGINE,
                                   "converges": CONVERGED[a]})
                m = {"n": REF[a].n, "r2": r_squared(a), "phi": LONG_RUN[a].phi, "alpha": LONG_RUN[a].alpha,
                     "ect_1": COEF[a]["ect_1"], "gap_week2": AREA_GAP[a]}
                mlflow.log_metrics({k: float(v) for k, v in m.items() if v == v})
                coef_csv = pd.DataFrame({"term": FEATS, "coef": [COEF[a][c] for c in FEATS],
                                         "numpy_coef": [REF[a].coef[c] for c in FEATS],
                                         "numpy_se": [REF[a].se[c] for c in FEATS],
                                         "hc1_se": [HC1_SE[a][c] for c in FEATS]})
                mlflow.log_text(coef_csv.to_csv(index=False), f"coefficients_{a}.csv")

        model = GasPassthroughModel(COEF["NUS"], L, LONG_RUN["NUS"].phi)
        example = pd.DataFrame({"shock": [SHOCK, -SHOCK], "horizon": [HORIZON, HORIZON]})
        log_kw = dict(python_model=model, code_paths=[os.path.abspath("passthrough.py")],
                      signature=infer_signature(example, model.predict(None, example)), input_example=example)
        log_kw["name" if int(mlflow.__version__.split(".")[0]) >= 3 else "artifact_path"] = "gas_passthrough"
        if ON_DATABRICKS:
            reg_name = f"{CATALOG}.{SCHEMA}.gas_passthrough"
            mlflow.set_registry_uri("databricks-uc")
            try:
                info = mlflow.pyfunc.log_model(registered_model_name=reg_name, **log_kw)
                print(f"registered {reg_name} version {getattr(info, 'registered_model_version', '?')}")
            except Exception as e:  # noqa: BLE001  (Free Edition or a missing UC grant must not stop the notebook)
                print(f"registration of {reg_name} failed ({type(e).__name__}: {str(e)[:160]}); model logged unregistered")
                info = mlflow.pyfunc.log_model(**log_kw)
        else:
            info = mlflow.pyfunc.log_model(**log_kw)
            print("local run: model logged, registration skipped (Unity Catalog only)")
        back = mlflow.pyfunc.load_model(info.model_uri).predict(pd.DataFrame({"shock": [SHOCK], "horizon": [HORIZON]}))
        assert np.allclose(back["share"].to_numpy(), nus_rise), "the logged model does not reproduce the US rise curve"
    print(f"MLflow parent run {parent.info.run_id}: {len(AREAS)} child runs; logged model reproduces the US curve")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Farm to shelf
# MAGIC The same question for groceries: when the price paid to farmers moves, does the shelf price follow, and
# MAGIC how many months later? Only pairs with at least 48 monthly USDA points are in `gold_farm_shelf`
# MAGIC (section 3 applied that rule). With about five years per pair this describes what happened; it does not
# MAGIC test cause.
# MAGIC - **Indexed paths.** Farm and shelf price per pair, each set to 100 in the first month on or after January 2021
# MAGIC   that the pair has, so items with different units share one scale.
# MAGIC - **Best lag.** The month-to-month change in the log farm price, shifted back k months (0 to 6), against the
# MAGIC   change in the log shelf price. The k with the highest correlation r is reported, with the months used (n),
# MAGIC   but only when r is at least 2/sqrt(n); below that, chance alone could produce it, and the table says
# MAGIC   "no clear lag".
# MAGIC - **Farm share, eggs only.** USDA and BLS both price eggs in dollars per dozen, so farm price divided by
# MAGIC   shelf price is meaningful. The other pairs use different units (cwt, bushel or box against pounds), so no
# MAGIC   share is computed for them.

# COMMAND ----------

print("dropped by the >= 48-point rule (see section 3): "
      + (", ".join(f"{r.pair} ({r.usda_points})" for r in few.itertuples()) or "none"))
fsp = sql("SELECT obs_month, pair, farm_price, retail_price FROM {gold_farm_shelf} ORDER BY pair, obs_month").toPandas()
fsp["obs_month"] = pd.to_datetime(fsp["obs_month"])
FS_PAIRS = [p for p in PAIRS if p in set(fsp["pair"])]
N_MONTHS = int(fsp.groupby("pair").size().median())  # months per pair in gold_farm_shelf

BASE_MONTH = pd.Timestamp("2021-01-01")
idx_parts = []
for p in FS_PAIRS:
    g = fsp[fsp["pair"] == p].sort_values("obs_month")
    b = g[g["obs_month"] >= BASE_MONTH].iloc[0]
    idx_parts.append(g.assign(farm_idx=g["farm_price"] / b["farm_price"] * 100,
                              retail_idx=g["retail_price"] / b["retail_price"] * 100))
fsi = pd.concat(idx_parts, ignore_index=True)

n_cols = 2
n_rows = math.ceil(len(FS_PAIRS) / n_cols)
fig = make_subplots(rows=n_rows, cols=n_cols, shared_xaxes=True, vertical_spacing=0.05, horizontal_spacing=0.08,
                    subplot_titles=FS_PAIRS)
for i, p in enumerate(FS_PAIRS):
    r, c = i // n_cols + 1, i % n_cols + 1
    g = fsi[fsi["pair"] == p]
    fig.add_scatter(x=g["obs_month"], y=g["farm_idx"], name="farm price", line=dict(color=PALETTE[2], width=1.6),
                    showlegend=i == 0, hovertemplate="%{x|%b %Y}: %{y:.0f}<extra>farm</extra>", row=r, col=c)
    fig.add_scatter(x=g["obs_month"], y=g["retail_idx"], name="shelf price", line=dict(color=PALETTE[1], width=1.6),
                    showlegend=i == 0, hovertemplate="%{x|%b %Y}: %{y:.0f}<extra>shelf</extra>", row=r, col=c)
    fig.add_hline(y=100, line=dict(color=AXIS, dash="dot", width=1), row=r, col=c)
fig.update_annotations(font_size=12)
fig.update_layout(title="Farm price and shelf price, indexed (first month on or after January 2021 = 100)")
show(fig, height=190 * n_rows + 100,
     subtitle=f"Monthly, about {N_MONTHS} months per pair ({fsp['obs_month'].min():%b %Y} to {fsp['obs_month'].max():%b %Y}): "
              "descriptive, not causal. Each line is divided by its own value in the first month on or after January 2021.")

# COMMAND ----------

MAX_K = 6
Z_TRIES = NormalDist().inv_cdf(1 - 0.05 / 2 / (MAX_K + 1))
lag_rows = []
for p in FS_PAIRS:
    g = fsp[fsp["pair"] == p].set_index("obs_month").sort_index()
    best = passthrough.best_lag_corr(g["farm_price"], g["retail_price"], max_lag=MAX_K)
    if best is None:
        lag_rows.append({"pair": p, "k (months)": None, "r": None, "n": 0, "noise bar 2/sqrt(n)": None,
                         "best lag": "no usable months", f"clears {Z_TRIES:.1f}/sqrt(n)": False})
    else:
        k, r, n = best
        bar = 2 / math.sqrt(n)
        lag_rows.append({"pair": p, "k (months)": k, "r": round(r, 4), "n": n, "noise bar 2/sqrt(n)": round(bar, 4),
                         "best lag": (f"{k} month" + ("" if k == 1 else "s")) if r >= bar else "no clear lag",
                         f"clears {Z_TRIES:.1f}/sqrt(n)": bool(r >= Z_TRIES / math.sqrt(n))})
lag_tab = pd.DataFrame(lag_rows)
table(lag_tab)
for row in lag_rows:
    print(f"best lag {row['pair']}: " + ("no usable months" if row["k (months)"] is None
                                         else f"{row['best lag']} (k = {int(row['k (months)'])}, r = {row['r']:.4f}, "
                                              f"n = {row['n']}, noise bar 2/sqrt(n) = {row['noise bar 2/sqrt(n)']:.4f})"))

ok = lag_tab.dropna(subset=["k (months)"])
if len(ok):
    top = ok.sort_values("r", ascending=False).iloc[0]
    unclear = ok[ok["best lag"] == "no clear lag"]["pair"].tolist()
    n_strict = int(ok[f"clears {Z_TRIES:.1f}/sqrt(n)"].sum())
    html(f"<p style='font-family:system-ui,sans-serif;font-size:14px;color:{INK2};max-width:900px'>"
         f"k is how many months earlier the farm price change is matched to a shelf price change; r is their correlation "
         f"(1 = move together, 0 = unrelated). With n monthly changes, two unrelated series give an r below 2/sqrt(n) "
         f"(about {2 / math.sqrt(ok['n'].median()):.2f} here) about 95% of the time, so a best lag is shown only when r "
         f"clears that bar; otherwise the table says \"no clear lag\" ({', '.join(unclear) or 'none'}: "
         f"{len(unclear)} of {len(ok)} pairs). Taking the best of {MAX_K + 1} lags raises the bar further: allowing for "
         f"{MAX_K + 1} tries (Bonferroni) it is about {Z_TRIES:.1f}/sqrt(n), which {n_strict} of {len(ok)} pairs clear. "
         f"The strongest link is {top['pair']} (r = {top['r']:.2f} at k = {int(top['k (months)'])}).</p>")

# COMMAND ----------

eg = fsp[fsp["pair"] == "eggs"].sort_values("obs_month").reset_index(drop=True)
eg["share"] = eg["farm_price"] / eg["retail_price"]
WINDOWS = [("2022-01-01", "2023-12-01"), ("2024-07-01", "2025-12-01")]
peaks = []
for lo, hi in WINDOWS:
    w = eg[(eg["obs_month"] >= lo) & (eg["obs_month"] <= hi)]
    if len(w):
        peaks.append(w.loc[w["retail_price"].idxmax()])

fig = make_subplots(rows=2, cols=1, shared_xaxes=True, row_heights=[0.55, 0.45], vertical_spacing=0.07)
fig.add_scatter(x=eg["obs_month"], y=eg["retail_price"], name="shelf price (BLS)", line=dict(color=PALETTE[1], width=1.8),
                hovertemplate="%{x|%b %Y}: $%{y:.2f}<extra>shelf</extra>", row=1, col=1)
fig.add_scatter(x=eg["obs_month"], y=eg["farm_price"], name="farm price (USDA)", line=dict(color=PALETTE[2], width=1.8),
                hovertemplate="%{x|%b %Y}: $%{y:.2f}<extra>farm</extra>", row=1, col=1)
fig.add_scatter(x=eg["obs_month"], y=eg["share"], name="farm share of shelf price", line=dict(color=PALETTE[0], width=2),
                hovertemplate="%{x|%b %Y}: %{y:.0%}<extra>farm share</extra>", row=2, col=1)
for i, pk in enumerate(peaks):
    fig.add_annotation(x=pk["obs_month"], y=pk["retail_price"], row=1, col=1, showarrow=True, arrowhead=0, arrowcolor=INK2,
                       ax=-80, ay=-10, align="right", font=dict(size=11, color=INK2),
                       text=f"avian-flu egg shortage<br>shelf ${pk['retail_price']:.2f} in {pk['obs_month']:%b %Y}")
fig.update_yaxes(title="USD per dozen", tickprefix="$", row=1, col=1)
fig.update_yaxes(title="farm share", tickformat=".0%", row=2, col=1)
fig.update_layout(title="Eggs: what the farmer gets as a share of the shelf price")
show(fig, height=620, subtitle=f"Monthly, about {N_MONTHS} months: descriptive, not causal. Both series are dollars per dozen, "
                               "but USDA is all table eggs, price received by producers, and BLS is grade A large, retail.<br>"
                               "They are different products, so the share is a rough guide, not a true margin, which is also "
                               "why it can exceed 100%.<br>"
                               "Labels mark the highest shelf price in 2022-2023 and in mid 2024 to 2025.")
print("egg peaks (highest shelf price in each window): "
      + "; ".join(f"{pk['obs_month']:%Y-%m} shelf ${pk['retail_price']:.2f}, farm ${pk['farm_price']:.2f}, "
                  f"share {pk['share']:.0%}" for pk in peaks))
print(f"egg farm share: median {eg['share'].median():.0%}, range {eg['share'].min():.0%} to {eg['share'].max():.0%}, "
      f"{len(eg)} months")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8. Unity Catalog: a SQL function and a dashboard view
# MAGIC `passthrough_weeks(region, direction, share)` answers "how many weeks until a wholesale move is this share
# MAGIC passed through at the pump?" from `gold_gas_curves`. `v_gas_dashboard` gives a dashboard the area name, date,
# MAGIC pump price, wholesale price and spread in one place. Both need Unity Catalog, so they are created only when
# MAGIC Delta writes are on. Otherwise the cell prints "skipped" and runs the same question as plain Spark SQL on the
# MAGIC session view, so the logic is still shown.

# COMMAND ----------

DEMO = ("NUS", "fall", 0.9)
if WRITE_DELTA:
    spark.sql(f"""
        CREATE OR REPLACE FUNCTION {CATALOG}.{SCHEMA}.passthrough_weeks(p_region STRING, p_direction STRING, p_share DOUBLE)
        RETURNS INT
        COMMENT 'Weeks until a wholesale gasoline move is this share passed through at the pump'
        RETURN SELECT MIN(week) FROM {CATALOG}.{SCHEMA}.gold_gas_curves c
               WHERE c.duoarea = p_region AND c.direction = p_direction AND c.share >= p_share
    """)
    spark.sql(f"""
        CREATE OR REPLACE VIEW {CATALOG}.{SCHEMA}.v_gas_dashboard
        COMMENT 'Weekly pump price, wholesale price and spread by area, for dashboards' AS
        SELECT area_name, obs_date, retail, wholesale, spread FROM {CATALOG}.{SCHEMA}.gold_gas_weekly
    """)
    fn_weeks = spark.sql(f"SELECT {CATALOG}.{SCHEMA}.passthrough_weeks('{DEMO[0]}', '{DEMO[1]}', {DEMO[2]}) AS weeks").first()["weeks"]
    print(f"{CATALOG}.{SCHEMA}.passthrough_weeks{DEMO} = {fn_weeks}")
    table(spark.sql(f"SELECT * FROM {CATALOG}.{SCHEMA}.v_gas_dashboard ORDER BY obs_date DESC LIMIT 5"))
else:
    print("skipped: needs Unity Catalog (CREATE FUNCTION and a persistent view)")
    spark.sql("""CREATE OR REPLACE TEMP VIEW v_gas_dashboard AS
                 SELECT area_name, obs_date, retail, wholesale, spread FROM gold_gas_weekly""")
    fn_weeks = sql(f"""
        SELECT MIN(week) AS weeks FROM {{gold_gas_curves}} c
        WHERE c.duoarea = '{DEMO[0]}' AND c.direction = '{DEMO[1]}' AND c.share >= {DEMO[2]}""").first()["weeks"]
    print(f"same question on the session view: passthrough_weeks{DEMO} = {fn_weeks}")
    table(spark.sql("SELECT * FROM v_gas_dashboard ORDER BY obs_date DESC LIMIT 5"))
expected = passthrough.weeks_to(CURVES[DEMO[0]][1 if DEMO[1] == "fall" else 0], DEMO[2]) if CONVERGED[DEMO[0]] else None
assert fn_weeks == expected, f"SQL answer {fn_weeks} differs from the python curve answer {expected}"

# COMMAND ----------

summary_lines = [
    f"Test: {headline}. {sentence}",
    f"Lag sensitivity: {robust}",
    f"Long run: a 10-cent wholesale move ends as {lr_cents:.1f} cents at the pump (US average).",
]
if CONVERGED["NUS"]:
    summary_lines.append(f"Error correction: {PULL_WORD} (ect_1 = {ect:.3f}"
                         + (f", half-life {half_life:.0f} weeks)." if half_life else ")."))
for line in summary_lines:
    print(line)

CLOSING = f"""
<div style='font-family:system-ui,sans-serif;font-size:14px;color:{INK};max-width:900px;line-height:1.5'>
<h3 style='margin-bottom:4px'>What the data does and doesn't say</h3>
<p><b>{headline}.</b> {sentence} {robust} {after}</p>
<p>{f"<b>The pull back to the long run is {PULL_WORD}.</b> ect_1 = {ect:.3f}" + (f", so a leftover gap halves {'only ' if PULL_WEAK else ''}every {half_life:.0f} weeks." if half_life else ".") if CONVERGED['NUS'] else '<b>The US-average fit has no convergence.</b>'}
In the long run, a 10-cent wholesale move ends as <b>{lr_cents:.1f} cents</b> at the pump (phi x 10).</p>
<p><b>Limits.</b></p>
<ul>
<li>Gasoline: one model per area on weekly data, a simulation from fitted coefficients. It describes the pattern; it does not prove that stations choose to pass rises faster.</li>
<li>BLS CPI/PPI in the dataset only start in 2024 (Hugging Face snapshot checked 2026-12-02), too short for a pass-through study, so they are not used.</li>
<li>The World Bank pink sheet holds only 24 months (Hugging Face snapshot checked 2026-12-02), too short to estimate lags.</li>
<li>Farm to shelf: about {N_MONTHS} monthly points per pair, short and descriptive. The USDA and BLS series are different products
(for example all table eggs against grade A large), so shares are a rough guide, and only eggs share a unit.</li>
</ul>
<p><b>Extension.</b> The USDA ERS price-spread tables split the shelf price into farm, wholesale and retail parts.
They would turn the farm share from a rough guide into a proper margin, and are the natural next source.</p>
</div>
"""
html(CLOSING)
