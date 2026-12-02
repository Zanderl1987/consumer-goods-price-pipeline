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
# MAGIC
# MAGIC Run on **Serverless** compute (not a SQL warehouse). Widgets set the catalog, the schema, whether
# MAGIC tables are written to Unity Catalog or kept as session views, and the dataset revision to read.

# COMMAND ----------

# MAGIC %pip install -q "plotly>=5.22" "mlflow-skinny[databricks]>=2.16"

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

import numpy as np
import pandas as pd
import plotly.express as px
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
        if cluster_by:
            w = w.clusterBy(*cluster_by)
        w.saveAsTable(N(name))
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
                          margin=dict(t=105))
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
assert "tomatoes" not in set(fs["pair"]), "tomatoes (47 USDA points) must not reach gold_farm_shelf"
assert set(fs["pair"]) == set(PAIRS) - set(few["pair"]), "gold_farm_shelf pairs differ from the >= 48-point rule"
