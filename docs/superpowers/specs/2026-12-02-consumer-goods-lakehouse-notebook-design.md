# Consumer goods lakehouse notebook: design

Date: 2026-12-02. Status: draft for approval.

## Intent

A Databricks notebook, `notebooks/databricks/consumer_goods_lakehouse.py`, that is an interview
portfolio piece. It shows platform skills (Delta tables in Unity Catalog, Spark SQL, Spark ML,
MLflow, a Delta / Unity Catalog feature) applied to one question:

> How fast do upstream costs reach shelf prices, and do prices rise faster than they fall?

It sits beside `notebooks/consumer_goods_eda.ipynb` (DuckDB, 82 cells), which stays unchanged.
That notebook's sections 6 (eggs) and 7 (gasoline lag) are the seed; this one turns them into a
proper pass-through study.

Siblings with the same structure: `str-housing-pipeline/notebooks/databricks/str_housing_lakehouse.py`
and `ClinicalTrialsGovParser/notebooks/databricks/ctgov_lakehouse.py`. Reuse their setup-cell
pattern (widgets, `N()`, `sql()`, `land()`, chart theme, `tiles()`, `ON_DATABRICKS` local fallback).

## Goals

1. Land the needed tables from Hugging Face into bronze / silver / gold Delta tables in
   `workspace.consumer_goods`, with lineage columns, constraints and table comments.
2. **Gasoline, the long series (headline).** Daily wholesale spot (EIA, Gulf Coast and NY Harbor
   conventional regular, 1986 onward) to weekly retail regular (EIA, US and 8 regions, 1990 onward).
   Fit an asymmetric error-correction model (rules below) and plot cumulative pass-through curves
   for a 10-cent rise versus a 10-cent fall. Report how many weeks until 50% and 90% has passed through, each way.
   This is the "rockets and feathers" test.
3. **Farm to shelf, a short panel.** Monthly USDA prices received (2021 onward) paired with BLS
   average retail prices for about ten products: eggs, chickens/whole chicken, hogs/bacon,
   cattle/ground beef, milk/whole milk, wheat/flour, potatoes, oranges, strawberries, tomatoes,
   rice. Per pair: the lag with the strongest correlation of monthly changes, indexed price
   paths, and, for eggs only (same units on both sides), the farm share of the retail price,
   with the 2022-2025 egg price spikes as the worked example. Present this as descriptive: about 65 months per pair.
4. Spark ML `LinearRegression` for the gasoline model, tracked in MLflow (params, coefficients,
   R-squared, the pass-through curves as an artifact), registered as
   `workspace.consumer_goods.gas_passthrough`.
5. One Unity Catalog feature the siblings don't show: a SQL function
   `workspace.consumer_goods.passthrough_weeks(region, direction, share)` that answers "how many
   weeks to X% pass-through" from the gold table, plus a gold view for a dashboard.
6. A closing "what the data does and doesn't say" section.

## Non-goals

- WFP / FEWS NET world food prices, Open Food Facts, Kroger, Medicare drugs, electricity. The EDA
  notebook covers them; the food-price-spike project covers WFP.
- CPI and PPI pass-through: the HF tables only start in 2024 (about 30 months). Mention as a
  limitation, don't build on it.
- World Bank pink sheet: only 24 months on HF. Not used.
- Forecasting retail prices.

## Anti-goals (fail even if it runs)

- An asymmetry result that only appears with one lag length or one sample window. Fix the lag
  length rule before fitting (for example, choose by information criterion on pre-2010 data, then
  apply to the full sample) and show the result is stable across regions.
- Treating the farm-to-shelf correlations as causal or as precise. They are short samples; say so
  in the chart subtitles, not only at the end.
- A notebook that has never run on Databricks presented as finished: smoke-test locally, then one
  Serverless run with outputs saved.

## Data (checked live 2026-12-02, HF `ZanderL1337/consumer-goods-price-pipeline`)

| Table | Coverage | Use |
|---|---|---|
| `eia_gas_spot` | 5 daily series, 1986-06 to 2026-09 | wholesale side |
| `eia_gas_retail` | weekly, 9 areas, regular from 1990-08 to 2026-08 | retail side |
| `usda_prices_received` | monthly, 2021-01 to 2026-07, many commodity descriptions | farm side |
| `bls_avg_prices` | monthly, 1976 onward for most items | retail side for food |

Gotchas found: HF tables carry `month` and `year` columns (repo convention says never use those
names; drop them in silver). `bls_avg_prices.date` is text. Some USDA series stop in 2025-01 or
have 5-6 points: keep only series with at least 48 monthly points.

## Constraints

- Free Edition Serverless only, no cost. Read HF with `huggingface_hub` into pandas, then
  `spark.createDataFrame`. Pin the dataset revision with a widget and print the resolved sha.
- Must also run locally (pyspark 3.5.3, `write_delta=no`) for the smoke test.
- Repo convention: no columns named `year` or `month`; ASCII-only console output.
- Run CI's lint and tests repo-wide before pushing.
- The user runs it with Run all (`jobs/runs/submit` is disabled).
- Use the `PycharmProjects/consumer-goods-price-pipeline` clone. A stale clone at
  `~/consumer-goods-price-pipeline` (last commit 2026-08-28) also exists; don't use it.

## Approaches considered

- **A. New lakehouse notebook per repo (picked by the user).**
- B. Add sections to the EDA notebook. Rejected: already 82 cells, and more DuckDB doesn't show
  the Databricks side.
- C. Cross-repo notebook linking shipping disruptions to prices. Deferred to after A.

## Decided

- Location `notebooks/databricks/consumer_goods_lakehouse.py`, in the existing Git folder.
- Schema `workspace.consumer_goods`. Widgets: catalog, schema, write_delta, hf_revision.
- Headline: gasoline asymmetric pass-through; farm-to-shelf as the second, descriptive part.

## My calls (correct any)

- Wholesale price for each retail region: Gulf Coast spot for the US average and Gulf/Midwest
  regions, NY Harbor for the East Coast, LA RBOB for the West Coast. Weekly wholesale = mean of
  the daily prices in the retail survey week (EIA surveys on Mondays).
- UC SQL function as the "new platform feature" for this notebook.

## Model and measurement rules, fixed before fitting (my calls, from the builder check)

- **Gasoline model: the standard rockets-and-feathers error-correction model** (Borenstein,
  Cameron and Gilbert, 1997). Weekly retail change is regressed on: lagged wholesale increases
  and decreases separately (0 to L weeks), lagged retail increases and decreases, and last
  week's gap between retail and the long-run retail-wholesale relation. The long-run relation
  comes from a first-stage levels regression. Cumulative pass-through is simulated for a
  10-cent wholesale rise and a 10-cent fall, and is expressed as a share of the long-run
  pass-through, so it converges and "weeks to 50% / 90%" is always defined. The long-run
  pass-through in cents is reported next to it.
- **Lag length L** (at most 8) is chosen by BIC on US-average data before 2010, then fixed for
  every region and every window.
- **Stability test (passes or fails, decided now).** Asymmetry counts as found if increases pass
  through faster than decreases at week 2 in at least 7 of 9 areas, and with the same sign in
  both halves of the sample (before and after 2010-01-01). If it fails, the notebook says so and
  leads with that.
- **Regions and registry.** Fit per area. Log each area as an MLflow child run under one parent.
  Register the US-average model only as `gas_passthrough`. The gold table holds the curves for
  all areas, so the UC function can take `region`.
- **Spark ML with a fallback.** Use `pyspark.ml` `LinearRegression`. If `pyspark.ml` or model
  registration isn't available on the serverless version, fall back the way the ctgov sibling
  does: the same OLS in statsmodels, logged as an MLflow pyfunc. Print which path ran.
- **Farm share only where units match.** Eggs (dollars per dozen on both sides) gets a farm-share
  chart. All other pairs are shown as indexed price changes plus the best-lag correlation of
  monthly changes, with no farm share. Guessed conversion factors would be easy to attack in an
  interview. Using USDA ERS price-spread factors is listed as an extension, not built.

## Left to the builder

- Exact product pairs once series lengths are checked (drop a pair if either side is too short).
- Chart list and section boundaries.
- Whether to include diesel as a second fuel.
