# Consumer Goods Lakehouse Notebook Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A Databricks notebook that lands consumer-price data from Hugging Face into Delta tables and tests whether pump prices rise faster than they fall, plus a short farm-to-shelf panel.

**Architecture:** Pure numeric logic (weekly alignment, the error-correction model, lag choice, pass-through curves, verdict, best-lag correlation) lives in `notebooks/databricks/passthrough.py`, which pytest covers and the notebook imports. The notebook (Databricks source format) does I/O, Spark SQL feature building, Spark ML fits, MLflow and charts. Spark coefficients are cross-checked against the numpy reference.

**Tech Stack:** PySpark (Spark Connect on Serverless, local 3.5.3 for smoke tests), Delta / Unity Catalog, MLflow, pandas, numpy, Plotly, huggingface_hub.

**Spec:** `docs/superpowers/specs/2026-12-02-consumer-goods-lakehouse-notebook-design.md`

## Global Constraints

- Free Edition Serverless compute only; no SQL warehouse; no paid features.
- Read HF `ZanderL1337/consumer-goods-price-pipeline` with `huggingface_hub`; pin the revision with a widget (default `main`) and print the resolved commit sha.
- Must run locally with `write_delta=no` (pyspark 3.5.3). OSS Spark has no `QUALIFY`; serverless has no `DataFrame.cache()`.
- Never create a column named `year` or `month`; drop the HF tables' `month` and `year` columns in silver.
- ASCII-only console output.
- Schema `workspace.consumer_goods`; widgets: `catalog`, `schema`, `write_delta`, `hf_revision`.
- Lag length L <= 8, chosen by BIC on US-average (`NUS`) data before 2010-01-01, then fixed everywhere.
- Asymmetry passes iff increases pass through faster than decreases at week 2 in >= 7 of 9 areas AND the US-average gap has the same sign before and after 2010-01-01.
- Farm share is computed for eggs only. Keep a USDA series only with >= 48 monthly points.
- Register only the US-average model, as `workspace.consumer_goods.gas_passthrough`.
- Use the `C:\Users\zande\PycharmProjects\consumer-goods-price-pipeline` clone, not `~/consumer-goods-price-pipeline`.
- Python for tests: `C:\ProgramData\anaconda3\python.exe -m pytest tests -v`.

## Pinned data choices

Gas areas (`eia_gas_retail`, `product = 'EPMR'`, weekly Mondays) and their wholesale series (`eia_gas_spot.series`):

| duoarea | Area | Wholesale series |
|---|---|---|
| NUS | US average | `EER_EPMRU_PF4_RGC_DPG` (Gulf Coast conventional) |
| R10, R1X, R1Y, R1Z | East Coast, New England, Central Atlantic, Lower Atlantic | `EER_EPMRU_PF4_Y35NY_DPG` (NY Harbor conventional) |
| R20, R30, R40 | Midwest, Gulf Coast, Rocky Mountain | `EER_EPMRU_PF4_RGC_DPG` |
| R50 | West Coast | `EER_EPMRR_PF4_Y05LA_DPG` (LA RBOB, from 2003-03) |

Weekly wholesale for retail Monday `d` = mean of daily spot prices dated `d-7 .. d-1` (the week the station saw before the Monday survey).

Farm-to-shelf pairs (`usda_prices_received.description` prefix -> `bls_avg_prices.series_id`):

| Pair | USDA description starts with | BLS series |
|---|---|---|
| eggs | `EGGS, TABLE - PRICE RECEIVED, MEASURED IN $ / DOZEN` | APU0000708111 |
| chicken | `CHICKENS, BROILERS - PRICE RECEIVED, MEASURED IN $ / LB` | APU0000706111 |
| bacon | `HOGS - PRICE RECEIVED, MEASURED IN $ / CWT` | APU0000704111 |
| ground beef | `CATTLE, STEERS & HEIFERS, GE 500 LBS - PRICE RECEIVED, MEASURED IN $ / CWT` | APU0000703112 |
| milk | `MILK - PRICE RECEIVED, MEASURED IN $ / CWT` | APU0000709112 |
| flour | `WHEAT - PRICE RECEIVED, MEASURED IN $ / BU` | APU0000701111 |
| potatoes | `POTATOES, FRESH MARKET - PRICE RECEIVED, MEASURED IN $ / CWT` | APU0000712112 |
| oranges | `ORANGES, FRESH MARKET - PRICE RECEIVED, MEASURED IN $ / BOX, FOB` | APU0000711311 |
| strawberries | `STRAWBERRIES, FRESH MARKET - PRICE RECEIVED, MEASURED IN $ / CWT` | APU0000711415 |
| tomatoes | `TOMATOES, IN THE OPEN, FRESH MARKET - PRICE RECEIVED, MEASURED IN $` | APU0000712311 |
| rice | `RICE, LONG GRAIN - PRICE RECEIVED, MEASURED IN $ / CWT` | APU0000701312 |

Tomatoes has 47 USDA points; the >= 48 rule drops it and the notebook prints that.

## Review Focus

1. A gas area whose series starts late (R50 from 2003) - the pre-2010 half is short; the fit must still run and the stability table must show its n.
2. Weeks with no spot prices in `d-7 .. d-1` (holidays, gaps) - weekly wholesale is NULL and the row is dropped, not filled with 0.
3. A fitted model whose error-correction coefficient is >= 0 (no convergence) - `simulate_curve` returns a curve that never reaches 90%, `weeks_to` returns None, and the table shows "not reached" instead of crashing.
4. Spark ML unavailable or registration failing on Serverless - numpy path runs, the engine used is printed, and the notebook continues.
5. A USDA/BLS pair with a gap month - change-correlations use only months where both sides and their previous month exist.

---

### Task 1: Local smoke-test harness (shared by both lakehouse notebooks)

**Files:**
- Create: `C:\Users\zande\PycharmProjects\work-notes\cross-pipeline\tools\databricks_smoke.py`
- Create: `C:\Users\zande\.venvs\dbx-smoke\` (venv)

**Interfaces:**
- Produces: `python databricks_smoke.py <notebook.py> [--until "<heading substring>"] [--png-dir DIR]`. It splits on `# COMMAND ----------`, skips `%pip` / `%md` / `restartPython` cells, execs the rest in one namespace with cwd = the notebook's folder, patches `plotly.graph_objects.Figure.show` to write numbered PNGs (kaleido) to `--png-dir`, prints `CELL n OK (s)` per cell and stops with the traceback on the first failure. It sets `SPARK_LOCAL_HOSTNAME=localhost`, `MLFLOW_ALLOW_FILE_STORE=true`, and `PYSPARK_PYTHON` to the venv python.

- [ ] **Step 1: Create the venv** with `C:\ProgramData\anaconda3\python.exe -m venv C:\Users\zande\.venvs\dbx-smoke`, then install `pyspark==3.5.3 pandas pyarrow numpy scipy "plotly>=5.22" "kaleido>=1" mlflow huggingface_hub ipython`.
- [ ] **Step 2: Write the runner.**
- [ ] **Step 3: Verify the harness on a known notebook.** Run it on `C:\Users\zande\PycharmProjects\str-housing-pipeline\notebooks\databricks\str_housing_lakehouse.py --png-dir <scratch>`. Expected: every cell prints OK, PNGs appear. If a cell fails because of the harness, not the notebook, fix the harness.
- [ ] **Step 4: Commit** in `work-notes` (`git add cross-pipeline/tools/databricks_smoke.py`), message "Add local smoke runner for Databricks source notebooks".

### Task 2: `passthrough.py` - the numeric core, test-first

**Files:**
- Create: `notebooks/databricks/passthrough.py`
- Test: `tests/test_passthrough.py` (puts `notebooks/databricks` on `sys.path` at the top)

**Interfaces:**
- Produces (pandas/numpy only; no Spark import):
  - `weekly_wholesale(spot: pd.DataFrame, retail_dates: pd.Series) -> pd.Series` - `spot` has `date`, `price`; returns one value per retail date (mean over `d-7 .. d-1`, NaN if none), indexed like `retail_dates`.
  - `ecm_frame(df: pd.DataFrame, lags: int, long_run: LongRun | None = None) -> tuple[pd.DataFrame, pd.Series, LongRun]` - `df` has `retail`, `wholesale` sorted by date. Columns, in this order: `dw_pos_0..L`, `dw_neg_0..L`, `dr_pos_1..L`, `dr_neg_1..L`, `ect_1`, `const`. `dw_pos = max(dW, 0)`, `dw_neg = min(dW, 0)`; `ect_1 = retail_{t-1} - alpha - phi * wholesale_{t-1}`. When `long_run` is None it is fitted on `df` by OLS of retail on wholesale. Rows with any NaN are dropped. y is `dR`.
  - `LongRun` - frozen dataclass `(alpha: float, phi: float)`.
  - `OlsFit` - frozen dataclass `(coef: dict[str, float], se: dict[str, float], rss: float, n: int, k: int)`.
  - `ols(X: pd.DataFrame, y: pd.Series) -> OlsFit` - `np.linalg.lstsq`; classical standard errors.
  - `bic(fit: OlsFit) -> float` - `n * ln(rss / n) + k * ln(n)`.
  - `select_lag(df: pd.DataFrame, max_lag: int = 8) -> int` - fits L = 1..max_lag on the same rows (drop the first `max_lag + 1` rows for every L) and returns the lowest-BIC L.
  - `simulate_curve(coef: dict[str, float], lags: int, phi: float, shock: float, horizon: int = 26) -> np.ndarray` - see Step 3.
  - `weeks_to(curve: np.ndarray, level: float) -> int | None` - first index with `curve >= level`, else None.
  - `Verdict` - frozen dataclass `(passed: bool, n_faster: int, n_areas: int, halves_same_sign: bool)`.
  - `asymmetry_verdict(area_gap: dict[str, float], half_gap: tuple[float, float], need: int = 7) -> Verdict` - gap = rise curve minus fall curve at week 2; `n_faster` = areas with gap > 0; halves agree when both halves' gaps are > 0 or both < 0.
  - `best_lag_corr(farm: pd.Series, retail: pd.Series, max_lag: int = 6) -> tuple[int, float, int]` - monthly series indexed by month-start date; correlates `diff(log farm)` at t-k with `diff(log retail)` at t for k = 0..max_lag over months where both exist; returns (best k by highest r, r, n).

- [ ] **Step 1: Write the failing tests.**

```python
def test_weekly_wholesale_uses_the_seven_days_before_the_survey():
    spot = pd.DataFrame({"date": pd.date_range("2024-01-01", "2024-01-14"), "price": range(1, 15)})
    out = weekly_wholesale(spot, pd.Series(pd.to_datetime(["2024-01-08", "2024-01-15"])))
    assert out.tolist() == [4.0, 11.0]          # mean of Jan 1-7, then Jan 8-14

def test_weekly_wholesale_is_nan_when_no_prices():
    spot = pd.DataFrame({"date": pd.to_datetime(["2024-01-01"]), "price": [2.0]})
    assert weekly_wholesale(spot, pd.Series(pd.to_datetime(["2024-03-04"]))).isna().all()

def test_ols_matches_polyfit():           # y = 3 + 2x
def test_ecm_frame_columns_and_signs():   # L=2 -> exact column list above; dw_pos >= 0 >= dw_neg
def test_select_lag_recovers_planted_lag():   # synthetic ECM with true L=3, n=1500, seed 0 -> 3
def test_symmetric_model_curves_match():  # same pos/neg coefs -> rise and fall curves equal to 1e-12
def test_curve_converges_to_one():        # ect_1 = -0.2 -> curve[-1] within 1e-3 of 1.0 at horizon 60
def test_planted_rockets_and_feathers():  # data simulated with faster rises -> fitted rise curve > fall curve at week 2
def test_weeks_to_none_when_never_reached():  # ect_1 = 0.0 and no dw terms -> weeks_to(curve, 0.9) is None
def test_verdict_rule():
    v = asymmetry_verdict({f"a{i}": (0.1 if i < 7 else -0.1) for i in range(9)}, (0.05, 0.02))
    assert v == Verdict(True, 7, 9, True)
    assert not asymmetry_verdict({f"a{i}": (0.1 if i < 6 else -0.1) for i in range(9)}, (0.05, 0.02)).passed
    assert not asymmetry_verdict({f"a{i}": 0.1 for i in range(9)}, (0.05, -0.02)).passed
def test_best_lag_corr_finds_planted_lag():   # retail = farm shifted 2 months + noise -> k == 2
def test_best_lag_corr_skips_gap_months():    # drop one month from retail -> n shrinks, no exception
```

- [ ] **Step 2: Run and see them fail.** `C:\ProgramData\anaconda3\python.exe -m pytest tests/test_passthrough.py -v` -> ImportError.
- [ ] **Step 3: Implement `passthrough.py`.** `simulate_curve` algorithm (deviations from equilibrium, so `const` is ignored):

```text
W[t] = 0 for t < 0, shock for t >= 0          # one permanent step at week 0
R[-1..-L-1] = 0
for t in 0..horizon-1:
    dW_k = W[t-k] - W[t-k-1]                  # for k = 0..L
    dR_j = R[t-j] - R[t-j-1]                  # for j = 1..L
    ect  = R[t-1] - phi * W[t-1]
    dR = sum(coef[dw_pos_k]*max(dW_k,0) + coef[dw_neg_k]*min(dW_k,0))
       + sum(coef[dr_pos_j]*max(dR_j,0) + coef[dr_neg_j]*min(dR_j,0))
       + coef[ect_1]*ect
    R[t] = R[t-1] + dR
return R[0..horizon-1] / (phi * shock)        # share of the long-run move; positive for rises and falls
```

- [ ] **Step 4: Run the tests.** Expected: all pass. Then run the whole suite (`-m pytest tests -v`) to confirm nothing else broke.
- [ ] **Step 5: Commit** `notebooks/databricks/passthrough.py tests/test_passthrough.py` - "Add pass-through model core for the lakehouse notebook".

### Task 3: Notebook - setup, bronze, silver, gold

**Files:**
- Create: `notebooks/databricks/consumer_goods_lakehouse.py`

**Interfaces:**
- Consumes: `passthrough.weekly_wholesale`.
- Produces tables (Delta when `write_delta=yes`, else session views; via the sibling helpers `N()`, `sql()`, `land()` copied from `str_housing_lakehouse.py` lines 77-195):
  - `bronze_gas_spot`, `bronze_gas_retail`, `bronze_prices_received`, `bronze_avg_prices` - raw rows + `_source_file`, `_hf_revision`, `_loaded_at`.
  - `silver_gas_spot(obs_date DATE, series STRING, price DOUBLE)`, `silver_gas_retail(obs_date DATE, duoarea STRING, price DOUBLE)` (regular only), `silver_farm(obs_month DATE, pair STRING, farm_price DOUBLE, farm_unit STRING)`, `silver_retail_food(obs_month DATE, pair STRING, retail_price DOUBLE)`. CHECK constraints `price > 0` on Delta. No `year` / `month` columns.
  - `gold_gas_weekly(obs_date DATE, duoarea STRING, area_name STRING, retail DOUBLE, wholesale DOUBLE, spread DOUBLE)` - liquid-clustered by `duoarea`.
  - `gold_farm_shelf(obs_month DATE, pair STRING, farm_price DOUBLE, retail_price DOUBLE)`.
  - Python constants `AREAS: dict[str, tuple[str, str]]` (duoarea -> (name, spot series)) and `PAIRS: dict[str, tuple[str, str]]` from the pinned tables above.

- [ ] **Step 1: Write the header markdown** (question, sources table, lineage diagram, section list, "run on Serverless"), `%pip install -q "plotly>=5.22" "mlflow-skinny[databricks]>=2.16"`, the restart cell, then setup with the four widgets. Resolve the revision with `HfApi().dataset_info(REPO, revision=W["hf_revision"]).sha`, download the four tables with `hf_hub_download(..., revision=sha)`, and import `passthrough` after `sys.path.insert(0, os.getcwd())`.
- [ ] **Step 2: Bronze, silver, gold.** Build `gold_gas_weekly` in pandas with `weekly_wholesale` per area, then `createDataFrame`. Silver drops duplicates on the natural keys `(series, obs_date)`, `(duoarea, obs_date)`, `(pair, obs_month)` and prints how many rows went. Add data-quality gates as `assert`s: 9 areas in gold; every area has >= 500 weeks with both prices; no NULL wholesale in gold (dropped beforehand, with the count printed).
- [ ] **Step 3: Smoke-run to the end of gold.** `C:\Users\zande\.venvs\dbx-smoke\Scripts\python.exe <work-notes>\cross-pipeline\tools\databricks_smoke.py notebooks/databricks/consumer_goods_lakehouse.py --png-dir <scratch>`. Expected: all cells OK; the printed counts show 9 areas, and R50 starts in 2003.
- [ ] **Step 4: Commit** - "Notebook: land consumer-goods prices as bronze/silver/gold".

### Task 4: Notebook - the gasoline model, curves, verdict, MLflow

**Files:**
- Modify: `notebooks/databricks/consumer_goods_lakehouse.py` (append sections 4-6)

**Interfaces:**
- Consumes: `gold_gas_weekly`; `passthrough.ecm_frame`, `ols`, `select_lag`, `simulate_curve`, `weeks_to`, `asymmetry_verdict`, `LongRun`.
- Produces: `gold_gas_features` (Spark SQL with `LAG` windows partitioned by `duoarea`, the same columns as `ecm_frame`), `gold_gas_curves(duoarea STRING, direction STRING, week INT, share DOUBLE)` with direction in `rise` / `fall`, the Python variables `L: int`, `VERDICT: Verdict`, and a registered model `gas_passthrough`.

- [ ] **Step 1: History chart** of US retail vs wholesale and the spread, with plain annotations of the 2008 and 2022 spikes.
- [ ] **Step 2: Lag choice.** `L = select_lag(<NUS rows before 2010-01-01>)`, printed with the BIC table.
- [ ] **Step 3: Fit per area.** The long run (alpha, phi) per area comes from `ecm_frame` on that area's full sample. Build `gold_gas_features` in Spark SQL from `gold_gas_weekly` and the per-area long run (joined as a small table). Fit `pyspark.ml.regression.LinearRegression(solver="normal", fitIntercept=False)` per area, with `const` as a column. Wrap the Spark fit in try/except like `ctgov_lakehouse.py` lines 730-736, and fall back to `passthrough.ols` on the pandas frame. Always also run `passthrough.ols`, and assert the coefficients agree to a relative 1e-6 when Spark ran. Print `engine`.
- [ ] **Step 4: Curves and the verdict.** For each area, simulate a +0.10 and a -0.10 shock over 26 weeks; land `gold_gas_curves`. Plot the US rise vs fall curves and small multiples for the 9 areas. Add tiles for weeks to 50% / 90% each way (`"not reached"` for None) and the long-run pass-through in cents (`phi * 10`). Refit NUS before and after 2010-01-01 with the same L for `half_gap`. Show `VERDICT` as a sentence that leads the section, and include the failure wording if it fails.
- [ ] **Step 5: MLflow.** Use the experiment `/Users/<me>/consumer_goods_passthrough` (local: file store, as in ctgov lines 800-808). Log a parent run with L, the engine, the verdict fields and the curves chart, and one child run per area with its coefficients CSV, n and R-squared. Log the US-average model as an `mlflow.pyfunc.PythonModel` that holds `coef`, `L` and `phi`. Its `predict` takes a frame with `shock` and `horizon` and returns the curve. Register it on Databricks only, with `mlflow.set_registry_uri("databricks-uc")` and `registered_model_name=N("gas_passthrough")`, inside try/except, printing what happened.
- [ ] **Step 6: Smoke-run the whole notebook so far.** Expected: all cells OK; the PNG of the US curves shows both curves rising toward 1; the console prints L, the engine and the verdict.
- [ ] **Step 7: Commit** - "Notebook: rockets-and-feathers model, curves and verdict".

### Task 5: Notebook - farm to shelf

**Files:**
- Modify: `notebooks/databricks/consumer_goods_lakehouse.py` (section 7)

**Interfaces:**
- Consumes: `gold_farm_shelf`; `passthrough.best_lag_corr`.

- [ ] **Step 1: Filter pairs** to USDA series with >= 48 points; print the dropped ones (expect tomatoes).
- [ ] **Step 2: Indexed paths** (2021-01 = 100) farm vs retail, small multiples per pair, subtitle "about 65 months per pair: descriptive, not causal".
- [ ] **Step 3: Best-lag table**: pair, k, r, n.
- [ ] **Step 4: Eggs**: farm share of the retail price over time, annotating the 2022-2025 avian-flu spikes.
- [ ] **Step 5: Smoke-run; commit** - "Notebook: farm-to-shelf panel".

### Task 6: Unity Catalog function, closing section, ship

**Files:**
- Modify: `notebooks/databricks/consumer_goods_lakehouse.py` (sections 8-9)
- Modify: `README.md` (one line linking the notebook under the existing notebook mention)

- [ ] **Step 1: UC function and view** (Delta mode only; locally print "skipped: needs Unity Catalog"):

```sql
CREATE OR REPLACE FUNCTION {catalog}.{schema}.passthrough_weeks(p_region STRING, p_direction STRING, p_share DOUBLE)
RETURNS INT
COMMENT 'Weeks until a wholesale gasoline move is this share passed through at the pump'
RETURN SELECT MIN(week) FROM {catalog}.{schema}.gold_gas_curves c
       WHERE c.duoarea = p_region AND c.direction = p_direction AND c.share >= p_share
```

Also create a view `v_gas_dashboard` (area name, date, retail, wholesale, spread) and demo `SELECT passthrough_weeks('NUS', 'fall', 0.9)`.
- [ ] **Step 2: Closing section** "What the data does and doesn't say": the verdict, the long-run pass-through, the CPI/PPI and pink-sheet limits, the farm-panel caveat, and the ERS price-spread extension.
- [ ] **Step 3: Full smoke run** with PNGs; look at every PNG by eye. Then `C:\ProgramData\anaconda3\python.exe -m pytest tests -v`. Expected: all pass.
- [ ] **Step 4: Commit.** Then **ask the user before pushing** (public repo). After the push, update the Databricks Git folder (`databricks repos update` for `/Repos/zander.s.luke@gmail.com/consumer-goods-price-pipeline`, with `MSYS_NO_PATHCONV=1` in Git Bash) and tell the user to Run all on Serverless.
