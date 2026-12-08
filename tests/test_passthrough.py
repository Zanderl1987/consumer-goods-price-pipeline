import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "notebooks" / "databricks"))

import numpy as np
import pandas as pd

from passthrough import (
    LongRun,
    Verdict,
    asymmetry_verdict,
    best_lag_corr,
    bic,
    ecm_frame,
    hc1_cov,
    ols,
    select_lag,
    simulate_curve,
    weekly_wholesale,
)


def _synthetic(coef, lags, phi=1.0, alpha=0.5, n=1500, seed=0, noise=0.01, step=0.2):
    rng = np.random.default_rng(seed)
    w = 2.0 + np.cumsum(rng.normal(0, step, n + lags + 2))
    r = np.zeros_like(w)
    r[: lags + 1] = alpha + phi * w[: lags + 1]
    for t in range(lags + 1, len(w)):
        dw = [w[t - k] - w[t - k - 1] for k in range(lags + 1)]
        dr = [r[t - j] - r[t - j - 1] for j in range(1, lags + 1)]
        d = coef.get("const", 0.0) + rng.normal(0, noise)
        d += sum(coef.get(f"dw_pos_{k}", 0.0) * max(x, 0) + coef.get(f"dw_neg_{k}", 0.0) * min(x, 0)
                 for k, x in enumerate(dw))
        d += sum(coef.get(f"dr_pos_{j}", 0.0) * max(x, 0) + coef.get(f"dr_neg_{j}", 0.0) * min(x, 0)
                 for j, x in enumerate(dr, start=1))
        d += coef["ect_1"] * (r[t - 1] - alpha - phi * w[t - 1])
        r[t] = r[t - 1] + d
    return pd.DataFrame({"retail": r, "wholesale": w})


def _symmetric_coef(lags):
    c = {"ect_1": -0.2}
    for k in range(lags + 1):
        c[f"dw_pos_{k}"] = c[f"dw_neg_{k}"] = 0.1
    for j in range(1, lags + 1):
        c[f"dr_pos_{j}"] = c[f"dr_neg_{j}"] = 0.05
    return c


def test_weekly_wholesale_uses_the_seven_days_before_the_survey():
    spot = pd.DataFrame({"date": pd.date_range("2024-01-01", "2024-01-14"), "price": range(1, 15)})
    out = weekly_wholesale(spot, pd.Series(pd.to_datetime(["2024-01-08", "2024-01-15"])))
    assert out.tolist() == [4.0, 11.0]


def test_weekly_wholesale_is_nan_when_no_prices():
    spot = pd.DataFrame({"date": pd.to_datetime(["2024-01-01"]), "price": [2.0]})
    assert weekly_wholesale(spot, pd.Series(pd.to_datetime(["2024-03-04"]))).isna().all()


def test_weekly_wholesale_keeps_the_retail_index():
    spot = pd.DataFrame({"date": pd.date_range("2024-01-01", "2024-01-14"), "price": range(1, 15)})
    dates = pd.Series(pd.to_datetime(["2024-01-08", "2024-01-15"]), index=[10, 20])
    assert weekly_wholesale(spot, dates).index.tolist() == [10, 20]


def test_ols_matches_polyfit():
    rng = np.random.default_rng(1)
    x = rng.normal(size=200)
    y = 3 + 2 * x + rng.normal(0, 0.1, 200)
    fit = ols(pd.DataFrame({"x": x, "const": 1.0}), pd.Series(y))
    slope, intercept = np.polyfit(x, y, 1)
    assert abs(fit.coef["x"] - slope) < 1e-9
    assert abs(fit.coef["const"] - intercept) < 1e-9
    assert fit.n == 200 and fit.k == 2
    assert fit.se["x"] > 0
    assert abs(bic(fit) - (200 * np.log(fit.rss / 200) + 2 * np.log(200))) < 1e-9


def test_ecm_frame_columns_and_signs():
    df = _synthetic(_symmetric_coef(2), 2, n=200)
    X, y, lr = ecm_frame(df, 2)
    expected = (
        [f"dw_pos_{k}" for k in range(3)] + [f"dw_neg_{k}" for k in range(3)]
        + ["dr_pos_1", "dr_pos_2", "dr_neg_1", "dr_neg_2", "ect_1", "const"]
    )
    assert list(X.columns) == expected
    assert (X[[f"dw_pos_{k}" for k in range(3)]] >= 0).all().all()
    assert (X[[f"dw_neg_{k}" for k in range(3)]] <= 0).all().all()
    assert len(X) == len(y) == 200 + 2 + 2 - 3
    assert isinstance(lr, LongRun)
    X2, _, lr2 = ecm_frame(df, 2, long_run=LongRun(0.0, 0.0))
    assert lr2 == LongRun(0.0, 0.0)
    assert np.allclose(X2["ect_1"], df["retail"].shift(1).loc[X2.index])


def test_select_lag_recovers_planted_lag():
    coef = {"ect_1": -0.2, "dw_pos_3": 0.4, "dw_neg_3": 0.4, "dr_pos_3": 0.3, "dr_neg_3": 0.3,
            "dw_pos_0": 0.1, "dw_neg_0": 0.1}
    df = _synthetic(coef, 3, n=1500, seed=0)
    assert select_lag(df) == 3


def test_symmetric_model_curves_match():
    coef = _symmetric_coef(3)
    rise = simulate_curve(coef, 3, 1.0, 0.1)
    fall = simulate_curve(coef, 3, 1.0, -0.1)
    assert np.allclose(rise, fall, atol=1e-12, rtol=0)


def test_curve_converges_to_one():
    curve = simulate_curve(_symmetric_coef(2), 2, 0.9, 0.1, horizon=60)
    assert abs(curve[-1] - 1.0) < 1e-3


def test_planted_rockets_and_feathers():
    coef = {"ect_1": -0.15, "dw_pos_0": 0.5, "dw_neg_0": 0.1, "dw_pos_1": 0.3, "dw_neg_1": 0.05}
    df = _synthetic(coef, 1, n=1500, seed=3, noise=0.01)
    L = 1
    X, y, lr = ecm_frame(df, L)
    fit = ols(X, y)
    rise = simulate_curve(fit.coef, L, lr.phi, 0.1)
    fall = simulate_curve(fit.coef, L, lr.phi, -0.1)
    assert rise[2] > fall[2]
    assert rise[2] - fall[2] > 0.05


def test_weeks_to_none_when_never_reached():
    from passthrough import weeks_to

    coef = {"ect_1": 0.0, "dw_pos_0": 0.0, "dw_neg_0": 0.0}
    curve = simulate_curve(coef, 0, 1.0, 0.1)
    assert weeks_to(curve, 0.9) is None
    assert weeks_to(np.array([0.1, 0.5, 0.9, 1.0]), 0.5) == 1


def test_verdict_rule():
    v = asymmetry_verdict({f"a{i}": (0.1 if i < 7 else -0.1) for i in range(9)}, (0.05, 0.02))
    assert v == Verdict(True, 7, 9, True)
    assert not asymmetry_verdict({f"a{i}": (0.1 if i < 6 else -0.1) for i in range(9)}, (0.05, 0.02)).passed
    assert not asymmetry_verdict({f"a{i}": 0.1 for i in range(9)}, (0.05, -0.02)).passed


def _monthly(values, start="2015-01-01"):
    return pd.Series(values, index=pd.date_range(start, periods=len(values), freq="MS"))


def test_best_lag_corr_finds_planted_lag():
    rng = np.random.default_rng(5)
    shocks = rng.normal(0, 0.05, 120)
    farm = _monthly(100 * np.exp(np.cumsum(shocks)))
    lagged = np.concatenate([[0, 0], shocks[:-2]]) + rng.normal(0, 0.01, 120)
    retail = _monthly(100 * np.exp(np.cumsum(lagged)))
    k, r, n = best_lag_corr(farm, retail)
    assert k == 2
    assert r > 0.9
    assert n > 100


def test_best_lag_corr_skips_gap_months():
    rng = np.random.default_rng(6)
    farm = _monthly(100 * np.exp(np.cumsum(rng.normal(0, 0.05, 60))))
    retail = _monthly(100 * np.exp(np.cumsum(rng.normal(0, 0.05, 60))))
    _, _, n_full = best_lag_corr(farm, retail, max_lag=0)
    _, _, n_gap = best_lag_corr(farm, retail.drop(retail.index[30]), max_lag=0)
    assert n_full - n_gap == 2


def test_select_lag_fits_every_lag_on_the_same_rows(monkeypatch):
    import passthrough

    ns = []
    real = passthrough.ols

    def spy(X, y):
        fit = real(X, y)
        ns.append(fit.n)
        return fit

    monkeypatch.setattr(passthrough, "ols", spy)
    df = _synthetic(_symmetric_coef(2), 2, n=300)
    select_lag(df, max_lag=5)
    assert len(ns) == 5 and len(set(ns)) == 1


def test_hc1_cov_matches_hand_computed_example():
    X = pd.DataFrame({"const": [1.0, 1.0, 1.0, 1.0], "g": [0.0, 0.0, 1.0, 1.0]})
    y = pd.Series([1.0, 3.0, 2.0, 6.0])
    fit = ols(X, y)
    # beta = (2, 2), residuals (-1, 1, -2, 2), (X'X)^-1 = [[.5, -.5], [-.5, 1]],
    # X' diag(e^2) X = [[10, 8], [8, 8]], n / (n - k) = 2
    assert np.allclose(hc1_cov(X, y, fit), [[1.0, -1.0], [-1.0, 5.0]], atol=1e-12, rtol=0)
    assert np.allclose(fit.rss / (fit.n - fit.k) * np.linalg.inv(X.T @ X), [[2.5, -2.5], [-2.5, 5.0]])


def test_hc1_cov_follows_the_column_order_of_X():
    X = pd.DataFrame({"g": [0.0, 0.0, 1.0, 1.0], "const": [1.0, 1.0, 1.0, 1.0]})
    y = pd.Series([1.0, 3.0, 2.0, 6.0])
    assert np.allclose(hc1_cov(X, y, ols(X, y)), [[5.0, -1.0], [-1.0, 1.0]], atol=1e-12, rtol=0)
