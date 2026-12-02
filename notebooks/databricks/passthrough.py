"""Numeric core of the gasoline pass-through analysis (pandas and numpy only).

Model: asymmetric error-correction ("rockets and feathers", Borenstein,
Cameron and Gilbert 1997). The weekly retail change is regressed on lagged
wholesale increases and decreases, lagged retail increases and decreases, the
lagged error-correction term from the levels regression retail = alpha +
phi * wholesale, and a constant.

Usage:
    wholesale = weekly_wholesale(spot, retail["date"])
    df = pd.DataFrame({"retail": retail["price"], "wholesale": wholesale})
    L = select_lag(df)
    X, y, long_run = ecm_frame(df, L)
    fit = ols(X, y)
    rise = simulate_curve(fit.coef, L, long_run.phi, +0.10)
    fall = simulate_curve(fit.coef, L, long_run.phi, -0.10)
"""
from dataclasses import dataclass

import numpy as np
import pandas as pd


@dataclass(frozen=True)
class LongRun:
    alpha: float
    phi: float


@dataclass(frozen=True)
class OlsFit:
    coef: dict
    se: dict
    rss: float
    n: int
    k: int


@dataclass(frozen=True)
class Verdict:
    passed: bool
    n_faster: int
    n_areas: int
    halves_same_sign: bool


def weekly_wholesale(spot: pd.DataFrame, retail_dates: pd.Series) -> pd.Series:
    """Mean spot price over the 7 days before each retail survey date (d-7 .. d-1)."""
    s = spot.assign(date=pd.to_datetime(spot["date"])).groupby("date")["price"].mean().sort_index()
    out = []
    for d in pd.to_datetime(retail_dates):
        window = s.loc[d - pd.Timedelta(days=7): d - pd.Timedelta(days=1)]
        out.append(window.mean() if len(window) else np.nan)
    return pd.Series(out, index=retail_dates.index, dtype=float)


def ecm_frame(df: pd.DataFrame, lags: int, long_run: LongRun | None = None):
    """Build (X, y, long_run) for the asymmetric ECM; df has retail and wholesale, sorted by date."""
    if long_run is None:
        d = df[["retail", "wholesale"]].dropna()
        phi, alpha = np.polyfit(d["wholesale"], d["retail"], 1)
        long_run = LongRun(float(alpha), float(phi))
    dw = df["wholesale"].diff()
    dr = df["retail"].diff()
    cols = {}
    for k in range(lags + 1):
        cols[f"dw_pos_{k}"] = dw.shift(k).clip(lower=0)
    for k in range(lags + 1):
        cols[f"dw_neg_{k}"] = dw.shift(k).clip(upper=0)
    for j in range(1, lags + 1):
        cols[f"dr_pos_{j}"] = dr.shift(j).clip(lower=0)
    for j in range(1, lags + 1):
        cols[f"dr_neg_{j}"] = dr.shift(j).clip(upper=0)
    cols["ect_1"] = (df["retail"] - long_run.alpha - long_run.phi * df["wholesale"]).shift(1)
    X = pd.DataFrame(cols, index=df.index)
    X["const"] = 1.0
    ok = X.notna().all(axis=1) & dr.notna()
    return X[ok], dr[ok], long_run


def ols(X: pd.DataFrame, y: pd.Series) -> OlsFit:
    a = X.to_numpy(float)
    b = y.to_numpy(float)
    beta = np.linalg.lstsq(a, b, rcond=None)[0]
    resid = b - a @ beta
    rss = float(resid @ resid)
    n, k = a.shape
    sigma2 = rss / (n - k)
    cov = sigma2 * np.linalg.pinv(a.T @ a)
    se = np.sqrt(np.diag(cov))
    return OlsFit(
        coef=dict(zip(X.columns, map(float, beta))),
        se=dict(zip(X.columns, map(float, se))),
        rss=rss, n=n, k=k,
    )


def hc1_cov(X: pd.DataFrame, y: pd.Series, fit: OlsFit) -> np.ndarray:
    """Heteroskedasticity-robust (HC1) covariance of the OLS coefficients, in the column order of X.

    n / (n - k) * (X'X)^-1 X' diag(e^2) X (X'X)^-1, with e the residuals of fit.
    """
    a = X.to_numpy(float)
    e = y.to_numpy(float) - a @ np.array([fit.coef[c] for c in X.columns])
    n, k = a.shape
    inv = np.linalg.pinv(a.T @ a)
    return n / (n - k) * inv @ ((a.T * e ** 2) @ a) @ inv


def bic(fit: OlsFit) -> float:
    return fit.n * np.log(fit.rss / fit.n) + fit.k * np.log(fit.n)


def select_lag(df: pd.DataFrame, max_lag: int = 8) -> int:
    """Lowest-BIC lag in 1..max_lag, all fits on the same rows (first max_lag + 1 dropped)."""
    common = ecm_frame(df, max_lag)[0].index
    best, best_bic = 1, np.inf
    for L in range(1, max_lag + 1):
        X, y, _ = ecm_frame(df, L)
        X, y = X.loc[common], y.loc[common]
        b = bic(ols(X, y))
        if b < best_bic:
            best, best_bic = L, b
    return best


def simulate_curve(coef: dict, lags: int, phi: float, shock: float, horizon: int = 26) -> np.ndarray:
    """Share of the long-run move passed through by each week after a permanent wholesale step.

    Works in deviations from equilibrium, so the constant is ignored. Positive for
    both rises and falls.
    """
    off = lags + 2
    W = np.zeros(horizon + off)
    R = np.zeros(horizon + off)
    W[off:] = shock
    for t in range(off, horizon + off):
        d = 0.0
        for k in range(lags + 1):
            x = W[t - k] - W[t - k - 1]
            d += coef[f"dw_pos_{k}"] * max(x, 0.0) + coef[f"dw_neg_{k}"] * min(x, 0.0)
        for j in range(1, lags + 1):
            x = R[t - j] - R[t - j - 1]
            d += coef[f"dr_pos_{j}"] * max(x, 0.0) + coef[f"dr_neg_{j}"] * min(x, 0.0)
        d += coef["ect_1"] * (R[t - 1] - phi * W[t - 1])
        R[t] = R[t - 1] + d
    return R[off:] / (phi * shock)


def weeks_to(curve: np.ndarray, level: float):
    idx = np.flatnonzero(np.asarray(curve) >= level)
    return int(idx[0]) if len(idx) else None


def asymmetry_verdict(area_gap: dict, half_gap: tuple, need: int = 7) -> Verdict:
    """Rise minus fall gap at week 2: passes if enough areas are faster and both halves agree."""
    n_faster = sum(1 for g in area_gap.values() if g > 0)
    same = (half_gap[0] > 0 and half_gap[1] > 0) or (half_gap[0] < 0 and half_gap[1] < 0)
    return Verdict(n_faster >= need and same, n_faster, len(area_gap), same)


def best_lag_corr(farm: pd.Series, retail: pd.Series, max_lag: int = 6):
    """Best k in 0..max_lag correlating diff(log farm) at t-k with diff(log retail) at t."""
    idx = pd.date_range(min(farm.index.min(), retail.index.min()),
                        max(farm.index.max(), retail.index.max()), freq="MS")
    f = np.log(farm.reindex(idx)).diff()
    r = np.log(retail.reindex(idx)).diff()
    best = None
    for k in range(max_lag + 1):
        pair = pd.concat([f.shift(k), r], axis=1).dropna()
        if len(pair) < 3:
            continue
        c = float(pair.iloc[:, 0].corr(pair.iloc[:, 1]))
        if best is None or c > best[1]:
            best = (k, c, len(pair))
    return best
