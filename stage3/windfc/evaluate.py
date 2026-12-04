"""기준선과 LightGBM을 월별 fold로 평가한다. 0단계 baseline/baselines_3h.py와 train/train_lgbm_3h.py를 합친 것.

기준선
- persistence : 발표 시점(D-1 12 UTC) 직전 구간(D-1 09-12 UTC) 출력이 D일 내내 유지된다고 봄
- climatology : 학습 구간의 구간(시각)별 평균 출력
- gfs_curve   : GFS 100m 풍속(구간 시작·끝 평균) → 출력 경험곡선 (0.5 m/s 구간 중앙값)
- gfs_curve_dir: 위 곡선을 GFS 100m 풍향 30° 구간별로 따로 만든 것 (표본이 적은 풍향은 gfs_curve로 대체)

검증
- expanding: 그 달 이전 전체로 학습 → 그 달 예측 (4~12월 평가)  ← 주 평가
- lomo     : 그 달만 빼고 학습 → 그 달 예측 (1~12월, 참고용, 미래 달로 학습하므로 낙관적)
학습에는 valid & 정상 구간만 쓰고, 평가는 모든 방법의 예측이 있는 valid 구간에서 같은 표본으로 한다.

출력: <out>/baseline/{metrics,preds}_3h.csv (기준선만), <out>/lgbm/{metrics,preds}_3h.csv (기준선 + LightGBM)
기준선 예측은 설비용량을 쓰지 않아 0단계와 바이트 단위로 같다. 지표와 LightGBM 결과는 설비용량을
3,619 → 3,600으로 바꾼 windfc 0.2.0부터 0단계와 다르고, 0.2.0의 기준 결과와 비교한다.
"""
from pathlib import Path

import numpy as np
import pandas as pd

from . import model, table
from .common import BLOCK_H, CAP_KW

BIN = 0.5           # 풍속 구간 폭 (m/s)
N_SECTOR = 12       # 풍향 30° 구간
MIN_SECTOR_ROWS = 30
PRICE = [(0.06, 4), (0.08, 3)]  # 오차율 이하 → 원/kWh (예측제도 방식, 실제는 1시간 단위라 근사)
BASE_METHODS = ["persistence", "climatology", "gfs_curve", "gfs_curve_dir"]


def load(path: Path) -> pd.DataFrame:
    t = table.read(path)
    t["month"] = t.date.dt.month
    t["ws"] = t[["gfs_s_wind_speed_100m", "gfs_e_wind_speed_100m"]].mean(axis=1)  # 한쪽이 비면 다른 쪽
    s = t[["gfs_s_wind_direction_100m_sin", "gfs_e_wind_direction_100m_sin"]].mean(axis=1)
    c = t[["gfs_s_wind_direction_100m_cos", "gfs_e_wind_direction_100m_cos"]].mean(axis=1)
    deg = np.degrees(np.arctan2(s, c)) % 360
    t["sector"] = ((deg + 15) // 30 % N_SECTOR).astype("Int64")  # 0 = 345~15° (EDA 15번과 같은 구간)
    # 발표 시점 직전 구간 = 전날 block 3 (09-12 UTC)
    prev = t[t.block == 3].set_index("date").target
    t["persistence"] = (t.date - pd.Timedelta(days=1)).map(prev)
    return t


def fit_curve(ws: np.ndarray, y: np.ndarray):
    """풍속 구간별 중앙값을 선형으로 이은 곡선. 학습 범위 밖은 끝값 유지."""
    b = np.round(ws / BIN)
    med = pd.Series(y).groupby(b).median()
    x, v = med.index.to_numpy() * BIN, med.to_numpy()
    return lambda w: np.interp(w, x, v)


def baseline_predict(train: pd.DataFrame, test: pd.DataFrame) -> pd.DataFrame:
    out = pd.DataFrame(index=test.index)
    out["climatology"] = test.block.map(train.groupby("block").target.mean())

    base = fit_curve(train.ws.to_numpy(), train.target.to_numpy())
    out["gfs_curve"] = base(test.ws.to_numpy())

    pred = out.gfs_curve.to_numpy().copy()
    for s, g in train.groupby("sector"):
        m = test.sector.eq(s).fillna(False).to_numpy(dtype=bool)
        if len(g) >= MIN_SECTOR_ROWS and m.any():
            pred[m] = fit_curve(g.ws.to_numpy(), g.target.to_numpy())(test.ws.to_numpy()[m])
    out["gfs_curve_dir"] = pred
    out["persistence"] = test.persistence
    return out[BASE_METHODS]


def metrics(d: pd.DataFrame, pred: pd.Series) -> dict:
    err = ((pred - d.target) / CAP_KW).abs()
    cf10 = d.target >= 0.1 * CAP_KW  # 이용률 10% 미만 구간은 제도상 평가 제외
    e10 = err[cf10]
    price = np.select([e10 <= p for p, _ in PRICE], [w for _, w in PRICE], 0)
    return {
        "NMAE%_all": err.mean() * 100,
        "NMAE%_normal": err[~d.abnormal].mean() * 100,
        "NMAE%_cf10": e10.mean() * 100,
        "hit6%": (e10 <= 0.06).mean() * 100,
        "hit8%": (e10 <= 0.08).mean() * 100,
        "settle_krw": (d.target[cf10] * BLOCK_H * price).sum(),  # 구간 발전량(kWh) × 단가
    }


def run(t: pd.DataFrame, scheme: str, with_lgbm: bool) -> tuple[pd.DataFrame, pd.Series | None]:
    """월별 fold마다 기준선(과 LightGBM)을 같은 학습 구간으로 학습·예측"""
    feats = model.feature_cols(t)
    ok = model.trainable(t)
    test_months = range(4, 13) if scheme == "expanding" else range(1, 13)
    parts, imp = [], None
    for mo in test_months:
        tr = t[ok & ((t.month < mo) if scheme == "expanding" else (t.month != mo))]
        te = t[t.month == mo]
        p = baseline_predict(tr[tr.ws.notna()], te)  # 기준선 곡선은 풍속이 있는 행으로만 학습
        if with_lgbm:
            mdl = model.fit(tr[feats], tr.target)
            p["lgbm"] = model.predict_kw(mdl, te)
            if scheme == "expanding" and mo == max(test_months):
                imp = pd.Series(mdl.feature_importance(importance_type="gain"), index=feats)
        parts.append(p)
    return pd.concat(parts), imp


def evaluate(t: pd.DataFrame, with_lgbm: bool):
    methods = [*BASE_METHODS, *(["lgbm"] if with_lgbm else [])]
    rows, preds, monthly, imp = [], [], None, None
    for scheme in ["expanding", "lomo"]:
        p, imp_s = run(t, scheme, with_lgbm)
        d = t.loc[p.index].join(p.add_prefix("p_"))
        ev = d[d.valid & d[[f"p_{m}" for m in methods]].notna().all(axis=1)]  # 모든 방법이 같은 표본
        for m in methods:
            rows.append({"scheme": scheme, "method": m, "n": len(ev), **metrics(ev, ev[f"p_{m}"])})
        preds.append(d.assign(scheme=scheme))
        if scheme == "expanding":
            imp = imp_s
            monthly = pd.DataFrame({m: ev.groupby("month").apply(
                lambda g, m=m: ((g[f"p_{m}"] - g.target) / CAP_KW).abs().mean() * 100) for m in methods})
            monthly.insert(0, "n", ev.groupby("month").size())
    keep = ["scheme", "t", "month", "block", "target", "valid", "abnormal", *[f"p_{m}" for m in methods]]
    return pd.DataFrame(rows), pd.concat(preds)[keep], monthly, imp


def main(table_csv: Path, out_dir: Path) -> None:
    t = load(table_csv)
    for name, with_lgbm in [("baseline", False), ("lgbm", True)]:
        res, pr, monthly, imp = evaluate(t, with_lgbm)
        d = out_dir / name
        d.mkdir(parents=True, exist_ok=True)
        res.round(2).to_csv(d / "metrics_3h.csv", index=False)
        pr.round({c: 2 for c in pr.select_dtypes("float").columns}).to_csv(d / "preds_3h.csv", index=False)

        print(f"\n========== {name} (3시간 구간, NMAE = 설비용량 대비 %) ==========")
        print(res.round(2).to_string(index=False))
        print("\nexpanding 월별 NMAE%_all")
        print(monthly.round(2).to_string())
        if imp is not None:
            print("\n피처 중요도 (gain 비율 %, expanding 마지막 fold = 1~11월 학습)")
            print((imp / imp.sum() * 100).sort_values(ascending=False).round(1).to_string())
        print(f"저장 → {d / 'metrics_3h.csv'}, {d / 'preds_3h.csv'}")
