"""3시간 학습 테이블로 LightGBM을 학습하고 기준선과 같은 표본에서 비교한다 (0단계 마지막 작업). 단독 실행 파일.

- 입력: GFS 구간 시작·끝 피처 18개 + 구간 번호(block). 월 피처는 넣지 않음(1년치라 학습에 없던 달을 예측하게 됨)
- 타깃: 3시간 평균 출력 / 설비용량. 목적함수 L1 (평가 지표 NMAE와 같은 MAE)
- 모델: lgbm 1종 (하이퍼파라미터는 고정, 평가 구간을 보고 고르지 않음)
  - 단조 제약은 LightGBM이 L1 목적함수에서 지원하지 않아 뺐음
- 기준선·검증·지표는 baseline/baselines_3h.py와 같은 정의 (아래 "기준선·지표" 부분은 그 파일과 동일하게 유지할 것)
  - expanding: 그 달 이전 전체로 학습 → 그 달 예측 (4~12월, 주 평가)
  - lomo     : 그 달만 빼고 학습 (1~12월, 참고용, 미래 달로 학습하므로 낙관적)
"""
from pathlib import Path

import lightgbm as lgb
import numpy as np
import pandas as pd

TABLE_CSV = Path("archive/table_3h.csv")
OUT_DIR = Path("reports/lgbm")

CAP_KW = 3619.0     # 설비용량 고정값 (관측 최대). 명판 용량을 확인하면 교체
BLOCK_H = 3
BIN = 0.5           # 풍속 구간 폭 (m/s)
N_SECTOR = 12       # 풍향 30° 구간
MIN_SECTOR_ROWS = 30
PRICE = [(0.06, 4), (0.08, 3)]  # 오차율 이하 → 원/kWh (예측제도 방식, 실제는 1시간 단위라 근사)
BASE_METHODS = ["persistence", "climatology", "gfs_curve", "gfs_curve_dir"]
TARGET_NMAE = 18.81  # 0단계 완료 기준: expanding GFS+풍향 경험곡선 NMAE%_all

# LightGBM 자체 인터페이스(lgb.train) 사용 → scikit-learn 설치 불필요
# 재현성: 스레드 수가 바뀌면 결과가 미세하게 달라질 수 있어 고정 (컨테이너는 CPU 수가 다름)
PARAMS = dict(objective="l1", learning_rate=0.03, num_leaves=15, min_data_in_leaf=20,
              bagging_fraction=0.8, bagging_freq=1, feature_fraction=0.8, seed=0, verbose=-1,
              deterministic=True, force_row_wise=True, num_threads=4)
N_ROUNDS = 300  # 트리 수
MODELS = ["lgbm"]


# ==================== 기준선·지표 (baselines_3h.py와 동일) ====================

def load(path: Path) -> pd.DataFrame:
    t = pd.read_csv(path, parse_dates=["t", "date", "gfs_init_time"])
    t["month"] = t.date.dt.month
    t["ws"] = t[["gfs_s_wind_speed_100m", "gfs_e_wind_speed_100m"]].mean(axis=1)  # 한쪽이 비면 다른 쪽
    s = t[["gfs_s_wind_direction_100m_sin", "gfs_e_wind_direction_100m_sin"]].mean(axis=1)
    c = t[["gfs_s_wind_direction_100m_cos", "gfs_e_wind_direction_100m_cos"]].mean(axis=1)
    deg = np.degrees(np.arctan2(s, c)) % 360
    t["sector"] = ((deg + 15) // 30 % N_SECTOR).astype("Int64")  # 0 = 345~15°
    prev = t[t.block == 3].set_index("date").target  # 발표 시점 직전 구간 = 전날 09-12 UTC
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


# ==================== LightGBM ====================

def feature_cols(t: pd.DataFrame) -> list[str]:
    return [c for c in t.columns if c.startswith(("gfs_s_", "gfs_e_"))] + ["block"]


def fit_model(X: pd.DataFrame, y: pd.Series) -> lgb.Booster:
    return lgb.train(PARAMS, lgb.Dataset(X, label=y), num_boost_round=N_ROUNDS)


def run(t: pd.DataFrame, scheme: str) -> tuple[pd.DataFrame, pd.Series, pd.Series | None]:
    """월별 fold마다 기준선과 LightGBM을 같은 학습 구간으로 학습·예측"""
    feats = feature_cols(t)
    trainable = t.valid & ~t.abnormal
    test_months = range(4, 13) if scheme == "expanding" else range(1, 13)
    parts, n_train, imp = [], {}, None
    for mo in test_months:
        tr = t[trainable & ((t.month < mo) if scheme == "expanding" else (t.month != mo))]
        te = t[t.month == mo]
        p = baseline_predict(tr[tr.ws.notna()], te)  # 기준선 곡선은 풍속이 있는 행으로만 학습
        for name in MODELS:
            mdl = fit_model(tr[feats], tr.target / CAP_KW)
            p[name] = mdl.predict(te[feats]).clip(0, 1) * CAP_KW  # 출력은 0~설비용량
            if scheme == "expanding" and mo == max(test_months) and name == "lgbm":
                imp = pd.Series(mdl.feature_importance(importance_type="gain"), index=feats)
        parts.append(p)
        n_train[mo] = len(tr)
    return pd.concat(parts), pd.Series(n_train, name="n_train"), imp


def main() -> None:
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    t = load(TABLE_CSV)
    methods = [*BASE_METHODS, *MODELS]
    rows, preds = [], []
    for scheme in ["expanding", "lomo"]:
        p, n_train, imp_s = run(t, scheme)
        d = t.loc[p.index].join(p.add_prefix("p_"))
        ev = d[d.valid & d[[f"p_{m}" for m in methods]].notna().all(axis=1)]  # 모든 방법이 같은 표본
        for m in methods:
            rows.append({"scheme": scheme, "method": m, "n": len(ev), **metrics(ev, ev[f"p_{m}"])})
        preds.append(d.assign(scheme=scheme))
        if scheme == "expanding":
            imp = imp_s
            show = ["persistence", "gfs_curve_dir", *MODELS]
            monthly = pd.DataFrame({m: ev.groupby("month").apply(
                lambda g, m=m: ((g[f"p_{m}"] - g.target) / CAP_KW).abs().mean() * 100) for m in show})
            monthly.insert(0, "n_test", ev.groupby("month").size())
            monthly.insert(0, "n_train", n_train)

    res = pd.DataFrame(rows)
    res.round(2).to_csv(OUT_DIR / "metrics_3h.csv", index=False)
    keep = ["scheme", "t", "month", "block", "target", "valid", "abnormal", *[f"p_{m}" for m in methods]]
    pr = pd.concat(preds)[keep]
    pr.round({c: 2 for c in pr.select_dtypes("float").columns}).to_csv(OUT_DIR / "preds_3h.csv", index=False)

    print("========== LightGBM vs 기준선 (3시간 구간, NMAE = 설비용량 대비 %) ==========")
    print(res.round(2).to_string(index=False))
    print("※ 표본·지표 정의는 baselines_3h.py와 같음. expanding = 주 평가, lomo = 참고.")
    print("\n========== expanding: 월별 NMAE%_all ==========")
    print(monthly.round(2).to_string())
    print("\n========== 피처 중요도 (lgbm, gain 비율 %, expanding 마지막 fold = 1~11월 학습) ==========")
    print((imp / imp.sum() * 100).sort_values(ascending=False).round(1).to_string())

    exp = res[res.scheme == "expanding"].set_index("method")["NMAE%_all"]
    print(f"\n0단계 완료 기준: expanding NMAE%_all < {TARGET_NMAE}")
    for m in MODELS:
        print(f"  {m:10s} {exp[m]:.2f}  → {'통과' if exp[m] < TARGET_NMAE else '미달'} "
              f"(기준선 대비 {exp[m] - exp['gfs_curve_dir']:+.2f}%p)")
    print(f"저장 → {OUT_DIR / 'metrics_3h.csv'}, {OUT_DIR / 'preds_3h.csv'}")


if __name__ == "__main__":
    main()