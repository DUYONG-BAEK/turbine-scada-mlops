"""3시간 학습 테이블로 기준선을 다시 계산한다. LightGBM이 이겨야 할 숫자를 정하는 단계.

기준선
- persistence : 발표 시점(D-1 12 UTC) 직전 구간(D-1 09-12 UTC) 출력이 D일 내내 유지된다고 봄
- climatology : 학습 구간의 구간(시각)별 평균 출력
- gfs_curve   : GFS 100m 풍속(구간 시작·끝 평균) → 출력 경험곡선 (0.5 m/s 구간 중앙값)
- gfs_curve_dir: 위 곡선을 GFS 100m 풍향 30° 구간별로 따로 만든 것 (표본이 적은 풍향은 gfs_curve로 대체)

검증
- expanding: 그 달 이전 전체로 학습 → 그 달 예측 (4~12월 평가)  ← 주 평가
- lomo     : 그 달만 빼고 학습 → 그 달 예측 (1~12월, 참고용, 미래 달로 학습하므로 낙관적)
학습에는 valid & 정상 구간만 쓰고, 평가는 모든 방법의 예측이 있는 valid 구간에서 같은 표본으로 한다.
"""
from pathlib import Path

import numpy as np
import pandas as pd

TABLE_CSV = Path("archive/table_3h.csv")
OUT_DIR = Path("reports/baseline")

CAP_KW = 3619.0     # 설비용량 고정값 (관측 최대). 명판 용량을 확인하면 교체
BLOCK_H = 3
BIN = 0.5           # 풍속 구간 폭 (m/s)
N_SECTOR = 12       # 풍향 30° 구간
MIN_SECTOR_ROWS = 30
PRICE = [(0.06, 4), (0.08, 3)]  # 오차율 이하 → 원/kWh (예측제도 방식, 실제는 1시간 단위라 근사)
METHODS = ["persistence", "climatology", "gfs_curve", "gfs_curve_dir"]


def load(path: Path) -> pd.DataFrame:
    t = pd.read_csv(path, parse_dates=["t", "date", "gfs_init_time"])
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


def fit_predict(train: pd.DataFrame, test: pd.DataFrame) -> pd.DataFrame:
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
    return out[METHODS]


def run(t: pd.DataFrame, scheme: str) -> pd.DataFrame:
    trainable = t.valid & ~t.abnormal & t.ws.notna()
    test_months = range(4, 13) if scheme == "expanding" else range(1, 13)
    parts = []
    for mo in test_months:
        tr_mask = trainable & ((t.month < mo) if scheme == "expanding" else (t.month != mo))
        test = t[t.month == mo]
        parts.append(fit_predict(t[tr_mask], test))
    return pd.concat(parts)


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


def main() -> None:
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    t = load(TABLE_CSV)
    rows, preds = [], []
    for scheme in ["expanding", "lomo"]:
        p = run(t, scheme)
        d = t.loc[p.index].join(p.add_prefix("p_"))
        ev = d[d.valid & d[[f"p_{m}" for m in METHODS]].notna().all(axis=1)]  # 모든 방법이 같은 표본
        for m in METHODS:
            rows.append({"scheme": scheme, "method": m, "n": len(ev), **metrics(ev, ev[f"p_{m}"])})
        preds.append(d.assign(scheme=scheme))

        if scheme == "expanding":
            monthly = pd.DataFrame({m: ev.groupby("month").apply(
                lambda g, m=m: ((g[f"p_{m}"] - g.target) / CAP_KW).abs().mean() * 100) for m in METHODS})
            monthly.insert(0, "n", ev.groupby("month").size())

    res = pd.DataFrame(rows)
    res.round(2).to_csv(OUT_DIR / "metrics_3h.csv", index=False)
    keep = ["scheme", "t", "month", "block", "target", "valid", "abnormal", *[f"p_{m}" for m in METHODS]]
    pr = pd.concat(preds)[keep]
    pr.round({c: 2 for c in pr.select_dtypes("float").columns}).to_csv(OUT_DIR / "preds_3h.csv", index=False)

    print("========== 기준선 (3시간 구간, NMAE = 설비용량 대비 %) ==========")
    print(res.round(2).to_string(index=False))
    print("※ expanding = 주 평가(4~12월), lomo = 참고(1~12월, 미래 달로 학습해 낙관적).")
    print("※ cf10 = 이용률 10% 이상 구간(제도상 평가 대상). hit6/hit8 = 그중 오차율 6%/8% 이하 비율.")
    print("※ settle_krw = 정산금 시뮬레이션(구간 발전량 × 4원/3원). 실제 제도는 1시간 단위라 근사치.")
    print("\n========== expanding: 월별 NMAE%_all ==========")
    print(monthly.round(2).to_string())
    best = res[res.scheme == "expanding"].set_index("method")["NMAE%_all"]
    print(f"\nLightGBM 목표: expanding NMAE%_all < {best.min():.2f} ({best.idxmin()})")
    print(f"저장 → {OUT_DIR / 'metrics_3h.csv'}, {OUT_DIR / 'preds_3h.csv'}")


if __name__ == "__main__":
    main()