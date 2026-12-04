"""전처리 2: 10분 병합 데이터 + GFS 원본으로 3시간 구간 학습 테이블을 만든다. (0단계 prep/make_table_3h.py)

- 행: D일(UTC)의 구간 [t, t+3h), t = 00, 03, ..., 21 → 하루 8행
- 타깃: 구간 안 10분 출력 18개의 평균 (18개가 모두 있을 때만 valid)
- 비정상: 구간 안에 비정상 스텝이 하나라도 있으면 True
- 피처: D-1일 12 UTC GFS 회차의 구간 시작(lead 12+3k)·끝(lead 15+3k) 값.
  끝 값은 마지막 구간(21-24)에서 lead 36이 필요한데, 병합 CSV의 다음 날 00시는 다음 회차 값이라
  GFS 원본 CSV에서 같은 회차 값을 직접 읽는다.
- diag_*: 사후 진단용(오차 원인 분해). 예측 입력으로 쓰지 않는다.
- from_gfs (0.4.0): GFS 회차만으로 예측 입력 행을 만든다. 대상일은 아직 SCADA가 없는 미래라 테이블에 행이 없다
"""
import io
from pathlib import Path

import numpy as np
import pandas as pd

from .common import BLOCK_H

STEPS_PER_BLOCK = BLOCK_H * 6  # 10분 스텝 18개
GFS_VARS = ["wind_speed_100m", "wind_speed_10m", "wind_gusts_10m", "temperature_2m", "surface_pressure"]
GFS_DIRS = ["wind_direction_100m", "wind_direction_10m"]


def read(path: Path) -> pd.DataFrame:
    """이 모듈이 만든 테이블을 읽는다 (학습·평가·추론 공통)."""
    return pd.read_csv(path, parse_dates=["t", "date", "gfs_init_time"])


def scada_blocks(path: Path) -> pd.DataFrame:
    m = pd.read_csv(path, index_col="ts_utc", parse_dates=["ts_utc"])
    # abnormal은 True/False/빈칸(결측 시점)으로 저장돼 있음
    abn = m["abnormal"].map({True: True, False: False, "True": True, "False": False})
    g = m.assign(abnormal=abn.fillna(False).astype(bool)).groupby(m.index.floor(f"{BLOCK_H}h"))
    t = pd.DataFrame({
        "target": g.power.mean(),
        "n_obs": g.power.count(),
        "abnormal": g.abnormal.any(),
        "diag_wind": g.wind.mean(),                      # 터빈 실측 풍속
        "diag_era5_ws100": g.era5_wind_speed_100m.mean(),
    })
    t.index.name = "t"
    t["valid"] = t.n_obs == STEPS_PER_BLOCK
    t.loc[~t.valid, "target"] = np.nan  # 일부만 있는 구간의 평균은 쓰지 않음
    return t


def gfs_features(path: Path) -> pd.DataFrame:
    g = pd.read_csv(path, parse_dates=["init_time", "valid_time"])
    for c in GFS_DIRS:
        rad = np.deg2rad(g.pop(c))
        g[f"{c}_sin"], g[f"{c}_cos"] = np.sin(rad), np.cos(rad)
    cols = GFS_VARS + [f"{c}_{f}" for c in GFS_DIRS for f in ("sin", "cos")]
    g["date"] = (g.init_time + pd.Timedelta(hours=12)).dt.normalize()  # 대상일 D

    parts = []
    for pos, first_lead in [("s", 12), ("e", 15)]:  # 구간 시작 / 끝
        x = g[g.lead_h.between(first_lead, first_lead + 3 * 7)].copy()
        x["block"] = ((x.lead_h - first_lead) // 3).astype(int)
        parts.append(x.set_index(["date", "block"])[cols].add_prefix(f"gfs_{pos}_"))
    f = pd.concat(parts, axis=1)
    init = g.groupby("date").init_time.first()
    f["gfs_init_time"] = init.reindex(f.index.get_level_values("date")).to_numpy()
    return f


def round_floats(t: pd.DataFrame) -> pd.DataFrame:
    """테이블 CSV에 저장하는 정밀도 (소수 넷째 자리)"""
    return t.round({c: 4 for c in t.select_dtypes("float").columns})


def from_gfs(gfs_csv) -> pd.DataFrame:
    """GFS 회차(들)의 대상일 구간별 예측 입력 (t, date, block, gfs_init_time, 피처). SCADA를 쓰지 않는다.

    학습 테이블과 같은 반올림을 하고 CSV로 썼다가 read로 다시 읽는다. 그래야 학습 테이블을 읽었을 때와
    float 값까지 같다 (반올림한 값을 메모리로 바로 쓰면 CSV 파싱과 끝자리가 다를 수 있다)
    """
    f = gfs_features(gfs_csv).reset_index()
    f["t"] = f.date + pd.to_timedelta(f.block * BLOCK_H, unit="h")
    assert ((f.t - f.gfs_init_time) >= pd.Timedelta(hours=12)).all(), "발표 시각 이후가 아닌 구간이 있습니다"
    feat = [c for c in f.columns if c.startswith("gfs_") and c != "gfs_init_time"]
    buf = io.StringIO()
    round_floats(f[["t", "date", "block", "gfs_init_time", *feat]].sort_values("t")).to_csv(buf, index=False)
    buf.seek(0)
    return read(buf)


def main(merged_csv: Path, gfs_csv: Path, out_csv: Path) -> None:
    sc = scada_blocks(merged_csv)
    sc["date"] = sc.index.normalize()
    sc["block"] = sc.index.hour // BLOCK_H
    t = sc.reset_index().set_index(["date", "block"]).join(gfs_features(gfs_csv), how="left").reset_index()

    feat = [c for c in t.columns if c.startswith("gfs_") and c != "gfs_init_time"]
    lead = (t.t - t.gfs_init_time).dropna()  # 발표 후 12h 이상 뒤만 예측해야 함
    assert (lead >= pd.Timedelta(hours=12)).all(), "발표 시각 이후가 아닌 구간이 있습니다"

    order = ["t", "date", "block", "target", "valid", "abnormal", "n_obs", "gfs_init_time", *feat,
             "diag_wind", "diag_era5_ws100"]
    t = t[order].sort_values("t").reset_index(drop=True)
    out_csv.parent.mkdir(parents=True, exist_ok=True)
    round_floats(t).to_csv(out_csv, index=False)

    print(f"행 {len(t):,} (일 {t.date.nunique()} x 구간 8) | 피처 {len(feat)}개")
    print(f"valid {t.valid.sum():,}행 | 그중 정상 {(t.valid & ~t.abnormal).sum():,}행 | 비정상 {(t.valid & t.abnormal).sum():,}행")
    na = t[feat].isna().sum()
    print(f"GFS 피처 빈 값: {na[na > 0].to_dict() or '없음'}")
    print(f"저장 → {out_csv}")
