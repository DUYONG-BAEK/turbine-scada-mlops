"""기준선 경험곡선: GFS 100m 풍속 → 출력. 평가(evaluate)와 운영(모델과 함께 저장, 매일 예측)이 같은 함수를 쓴다.

- 풍속 곡선: GFS 100m 풍속(구간 시작·끝 평균)의 0.5 m/s 구간 중앙값을 선형으로 이은 곡선. 학습 범위 밖은 끝값 유지
- 풍향 곡선(gfs_curve_dir): 위 곡선을 GFS 100m 풍향 30° 구간별로 따로 만든 것. 학습 표본이 적은 풍향은 풍속 곡선으로 대체
- 운영(0.4.0): 풍향 곡선의 점들을 JSON으로 저장해 모델과 같은 MLflow run에 둔다 (계획서 5장 "5단계 설계 결정")
  JSON의 float는 repr로 저장되어 그대로 되읽히므로, 저장한 곡선의 예측은 평가 때 계산한 값과 같다
"""
import json
from pathlib import Path

import numpy as np
import pandas as pd

BIN = 0.5           # 풍속 구간 폭 (m/s)
N_SECTOR = 12       # 풍향 30° 구간
MIN_SECTOR_ROWS = 30


def add_wind(t: pd.DataFrame) -> pd.DataFrame:
    """테이블(또는 같은 피처를 가진 예측 입력)에 곡선 입력 ws(풍속)·sector(풍향 구간)를 붙인다"""
    ws = t[["gfs_s_wind_speed_100m", "gfs_e_wind_speed_100m"]].mean(axis=1)  # 한쪽이 비면 다른 쪽
    s = t[["gfs_s_wind_direction_100m_sin", "gfs_e_wind_direction_100m_sin"]].mean(axis=1)
    c = t[["gfs_s_wind_direction_100m_cos", "gfs_e_wind_direction_100m_cos"]].mean(axis=1)
    deg = np.degrees(np.arctan2(s, c)) % 360
    sector = ((deg + 15) // 30 % N_SECTOR).astype("Int64")  # 0 = 345~15° (EDA 15번과 같은 구간)
    return t.assign(ws=ws, sector=sector)


def curve_points(ws: np.ndarray, y: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
    """풍속 구간별 중앙값 곡선의 점 (x = 구간 중심 풍속, v = 출력 중앙값)"""
    b = np.round(ws / BIN)
    med = pd.Series(y).groupby(b).median()
    return med.index.to_numpy() * BIN, med.to_numpy()


def fit(train: pd.DataFrame) -> dict:
    """풍향 곡선 학습. train은 ws가 있는 학습 행 (add_wind를 거친 것)"""
    pts = lambda g: [a.tolist() for a in curve_points(g.ws.to_numpy(), g.target.to_numpy())]  # noqa: E731
    return {"base": pts(train),
            "sectors": {str(int(s)): pts(g) for s, g in train.groupby("sector") if len(g) >= MIN_SECTOR_ROWS}}


def predict(curve: dict, test: pd.DataFrame) -> np.ndarray:
    """풍향 곡선 예측 (kW). test는 add_wind를 거친 것. 풍속이 없으면 NaN"""
    ws = test.ws.to_numpy()
    pred = np.interp(ws, *curve["base"])
    for s, (x, v) in curve["sectors"].items():
        m = test.sector.eq(int(s)).fillna(False).to_numpy(dtype=bool)
        pred[m] = np.interp(ws[m], x, v)
    return pred


def save(curve: dict, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(curve))


def load(path: Path) -> dict:
    return json.loads(path.read_text())
