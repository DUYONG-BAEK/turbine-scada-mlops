"""전처리 1: SCADA + 비정상 판정 + ERA5·GFS 10분 보간 → 10분 UTC 격자 병합 CSV.

0단계 eda.py의 병합 경로(1·3·8~10·19번 섹션의 계산 부분)를 그대로 옮겼다. EDA 출력·그래프·진단용 다운로드는 뺐다.
결과 파일은 eda.py가 만든 archive/merged_2018_10min.csv와 바이트 단위로 같아야 한다.
"""
from pathlib import Path

import numpy as np
import pandas as pd

FREQ = "10min"
SCADA_UTC_OFFSET_H = 0  # SCADA 시각 - UTC (시간). UTC로 확정 (계획서 7장)

# 비정상 판정 기준: 0단계가 2018년 전체 데이터로 계산하던 값을 같은 float로 고정.
# 입력 데이터에서 매번 계산하면 하루치씩 넣을 때 기준이 날마다 바뀐다 (계획서 5장).
ABN_CAP_KW = 3618.73291015625      # 관측 최대 출력. 평가용 설비용량(common.CAP_KW = 명판 3,600)과 다름
ABN_CUT_IN_MS = 3.249346766471858  # 출력 > 10kW인 풍속의 하위 1%. 사양상 cut-in은 3.0 m/s


def load_scada(path: Path) -> pd.DataFrame:
    df = pd.read_csv(path)
    assert df.shape[1] == 5, f"컬럼 수가 예상(5)과 다릅니다: {list(df.columns)}"
    # 컬럼명에 특수문자(°)가 있어 위치 기준으로 짧은 이름으로 바꿈
    df.columns = ["ts", "power", "wind", "theo", "wdir"]
    df["ts"] = pd.to_datetime(df["ts"], format="%d %m %Y %H:%M")
    return df


def abnormal_flag(df: pd.DataFrame) -> pd.Series:
    """정지(바람 충분한데 출력≤0) 또는 저출력(이론값의 50% 미만). 기준은 고정 상수 ABN_*."""
    stop = (df.wind >= ABN_CUT_IN_MS + 1) & (df.power <= 0)
    under = (df.theo >= 0.1 * ABN_CAP_KW) & (df.power < 0.5 * df.theo)
    return stop | under


def to_10min(df: pd.DataFrame, idx: pd.DatetimeIndex, dir_cols: list[str]) -> pd.DataFrame:
    """정시 값을 10분 격자(idx)로 선형 보간. 범위 밖은 NaN으로 둠(외삽 안 함).
    풍향은 각도를 그대로 보간하면 350°→10° 사이가 180°를 지나므로 sin/cos로 보간."""
    cols = list(df.columns)
    df = df.copy()
    for c in dir_cols:
        rad = np.deg2rad(df.pop(c))
        df[f"{c}__s"], df[f"{c}__c"] = np.sin(rad), np.cos(rad)
    x = df.reindex(df.index.union(idx)).interpolate(method="time", limit_area="inside").reindex(idx)
    for c in dir_cols:
        x[c] = np.degrees(np.arctan2(x.pop(f"{c}__s"), x.pop(f"{c}__c"))) % 360
    return x[cols]


def gfs_to_10min(gfs: pd.DataFrame) -> pd.DataFrame:
    """회차마다 자기 스텝(12~36h)만으로 보간해 대상일 00:00~23:50을 채움 → 발표 시점 이후 정보가 섞이지 않음."""
    parts = []
    for init, g in gfs.groupby("init_time"):
        idx = pd.date_range(g.valid_time.min(), periods=144, freq=FREQ)  # 대상일 00:00~23:50 UTC
        x = to_10min(g.set_index("valid_time").drop(columns=["init_time", "lead_h"]), idx,
                     ["wind_direction_100m", "wind_direction_10m"])
        x["init_time"] = init
        parts.append(x)
    out = pd.concat(parts)
    assert out.index.is_unique, "대상일이 겹치는 회차가 있습니다"
    out["lead_h"] = (out.index.to_series() - out.init_time).dt.total_seconds() / 3600
    return out


def main(scada_csv: Path, era5_csv: Path, gfs_csv: Path, out_csv: Path) -> None:
    df = load_scada(scada_csv)
    # 10분 격자로 재정렬 → 빠진 시점이 NaN으로 드러남
    grid = df.drop_duplicates("ts").set_index("ts").asfreq(FREQ)
    flag = df.assign(abnormal=abnormal_flag(df)).drop_duplicates("ts").set_index("ts").abnormal
    grid["abnormal"] = flag.reindex(grid.index).astype("boolean")  # 빠진 시점은 <NA>

    era5 = pd.read_csv(era5_csv, parse_dates=["time"]).set_index("time")
    gfs = pd.read_csv(gfs_csv, parse_dates=["init_time", "valid_time"])

    grid.index = grid.index - pd.Timedelta(hours=SCADA_UTC_OFFSET_H)
    grid.index.name = "ts_utc"
    era5_10 = to_10min(era5, grid.index, ["wind_direction_100m"]).add_prefix("era5_")
    gfs_10 = gfs_to_10min(gfs).reindex(grid.index).add_prefix("gfs_")
    m = pd.concat([grid, era5_10, gfs_10], axis=1)

    out_csv.parent.mkdir(parents=True, exist_ok=True)
    m.round({c: 4 for c in m.select_dtypes("float").columns}).to_csv(out_csv)
    print(f"병합 {len(m):,}행 x {m.shape[1]}컬럼 | 비정상 {int(grid.abnormal.sum()):,}스텝 → {out_csv}")
