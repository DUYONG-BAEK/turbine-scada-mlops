"""windfc 0.5.0 실측 계산 테스트 (가짜 데이터). 하루치 SCADA로 만든 3시간 실측 = 학습 테이블의 같은 구간 (값 문자열 비교).
0.7.0: 터빈 실측 풍속(wind_ms) = 학습 테이블 diag_wind도 같이 비교.
lightgbm·mlflow가 설치된 환경(windfc 이미지, 개발 venv)에서 실행. DB·MLflow 서버는 필요 없다.

python -I stage3/tests/test_serving.py $PWD/stage3
"""
import io
import sys
import tempfile
from pathlib import Path

import numpy as np
import pandas as pd

sys.path.insert(0, sys.argv[1])
from windfc import feed, merge, serving, table  # noqa: E402

rng = np.random.default_rng(2)
d = Path(tempfile.mkdtemp(prefix="windfc-serving-"))
ts = pd.date_range("2018-01-01", "2018-02-28 23:50", freq="10min")
drop = (((ts >= "2018-01-10 13:00") & (ts < "2018-01-12")) | ((ts >= "2018-02-03 02:00") & (ts < "2018-02-03 02:30")))
ts = ts[~drop]  # 하루 전체·일부·구간 안 일부 누락
wind = rng.uniform(0, 20, len(ts))
theo = np.clip((wind - 3) * 400, 0, 3600)
power = np.clip(theo * rng.uniform(0.3, 1.05, len(ts)), -2.5, 3618.7)  # 저출력(비정상)도 생기게
pd.DataFrame({"Date/Time": ts.strftime("%d %m %Y %H:%M"), "LV ActivePower (kW)": power.round(6),
              "Wind Speed (m/s)": wind.round(6), "Theoretical_Power_Curve (KWh)": theo.round(6),
              "Wind Direction (°)": rng.uniform(0, 360, len(ts)).round(6)}).to_csv(d / "T1.csv", index=False)
rows = [{"init_time": i, "valid_time": i + pd.Timedelta(hours=h), "lead_h": h, **{c: rng.uniform(1, 10) for c in
         table.GFS_VARS}, **{c: rng.uniform(0, 360) for c in table.GFS_DIRS}}
        for i in pd.date_range("2017-12-31 12:00", "2018-02-27 12:00", freq="D") for h in range(12, 37, 3)]
pd.DataFrame(rows).to_csv(d / "gfs.csv", index=False)
tt = pd.date_range("2018-01-01", "2018-02-28 23:00", freq="h")
pd.DataFrame({"time": tt, "wind_speed_100m": rng.uniform(0, 15, len(tt)),
              "wind_direction_100m": rng.uniform(0, 360, len(tt))}).to_csv(d / "era5.csv", index=False)

merge.main(d / "T1.csv", d / "era5.csv", d / "gfs.csv", d / "merged.csv")
table.main(d / "merged.csv", d / "gfs.csv", d / "table.csv")
t = table.read(d / "table.csv")
header, days = feed.split("scada", (d / "T1.csv").read_bytes())
a = pd.concat([serving.actual_blocks(header + b"".join(days[x]) if x in days else None, x)
               for x in pd.date_range("2018-01-01", "2018-02-28")], ignore_index=True)
exp = t[["t", "target", "n_obs", "valid", "abnormal", "diag_wind"]].rename(
    columns={"t": "target_time", "target": "actual_kw", "diag_wind": "wind_ms"})  # wind_ms: 0.7.0 터빈 실측 풍속
same = a.to_csv(index=False) == exp.to_csv(index=False)
print(("PASS  " if same else "FAIL  ") + f"하루치 실측 = 학습 테이블 ({len(a)}구간, n_obs=0 {int((a.n_obs == 0).sum())}개, "
      f"invalid {int((~a.valid).sum())}개, 비정상 {int(a.abnormal.sum())}개)")
sys.exit(0 if same else 1)
