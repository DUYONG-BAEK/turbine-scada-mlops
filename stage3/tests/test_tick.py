"""windfc 0.5.3 간격 공급·tick 루프 로컬 테스트 (가짜 데이터, file:// 저장소).
daily·forecast는 호출 순서만 기록하는 가짜로 바꾼다 (DB·MLflow 서버 필요 없음). serving을 import하므로
lightgbm·mlflow가 설치된 환경(windfc 이미지, 개발 venv)에서 실행.

python -I stage3/tests/test_tick.py $PWD/stage3
"""
import json
import os
import shutil
import sys
import tempfile
import threading
import time
from pathlib import Path

import numpy as np
import pandas as pd

sys.path.insert(0, sys.argv[1])
ROOT = Path(tempfile.mkdtemp(prefix="windfc-tick-"))
os.environ["WINDFC_STORE"] = f"file://{ROOT}/store"
from windfc import feed, ingest, report, serving, table  # noqa: E402
from windfc.store import Store  # noqa: E402

rng = np.random.default_rng(3)
fails = []


def check(ok: bool, msg: str) -> None:
    print(("PASS  " if ok else "FAIL  ") + msg)
    if not ok:
        fails.append(msg)


# 가짜 원본 2018-01-01 ~ 05-02 (GFS는 2017-12-31 12 UTC 회차부터)
st = Store()
ts = pd.date_range("2018-01-01", "2018-05-02 23:50", freq="10min")
wind = rng.uniform(0, 20, len(ts))
theo = np.clip((wind - 3) * 400, 0, 3600)
t1 = pd.DataFrame({"Date/Time": ts.strftime("%d %m %Y %H:%M"), "LV ActivePower (kW)": (theo * 0.9).round(6),
                   "Wind Speed (m/s)": wind.round(6), "Theoretical_Power_Curve (KWh)": theo.round(6),
                   "Wind Direction (°)": rng.uniform(0, 360, len(ts)).round(6)})
gfs = pd.DataFrame([{"init_time": i, "valid_time": i + pd.Timedelta(hours=h), "lead_h": h,
                     **{c: rng.uniform(1, 10) for c in table.GFS_VARS}, **{c: rng.uniform(0, 360) for c in table.GFS_DIRS}}
                    for i in pd.date_range("2017-12-31 12:00", "2018-05-02 12:00", freq="D") for h in range(12, 37, 3)])
tt = pd.date_range("2018-01-01", "2018-05-02 23:00", freq="h")
era5 = pd.DataFrame({"time": tt, "wind_speed_100m": rng.uniform(0, 15, len(tt)),
                     "wind_direction_100m": rng.uniform(0, 360, len(tt))})
for name, df in [("scada", t1), ("gfs", gfs), ("era5", era5)]:
    st.put(feed.SOURCES[name][0], df.to_csv(index=False).encode())

# daily·forecast 대신 호출 기록 (forecast는 그 시점의 마지막 적재일을 기록)
calls = []
serving.daily = lambda days: calls.append(("daily", list(days)))
serving.forecast = lambda: calls.append(("forecast", json.loads(st.get(ingest.STATE))["last_date"]))
report.pending_now = lambda: None  # 0.7.0: 판단 대기 확인 (DB) — 이 테스트는 대기 없음
out = ROOT / "result.json"


def tick(max_days, wait=0.0):
    calls.clear()
    t0 = time.monotonic()
    serving.tick(True, out, max_days, None, wait)
    return json.loads(out.read_text()), time.monotonic() - t0


def days(a, b):
    return [f"{d:%Y-%m-%d}" for d in pd.date_range(a, b)]


# ---------- 1) 간격 공급: k번째 틱 = 시작 + k × interval
t0 = time.monotonic()
feed.main(3, interval=0.4)
dt = time.monotonic() - t0
check(len(feed.manifest_dates(st)) == 3 and 0.8 <= dt < 1.5, f"3틱 0.4초 간격 → {dt:.2f}초 (첫 틱은 바로)")

# ---------- 2) 운영 전(max_days 없음): 한 번에 묶음 적재, 학습할 월말(3/31)에서 멈춤, 예측 안 함 (0.5.2와 같음)
feed.main(89)  # 4/1까지 (12/31부터 92틱)
r, _ = tick(None, wait=5)
check(r["processed"] == days("2017-12-31", "2018-03-31") and r["train_until"] == "2018-04-01" and r["pending_left"] == 1,
      f"운영 전: 12/31~3/31 한 번에, 학습 기준일 {r['train_until']}, 남은 날 {r['pending_left']}")
check(calls == [("daily", r["processed"])], "운영 전: daily 한 번, 학습할 달이라 forecast 없음, 기다리지 않음")
st.put(ingest.TRAIN_STATE, json.dumps({"last_until": "2018-04-01"}).encode())  # register가 하는 일

# ---------- 3) 운영 중(max_days 1): 도착한 날을 하루씩 이어서, 공급이 오는 동안 기다리며 처리, 월말에서 멈춤
feeder = threading.Thread(target=feed.main, args=(31,), kwargs={"interval": 0.1})  # 4/2 ~ 5/2
feeder.start()
r, dt = tick(1, wait=3)
feeder.join()
exp = []
for d in days("2018-04-01", "2018-04-29"):
    exp += [("daily", [d]), ("forecast", d)]
exp.append(("daily", ["2018-04-30"]))
check(r["processed"] == days("2018-04-01", "2018-04-30") and r["train_until"] == "2018-05-01",
      f"운영: 4/1~4/30을 한 실행에서 ({len(r['processed'])}일, {dt:.1f}초), 학습할 월말 4/30에서 멈춤")
check(calls == exp, "운영: 하루마다 daily → forecast, 월말은 daily만 (예측은 학습 뒤 forecast 태스크)")

# ---------- 4) 학습 뒤 다시 실행: 학습하는 동안 도착한 날을 이어받고, 더 오지 않으면 wait초 뒤 멈춤
st.put(ingest.TRAIN_STATE, json.dumps({"last_until": "2018-05-01"}).encode())
r, dt = tick(1, wait=1)
check(r["processed"] == ["2018-05-01", "2018-05-02"] and r["pending_left"] == 0 and r["train_until"] is None,
      f"학습 뒤: 5/1·5/2 이어받음, 남은 날 0")
check(calls == [("daily", ["2018-05-01"]), ("forecast", "2018-05-01"), ("daily", ["2018-05-02"]), ("forecast", "2018-05-02")]
      and 1 <= dt < 3, f"학습 뒤: 하루씩 처리 후 1초 기다리고 멈춤 ({dt:.1f}초)")

# ---------- 5) 새 날 없이 실행 (운영 시작의 수동 실행, 공급 끝의 LANDING): 예측만 다시 하고 wait초 뒤 멈춤
r, dt = tick(1, wait=1)
check(r["processed"] == [] and calls == [("daily", []), ("forecast", "2018-05-02")] and 1 <= dt < 3,
      f"새 날 없음: 마지막 적재일 기준 예측 한 번, 기다렸다 멈춤 ({dt:.1f}초)")

shutil.rmtree(ROOT)
print("모든 테스트 통과" if not fails else f"실패 {len(fails)}개")
sys.exit(1 if fails else 0)
