"""stage7/analyze.py 로컬 테스트 (가짜 2018년 데이터, file:// 저장소). 운영 경로로 DB를 채운 뒤 analyze.py를 실행한다.
MLflow 서버(MLFLOW_TRACKING_URI), stage5/schema.sql을 적용한 Postgres(WINDFC_DB_URL), 드리프트 서비스(MONITOR_URL)가 필요하다.
등록 모델 windfc-lgbm을 지우고 DB를 비운다 (개발용 서버에서만).

MLFLOW_TRACKING_URI=... WINDFC_DB_URL=... MONITOR_URL=http://127.0.0.1:<포트> python -I stage7/tests/test_analyze.py $PWD/stage3

확인
 1) natural 재계산 = DB (analyze.py가 확인하고 실패하면 끝낸다)
 2) 시나리오 3개 × 122일, natural·stop은 드리프트 값이 있음/없음
 3) wind08: 11/01 전은 natural과 같고, 이후 GFS 풍속 평균 = natural × 0.8 (반올림 차 이내)
 4) stop: 10/20~22만 바뀌고 그날 실측 0 → 비정상 8구간, 오차는 터빈 몫(turb_part = 학습 곡선 C(w) 평균)이 거의 전부
 5) 분해: bias = wind_part + turb_part
"""
import io
import os
import subprocess
import sys
import tempfile
from pathlib import Path

import numpy as np
import pandas as pd

STAGE3 = sys.argv[1]
sys.path.insert(0, STAGE3)
ROOT = Path(tempfile.mkdtemp(prefix="windfc-analyze-"))
os.environ["WINDFC_STORE"] = f"file://{ROOT}/store"
from mlflow import MlflowClient  # noqa: E402

from windfc import db, feed, merge, model, registry, serving, table  # noqa: E402
from windfc.store import Store  # noqa: E402

rng = np.random.default_rng(11)
fails = []


def check(ok, msg):
    print(("PASS  " if ok else "FAIL  ") + msg)
    if not ok:
        fails.append(msg)


# ---------- 가짜 원본 (2017-12-31 ~ 2018-12-31): 시간별 풍속 → 터빈 10분, GFS(풍속 ×1.1 + 잡음), ERA5
d = ROOT / "src"
d.mkdir()
hours = pd.date_range("2017-12-31", "2019-01-02", freq="h")
w_h = pd.Series(np.clip(8 + np.cumsum(rng.normal(0, 0.6, len(hours))) * 0.3 % 10 + rng.normal(0, 1, len(hours)), 0, 25),
                index=hours)
ts = pd.date_range("2017-12-31", "2018-12-31 23:50", freq="10min")
wind = np.clip(w_h.reindex(ts, method="ffill").to_numpy() + rng.normal(0, 0.5, len(ts)), 0, 30)
theo = np.clip((wind - 3) * 400, 0, 3600)
sc = pd.DataFrame({"Date/Time": ts.strftime("%d %m %Y %H:%M"), "LV ActivePower (kW)": (theo * rng.uniform(0.85, 1.0, len(ts))).round(6),
                   "Wind Speed (m/s)": wind.round(6), "Theoretical_Power_Curve (KWh)": theo.round(6),
                   "Wind Direction (°)": rng.uniform(0, 360, len(ts)).round(6)})
# 실제 SCADA처럼 빠진 시점을 둔다 (없으면 누적 병합의 groupby 평균이 하루치 실측과 다른 경로를 타 끝자리가 갈림, serving.actual_blocks)
sc.drop(index=rng.choice(len(sc), 200, replace=False)).to_csv(d / "T1.csv", index=False)
rows = []
for i in pd.date_range("2017-12-31 12:00", "2018-12-30 12:00", freq="D"):
    for h in range(12, 37, 3):
        v = i + pd.Timedelta(hours=h)
        ws = max(0.0, w_h[v] * 1.1 + rng.normal(0, 1))
        rows.append({"init_time": i, "valid_time": v, "lead_h": h, "wind_speed_100m": ws, "wind_speed_10m": ws * 0.7,
                     "wind_gusts_10m": ws * 1.2, "temperature_2m": rng.uniform(0, 20), "surface_pressure": rng.uniform(990, 1030),
                     **{c: rng.uniform(0, 360) for c in table.GFS_DIRS}})
pd.DataFrame(rows).to_csv(d / "gfs.csv", index=False)
tt = pd.date_range("2017-12-31", "2018-12-31 23:00", freq="h")
pd.DataFrame({"time": tt, "wind_speed_100m": w_h.reindex(tt).to_numpy(),
              "wind_direction_100m": rng.uniform(0, 360, len(tt))}).to_csv(d / "era5.csv", index=False)

st = Store()
files = {"scada": d / "T1.csv", "gfs": d / "gfs.csv", "era5": d / "era5.csv"}
for name, (key, _) in feed.SOURCES.items():
    st.put(key, files[name].read_bytes())

# ---------- 모델 두 개 (until 9/1, 10/1), 운영 경로로 DB 채우기: champion v1 9/1~10/6, v2 10/7~
w = ROOT / "work"
merge.main(files["scada"], files["era5"], files["gfs"], w / "merged.csv")
table.main(w / "merged.csv", files["gfs"], w / "table.csv")
client = MlflowClient()
try:
    client.delete_registered_model(registry.NAME)
except Exception:
    pass
vs = {}
for until in ("2018-09-01", "2018-10-01"):
    model.train(w / "table.csv", until, w / f"m{until}.txt", w / f"c{until}.json")
    vs[until] = registry.register(w / "table.csv", w / f"m{until}.txt", until, w / f"c{until}.json")
loaded = {v: serving.load_version(v) for v in vs.values()}
g_head, g_days = feed.split("gfs", files["gfs"].read_bytes())
s_head, s_days = feed.split("scada", files["scada"].read_bytes())
with db.connect() as conn:
    conn.execute("TRUNCATE trial_day, trial, forecast, actual")
    for target in pd.date_range("2018-09-01", "2018-12-31"):
        tick = target - pd.Timedelta(days=1)
        v = vs["2018-09-01"] if target < pd.Timestamp("2018-10-07") else vs["2018-10-01"]
        r = serving.day_rows(g_head + b"".join(g_days[tick]), target)
        pred, base = serving.predict_day(r, *loaded[v])
        conn.cursor().executemany("INSERT INTO forecast VALUES (%s, 'champion', %s, %s, %s, %s, %s)",
                                  [(t.tz_localize("UTC"), v, float(p), float(b), g.tz_localize("UTC"), tick.date())
                                   for t, p, b, g in zip(r.t, pred, base, r.gfs_init_time)])
        serving.write_actual(conn, serving.actual_blocks(s_head + b"".join(s_days[target]), target))
print(f"DB: champion v{vs['2018-09-01']} → v{vs['2018-10-01']} (10/07), 9/1~12/31 예측·실측")

# ---------- analyze.py
out = ROOT / "out"
src = (Path(__file__).resolve().parents[1] / "analyze.py").read_text()
r = subprocess.run([sys.executable, "-", str(out)], input=src, text=True, capture_output=True,
                   env={**os.environ, "PYTHONPATH": STAGE3})
print(r.stdout[-6000:], r.stderr[-3000:], sep="\n")
check(r.returncode == 0 and "OK  natural 재계산 = DB" in r.stdout, f"1) analyze.py 종료 {r.returncode}, natural 재계산 = DB")
if r.returncode:
    sys.exit(1)

o = pd.read_csv(out / "daily.csv", parse_dates=["day"])
n = o.groupby("scenario").size().to_dict()
drift_cols = [c for c in o.columns if c.startswith(("ks_", "wasserstein_"))]
has = o.groupby("scenario")[drift_cols].apply(lambda x: x.notna().any().any()).to_dict()
check(n == {"natural": 122, "stop": 122, "wind08": 122} and has == {"natural": True, "stop": False, "wind08": True},
      f"2) 시나리오별 {n}일, 드리프트 값 {has}")

nat, win, stp = (o[o.scenario == s].set_index("day") for s in ("natural", "wind08", "stop"))
before, after = nat.index < "2018-11-01", nat.index >= "2018-11-01"
cmp = [c for c in nat.columns if c != "scenario"]
same_before = np.allclose(nat.loc[before, cmp].astype(float), win.loc[before, cmp].astype(float), equal_nan=True)
ratio = (win.loc[after, "ws"] / nat.loc[after, "ws"])
check(same_before and ratio.between(0.799, 0.801).all(),
      f"3) wind08: 11/01 전 = natural, 이후 ws 비율 {ratio.min():.4f}~{ratio.max():.4f}")

stopd = (stp.index >= "2018-10-20") & (stp.index < "2018-10-23")
base_cols = ["nmae_model", "nmae_base", "wind_part", "turb_part", "n_abn"]
same_else = np.allclose(nat.loc[~stopd, base_cols].astype(float), stp.loc[~stopd, base_cols].astype(float), equal_nan=True)
s3 = stp.loc[stopd]
check(same_else and (s3.n_abn == 8).all() and (s3.turb_part > 5 * s3.wind_part.abs()).all(),
      f"4) stop: 다른 날 = natural, 10/20~22 비정상 {s3.n_abn.tolist()}, turb_part {s3.turb_part.round(1).tolist()}% "
      f"vs wind_part {s3.wind_part.round(1).tolist()}%")

check(np.allclose(o.bias, o.wind_part + o.turb_part, atol=1e-3, equal_nan=True), "5) bias = wind_part + turb_part")
print("통과" if not fails else f"실패 {len(fails)}건")
sys.exit(bool(fails))
