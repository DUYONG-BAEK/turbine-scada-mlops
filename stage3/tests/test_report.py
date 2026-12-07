"""windfc 0.7.0 리포트·재학습 신호·판단 대기 로컬 테스트 (가짜 데이터, file:// 저장소, 운영 경로 tick을 그대로 실행).
MLflow 서버(MLFLOW_TRACKING_URI), stage5/schema.sql을 적용한 Postgres(WINDFC_DB_URL), 드리프트 서비스(MONITOR_URL)가 필요하다.
등록 모델 windfc-lgbm을 지우고 DB를 비운다 (개발용 서버에서만).

MLFLOW_TRACKING_URI=... WINDFC_DB_URL=... MONITOR_URL=http://127.0.0.1:<포트> python -I stage3/tests/test_report.py $PWD/stage3

시나리오: 2018-01-01 ~ 07-31 가짜 원본. 1~3월로 학습한 v1을 champion으로 4/1부터 운영 (tick 하루씩)
  주입: GFS 풍속 3개 ×0.6 (회차 5/1 12 UTC부터 = 대상일 5/2부터), 터빈 정지 4/20~22 (출력 0)
확인
 1) 리포트: 운영일마다 한 행, 풍속 몫 + 터빈 몫 = mean(P − A), 정지 3일은 원인 "터빈"·비정상 구간 있음
    (바람이 약한 구간은 출력 0이어도 정지 판정이 아니다: 풍속 ≥ 4.25 m/s 조건)
 2) 신호 = DB의 예측·실측 풍속과 학습 테이블 곡선으로 따로 계산한 최근 28일 값, 참고 드리프트 계산됨
 3) 신호가 처음 기준을 넘은 날 X에 판단 대기 → X+1 예측까지 하고 멈춤. 다시 실행해도 적재하지 않음
 4) API /metrics에 판단 대기, /alerts가 가짜 Airflow에 토큰을 받아 windfc_decision 실행 (두 번째는 already)
 5) decide none → 재개, 28일 안에는 신호가 기준 이상이어도 다시 묻지 않고, 그 뒤 다시 판단 대기
 6) 재학습(DAG와 같은 순서: prepare → train → register → forecast → decide retrain): 학습 기준일 X+1 버전,
    7일 대결 시작일 X+1, X+1일 challenger 예측, decision에 버전 기록 → 재개
"""
import json
import os
import sys
import tempfile
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

import numpy as np
import pandas as pd

sys.path.insert(0, sys.argv[1])
ROOT = Path(tempfile.mkdtemp(prefix="windfc-report-"))
os.environ["WINDFC_STORE"] = f"file://{ROOT}/store"
from fastapi.testclient import TestClient  # noqa: E402
from mlflow import MlflowClient  # noqa: E402

from windfc import api, baseline, db, feed, ingest, model, prepare, registry, report, serving, table  # noqa: E402
from windfc.common import CAP_KW  # noqa: E402
from windfc.store import Store  # noqa: E402

rng = np.random.default_rng(21)
fails = []


def check(ok, msg):
    print(("PASS  " if ok else "FAIL  ") + msg)
    if not ok:
        fails.append(msg)


def q(sql, args=()):
    with db.connect() as conn:
        cur = conn.execute(sql, args)
        return pd.DataFrame(cur.fetchall(), columns=[d.name for d in cur.description])


# ---------- 가짜 원본 (2017-12-31 ~ 2018-07-31)
END = "2018-07-31"
hours = pd.date_range("2017-12-31", "2018-08-02", freq="h")
w_h = pd.Series(np.clip(9 + 3 * np.sin(np.arange(len(hours)) / 30) + rng.normal(0, 1.5, len(hours)), 0, 25), index=hours)
ts = pd.date_range("2018-01-01", f"{END} 23:50", freq="10min")
wind = np.clip(w_h.reindex(ts, method="ffill").to_numpy() + rng.normal(0, 0.5, len(ts)), 0, 30)
theo = np.clip((wind - 3) * 400, 0, 3600)
power = theo * rng.uniform(0.9, 1.0, len(ts))
power[(ts >= "2018-04-20") & (ts < "2018-04-23")] = 0.0  # 터빈 정지 주입
sc = pd.DataFrame({"Date/Time": ts.strftime("%d %m %Y %H:%M"), "LV ActivePower (kW)": power.round(6),
                   "Wind Speed (m/s)": wind.round(6), "Theoretical_Power_Curve (KWh)": theo.round(6),
                   "Wind Direction (°)": rng.uniform(0, 360, len(ts)).round(6)})
sc = sc.drop(index=rng.choice(len(sc), 150, replace=False))  # 실제처럼 빠진 시점 (serving.actual_blocks 주석)
rows = []
for i in pd.date_range("2017-12-31 12:00", f"{pd.Timestamp(END) - pd.Timedelta(days=1):%Y-%m-%d} 12:00", freq="D"):
    k = 0.6 if i >= pd.Timestamp("2018-05-01 12:00") else 1.0  # 풍속 주입 (공급기 주입과 같은 기준: 회차 시각)
    for h in range(12, 37, 3):
        ws = max(0.0, w_h[i + pd.Timedelta(hours=h)] * 1.1 + rng.normal(0, 0.8))
        rows.append({"init_time": i, "valid_time": i + pd.Timedelta(hours=h), "lead_h": h, "wind_speed_100m": ws * k,
                     "wind_speed_10m": ws * 0.7 * k, "wind_gusts_10m": ws * 1.2 * k, "temperature_2m": rng.uniform(0, 20),
                     "surface_pressure": rng.uniform(990, 1030), **{c: rng.uniform(0, 360) for c in table.GFS_DIRS}})
gfs = pd.DataFrame(rows)
tt = pd.date_range("2018-01-01", f"{END} 23:00", freq="h")
era5 = pd.DataFrame({"time": tt, "wind_speed_100m": w_h.reindex(tt).to_numpy(), "wind_direction_100m": rng.uniform(0, 360, len(tt))})
st = Store()
for name, df in [("scada", sc), ("gfs", gfs), ("era5", era5)]:
    st.put(feed.SOURCES[name][0], df.to_csv(index=False).encode())

client = MlflowClient()
try:
    client.delete_registered_model(registry.NAME)
except Exception:
    pass
with db.connect() as conn:
    conn.execute("TRUNCATE trial_day, trial, forecast, actual, daily_report, decision")

# ---------- 운영 전: 1~3월 적재 → 학습 v1 (until 4/1) → champion → 4/1 예측
feed.main(days=400)  # 원본 끝까지 landing/에 (공급기가 앞서 보낸 상태. tick이 하루씩 따라간다)
r = ingest.main(True, None, None, "2018-04-01")
U1 = r["train_until"]
work = ROOT / "work"


def retrain(until):
    """windfc_pipeline·windfc_decision DAG의 학습 경로와 같은 순서 (prepare → train → register(대결 시작))"""
    prepare.main(until)
    tbl = work / f"t{until}.csv"
    tbl.write_bytes(st.get(f"train/{until}/table_3h.csv"))
    model.train(tbl, until, work / f"m{until}.txt", work / f"c{until}.json")
    v = registry.register(tbl, work / f"m{until}.txt", until, work / f"c{until}.json")
    serving.open_trial(v, until)
    return v


work.mkdir()
v1 = retrain(U1)
registry.set_champion(v1, "테스트 운영 시작")
serving.forecast()


def tick():
    out = ROOT / "tick.json"
    serving.tick(False, out, 1, None, 0)
    return json.loads(out.read_text())


# ---------- 운영: 판단 대기까지
r1 = tick()
X = r1["paused"]
rep = q("SELECT * FROM daily_report ORDER BY day")
dec = q("SELECT * FROM decision")
last = json.loads(st.get(ingest.STATE))["last_date"]
check(X is not None and last == X and len(dec) == 1 and dec.status[0] == "pending" and f"{dec.day[0]}" == X,
      f"3) 판단 대기 {X} (신호 {dec.signal[0] if len(dec) else '-'}), 적재가 그날에서 멈춤 (마지막 적재 {last})")
nX = q("SELECT count(*) AS n FROM forecast WHERE role = 'champion' AND target_time >= %s AND target_time < %s",
       (pd.Timestamp(X, tz="UTC") + pd.Timedelta(days=1), pd.Timestamp(X, tz="UTC") + pd.Timedelta(days=2))).n[0]
before = rep[rep.day < pd.Timestamp(X).date()]
check(nX == 8 and before.signal.abs().max() < report.SIGNAL_PCT <= abs(rep.signal.iloc[-1]),
      f"3) X+1 예측 {nX}구간, X 전 신호 최대 {before.signal.abs().max():.2f} < {report.SIGNAL_PCT:g} ≤ X {rep.signal.iloc[-1]:.2f}")
r2 = tick()
check(r2["paused"] == X and r2["processed"] == [] and json.loads(st.get(ingest.STATE))["last_date"] == X,
      "3) 판단 대기 중 tick: 적재 없음")

# 1) 리포트
days = pd.date_range("2018-04-01", X).date
ops = q("SELECT target_time, pred_kw, actual_kw, valid, wind_ms FROM forecast JOIN actual USING (target_time) "
        "WHERE role = 'champion' AND target_time < %s ORDER BY target_time", (pd.Timestamp(X, tz="UTC") + pd.Timedelta(days=1),))
ops["day"] = ops.target_time.dt.tz_convert("UTC").dt.tz_localize(None).dt.normalize().dt.date
v = ops[ops.valid]
bias = v.groupby("day").apply(lambda g: (g.pred_kw - g.actual_kw).mean() / CAP_KW * 100, include_groups=False)
m = rep.set_index("day")
ident = np.allclose((m.wind_part + m.turb_part).loc[bias.index].astype(float), bias.astype(float), atol=1e-9)
stop = m.loc[[pd.Timestamp(d).date() for d in ("2018-04-20", "2018-04-21", "2018-04-22")]]
check(list(m.index) == list(days) and ident and (stop.cause == "터빈").all() and (stop.n_abn > 0).all(),
      f"1) 리포트 {len(m)}일 = 운영일, 풍속 몫 + 터빈 몫 = mean(P − A), 정지 3일 원인 {stop.cause.tolist()} "
      f"비정상 {stop.n_abn.tolist()}, 다른 날 원인 {m.drop(stop.index).cause.value_counts().to_dict()}")

# 2) 신호 따로 계산 (그날 champion = v1, 곡선 = train/<U1> 학습 정상 구간)
t1 = table.read(work / f"t{U1}.csv")
tr = t1[model.trainable(t1) & (t1.date < pd.Timestamp(U1)) & t1.diag_wind.notna()]
cx, cv = baseline.curve_points(tr.diag_wind.to_numpy(), tr.target.to_numpy())
o = ops[ops.wind_ms.notna()]
o = o.assign(d=o.pred_kw - np.interp(o.wind_ms.astype(float), cx, cv))
sig = {}
for d in days:
    w = o[(o.day > d - pd.Timedelta(days=28)) & (o.day <= d)]
    sig[d] = w.d.sum() / len(w) / CAP_KW * 100 if len(w) >= report.MIN_BLOCKS else None
diff = max(abs(sig[d] - m.signal[d]) for d in days if sig[d] is not None)
same_none = all((sig[d] is None) == pd.isna(m.signal[d]) for d in days)
check(same_none and diff < 1e-9 and m.resid_drift.notna().sum() > 0,
      f"2) 신호 = 따로 계산 (최대 차 {diff:.2g}, 신호 있는 날 {sum(s is not None for s in sig.values())}일), "
      f"참고 드리프트 {int(m.resid_drift.notna().sum())}일 (마지막 {m.resid_drift.iloc[-1]:.3f})")

# 4) API: /metrics, /alerts (가짜 Airflow)
seen = []


class FakeAirflow(BaseHTTPRequestHandler):
    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        seen.append((self.path, self.headers.get("Authorization"), body))
        if self.path == "/auth/token":
            code, out = (201, {"access_token": "tok"}) if body == {"username": "u", "password": "p"} else (401, {})
        elif self.path == "/api/v2/dags/windfc_decision/dagRuns" and self.headers.get("Authorization") == "Bearer tok":
            code, out = (409, {"detail": "exists"}) if sum(p == self.path for p, _, _ in seen) > 1 else (200, {"dag_run_id": body["dag_run_id"]})
        else:
            code, out = 404, {}
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(json.dumps(out).encode())

    def log_message(self, *a):
        pass


srv = HTTPServer(("127.0.0.1", 0), FakeAirflow)
threading.Thread(target=srv.serve_forever, daemon=True).start()
os.environ.update(AIRFLOW_URL=f"http://127.0.0.1:{srv.server_port}", AIRFLOW_USER="u", AIRFLOW_PASSWORD="p")
with TestClient(api.create_app(refresh_s=3600, store=st)) as http:
    met = http.get("/metrics").text
    alert = {"status": "firing", "alerts": [
        {"status": "firing", "labels": {"alertname": api.ALERT, "day": X}},
        {"status": "firing", "labels": {"alertname": "Watchdog"}}]}
    a1, a2 = http.post("/alerts", json=alert).json(), http.post("/alerts", json=alert).json()
run = [b for p, _, b in seen if p.endswith("/dagRuns")]
check(f'windfc_decision_pending{{day="{X}",signal="{dec.signal[0]:.2f}"}} 1' in met and "windfc_signal_pct " in met,
      "4) /metrics: 판단 대기 (day·signal 라벨), 28일 신호")
check(a1 == {X: "triggered"} and a2 == {X: "already"} and run and run[0]["dag_run_id"] == f"decision-{X}",
      f"4) /alerts: 토큰 → windfc_decision 실행 run_id decision-{X}, 반복 알림은 already, 다른 알림은 무시")

# 5) 안 함 → 재개, 28일 안에는 다시 묻지 않음
st_out = ROOT / "status.json"
report.status(st_out)
s1 = json.loads(st_out.read_text())
report.decide("none")
r3 = tick()
X2 = r3["paused"]
rep = q("SELECT * FROM daily_report ORDER BY day").set_index("day")
gap = rep.loc[(rep.index > pd.Timestamp(X).date()) & (rep.index < pd.Timestamp(X2 or END).date())]
check(s1["day"] == X and s1["until"] == f"{pd.Timestamp(X) + pd.Timedelta(days=1):%Y-%m-%d}" and X2 is not None
      and (pd.Timestamp(X2) - pd.Timestamp(X)).days >= report.SUPPRESS_DAYS and (gap.signal.abs() >= report.SIGNAL_PCT).any(),
      f"5) 안 함 → 재개, 다음 판단 대기 {X2} ({(pd.Timestamp(X2) - pd.Timestamp(X)).days if X2 else '-'}일 뒤). 사이에 신호 ≥ 기준인 날 "
      f"{int((gap.signal.abs() >= report.SIGNAL_PCT).sum())}일은 다시 묻지 않음")

# 6) 재학습
s2 = json.loads((report.status(st_out), st_out.read_text())[1])
v2 = retrain(s2["until"])
serving.forecast()
report.decide("retrain")
d2 = q("SELECT * FROM decision WHERE day = %s", (pd.Timestamp(X2).date(),))
trial = q("SELECT * FROM trial WHERE challenger_version = %s", (v2,))
nch = q("SELECT count(*) AS n FROM forecast WHERE role = 'challenger' AND model_version = %s AND target_time >= %s "
        "AND target_time < %s", (v2, pd.Timestamp(s2["until"], tz="UTC"), pd.Timestamp(s2["until"], tz="UTC") + pd.Timedelta(days=1))).n[0]
check(client.get_model_version(registry.NAME, str(v2)).tags["until"] == s2["until"] and d2.status[0] == "retrain"
      and d2.retrain_version[0] == v2 and f"{trial.start_day[0]}" == s2["until"] and nch == 8,
      f"6) 재학습 v{v2} (until {s2['until']}), decision에 기록, 대결 시작 {trial.start_day[0] if len(trial) else '-'}, "
      f"challenger 예측 {nch}구간")
r4 = tick()
td = q("SELECT count(*) AS n FROM trial_day WHERE challenger_version = %s", (v2,)).n[0]
check(r4["processed"] and r4["processed"][0] == s2["until"] and td > 0,
      f"6) 재개: {r4['processed'][0] if r4['processed'] else '-'}부터 처리, 대결 채점 {td}일, 끝 {r4['processed'][-1] if r4['processed'] else '-'}"
      f" (판단 대기 {r4['paused']})")

print("통과" if not fails else f"실패 {len(fails)}건")
sys.exit(bool(fails))
