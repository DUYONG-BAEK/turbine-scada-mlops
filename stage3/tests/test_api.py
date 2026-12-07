"""windfc 0.6.0 API 로컬 테스트 (가짜 데이터, file:// 저장소).
MLflow 서버(MLFLOW_TRACKING_URI)와 stage5/schema.sql을 적용한 Postgres DB(WINDFC_DB_URL)가 필요하다.
테스트가 등록 모델 windfc-lgbm을 지우고 DB forecast·trial 테이블을 비운다 (개발용 서버에서만 실행).

MLFLOW_TRACKING_URI=http://127.0.0.1:<포트> WINDFC_DB_URL=postgresql://... python -I stage3/tests/test_api.py $PWD/stage3

확인 (계획서 5장 "windfc 0.6.0 API")
 1) champion이 없으면 503
 2) 응답 = 같은 날 배치 forecast가 DB에 쓴 champion 예측 = 모델 파일로 predict 명령 경로에서 만든 예측 (LightGBM, 기준선)
 3) alias를 옮기면 새 버전, 되돌리면(롤백) 이전 응답과 같다
 4) MLflow에 닿지 않으면 들고 있던 모델로 계속 응답
 5) 등록 모델을 지우고 다시 등록해 같은 버전 번호(v1)가 다른 모델일 때 run_id로 알아채고 다시 불러온다 (--reset 뒤)
 6) alias가 없어지면 503, 전날 GFS가 없으면 404, 날짜 형식이 틀리면 422
 7) 확인 주기 0.5초로 띄우면 alias 변경을 저절로 따라간다
"""
import json
import os
import sys
import tempfile
import time
from pathlib import Path

import numpy as np
import pandas as pd

sys.path.insert(0, sys.argv[1])
ROOT = Path(tempfile.mkdtemp(prefix="windfc-api-"))
os.environ["WINDFC_STORE"] = f"file://{ROOT}/store"
os.environ["MLFLOW_HTTP_REQUEST_MAX_RETRIES"] = "0"  # 4)에서 죽은 주소로 바꿨을 때 바로 실패하게
os.environ["MLFLOW_HTTP_REQUEST_TIMEOUT"] = "5"
import mlflow  # noqa: E402
from fastapi.testclient import TestClient  # noqa: E402
from mlflow import MlflowClient  # noqa: E402

from windfc import api, db, feed, ingest, merge, model, registry, serving, table  # noqa: E402
from windfc.store import Store  # noqa: E402

rng = np.random.default_rng(5)
fails = []


def check(ok: bool, msg: str) -> None:
    print(("PASS  " if ok else "FAIL  ") + msg)
    if not ok:
        fails.append(msg)


# ---------- 가짜 데이터 2018-01-01 ~ 05-02 → 병합·테이블, 모델 두 개 (A: 1~3월, B: 1~4월)
d = ROOT / "work"
d.mkdir()
ts = pd.date_range("2018-01-01", "2018-05-02 23:50", freq="10min")
wind = rng.uniform(0, 20, len(ts))
theo = np.clip((wind - 3) * 400, 0, 3600)
pd.DataFrame({"Date/Time": ts.strftime("%d %m %Y %H:%M"), "LV ActivePower (kW)": (theo * rng.uniform(0.8, 1.0, len(ts))).round(6),
              "Wind Speed (m/s)": wind.round(6), "Theoretical_Power_Curve (KWh)": theo.round(6),
              "Wind Direction (°)": rng.uniform(0, 360, len(ts)).round(6)}).to_csv(d / "T1.csv", index=False)
gfs = pd.DataFrame([{"init_time": i, "valid_time": i + pd.Timedelta(hours=h), "lead_h": h,
                     **{c: rng.uniform(1, 12) for c in table.GFS_VARS}, **{c: rng.uniform(0, 360) for c in table.GFS_DIRS}}
                    for i in pd.date_range("2017-12-31 12:00", "2018-05-02 12:00", freq="D") for h in range(12, 37, 3)])
gfs.to_csv(d / "gfs.csv", index=False)
tt = pd.date_range("2018-01-01", "2018-05-02 23:00", freq="h")
pd.DataFrame({"time": tt, "wind_speed_100m": rng.uniform(0, 15, len(tt)),
              "wind_direction_100m": rng.uniform(0, 360, len(tt))}).to_csv(d / "era5.csv", index=False)
merge.main(d / "T1.csv", d / "era5.csv", d / "gfs.csv", d / "merged.csv")
table.main(d / "merged.csv", d / "gfs.csv", d / "table.csv")
for name, until in [("A", "2018-04-01"), ("B", "2018-05-01")]:
    model.train(d / "table.csv", until, d / f"{name}.txt", d / f"{name}.json")

# 저장소: 대상일 4/15의 입력 = 4/14 틱의 GFS 회차 (ingest가 raw/에 두는 것과 같은 형식: 원본 헤더 + 그날 줄)
st = Store()
header, by_tick = feed.split("gfs", (d / "gfs.csv").read_bytes())
TICK, TARGET = pd.Timestamp("2018-04-14"), "2018-04-15"
st.put(f"raw/gfs/{TICK:%Y-%m-%d}.csv", header + b"".join(by_tick[TICK]))
st.put(ingest.STATE, json.dumps({"last_date": f"{TICK:%Y-%m-%d}"}).encode())
(d / "gfs_tick.csv").write_bytes(header + b"".join(by_tick[TICK]))


def expected(name: str) -> pd.DataFrame:
    """모델 파일로 predict 명령 경로 (0.4.0에서 테이블 경로와 같음을 확인한 경로)"""
    model.predict(table.from_gfs(d / "gfs_tick.csv"), d / f"{name}.txt", TARGET, "2018-04-16", d / f"exp_{name}.csv",
                  d / f"{name}.json")
    return pd.read_csv(d / f"exp_{name}.csv")


def same_as(resp: dict, e: pd.DataFrame) -> bool:
    f = resp["forecast"]
    return (len(f) == len(e) == 8
            and [pd.Timestamp(x["target_time"]).tz_convert(None) for x in f] == list(pd.to_datetime(e.t))
            and [x["pred_kw"] for x in f] == e.pred_kw.tolist()
            and [x["base_kw"] for x in f] == e.base_kw.tolist())


client = MlflowClient()
try:
    client.delete_registered_model(registry.NAME)
except Exception:
    pass
with db.connect() as conn:
    conn.execute("TRUNCATE trial_day, trial, forecast, actual")

app = api.create_app(refresh_s=3600, store=st)  # 확인은 테스트가 직접 refresh()로 (7)만 자동 확인)
champ = app.state.champion
with TestClient(app) as http:
    time.sleep(0.5)  # 시작 직후 확인 한 번
    get = lambda date: http.get("/forecast", params={"date": date})  # noqa: E731

    # 1) champion 없음 (등록 모델도 없음)
    check(http.get("/model").json()["version"] is None and get(TARGET).status_code == 503 and champ.check_error is None,
          "등록 모델 없음: /model version null, /forecast 503 (MLflow가 '없음'이라고 답한 것으로 구분)")
    vA = registry.register(d / "table.csv", d / "A.txt", "2018-04-01", d / "A.json")
    champ.refresh()
    check(champ.current is None and get(TARGET).status_code == 503, f"v{vA} 등록, alias 없음: 503")

    # 2) champion = A → 응답 = 배치 forecast의 DB 행 = predict 경로
    registry.set_champion(vA, "테스트")
    champ.refresh()
    rA = get(TARGET).json()
    serving.forecast()
    with db.connect() as conn:
        rows = conn.execute("SELECT target_time, model_version, pred_kw, base_kw, gfs_init_time FROM forecast "
                            "WHERE role = 'champion' ORDER BY target_time").fetchall()
    check(len(rows) == 8 and [(r[0].isoformat(), r[1], r[2], r[3]) for r in rows]
          == [(x["target_time"], rA["model_version"], x["pred_kw"], x["base_kw"]) for x in rA["forecast"]]
          and rows[0][4].isoformat() == rA["gfs_init_time"],
          f"응답 = 같은 날 DB champion 예측 (v{rA['model_version']}, 8구간, 기준선 포함, GFS {rA['gfs_init_time']})")
    eA = expected("A")
    check(same_as(rA, eA), "응답 = predict 경로 (모델 파일 A)")
    runA = rA["run_id"]

    # 3) 승격(alias 이동) → B, 롤백 → A
    vB = registry.register(d / "table.csv", d / "B.txt", "2018-05-01", d / "B.json")
    registry.set_champion(vB, "테스트")
    champ.refresh()
    rB = get(TARGET).json()
    eB = expected("B")
    check(rB["model_version"] == vB and same_as(rB, eB) and not same_as(rB, eA), f"alias → v{vB}: 응답 = 모델 B, A와 다름")
    registry.set_champion(vA, "테스트 롤백")
    champ.refresh()
    check(get(TARGET).json() == rA, f"롤백 alias → v{vA}: 응답이 처음 v{vA} 응답과 같다")

    # 4) MLflow에 닿지 않음 → 들고 있던 모델 유지
    uri = mlflow.get_tracking_uri()
    mlflow.set_tracking_uri("http://127.0.0.1:9")
    champ.refresh()
    mlflow.set_tracking_uri(uri)
    r = get(TARGET)
    check(champ.check_error is not None and r.status_code == 200 and r.json()["run_id"] == runA
          and http.get("/model").json()["check_error"] is not None,
          f"MLflow 연결 실패: v{vA} 유지·응답 200, /model에 오류 표시 ({champ.check_error[:60]}…)")

    # 5) --reset 흉내: 등록 모델을 지우고 B를 다시 등록 → 같은 v1, 다른 run_id
    client.delete_registered_model(registry.NAME)
    v_new = registry.register(d / "table.csv", d / "B.txt", "2018-05-01", d / "B.json")
    registry.set_champion(v_new, "테스트 reset 뒤")
    champ.refresh()
    r = get(TARGET).json()
    check(v_new == vA and r["model_version"] == vA and r["run_id"] != runA and same_as(r, eB),
          f"reset 뒤 같은 번호 v{v_new}, 다른 run_id → 다시 불러옴 (응답 = 모델 B)")

    # 6) alias 없음 503, GFS 없음 404, 형식 오류 422
    client.delete_registered_model_alias(registry.NAME, registry.CHAMPION)
    champ.refresh()
    check(champ.current is None and get(TARGET).status_code == 503, "alias 삭제: 내려놓고 503")
    registry.set_champion(v_new, "테스트")
    champ.refresh()
    codes = (get("2018-04-20").status_code, get("2018-13-01").status_code, http.get("/health").status_code)
    check(codes == (404, 422, 200), f"전날 GFS 없음 404, 날짜 형식 422, /health 200: {codes}")

# 7) 확인 주기 0.5초: alias 변경을 저절로 따라간다
vC = registry.register(d / "table.csv", d / "A.txt", "2018-04-01", d / "A.json")


def wait_version(http, v, limit=5.0):
    t0 = time.monotonic()
    while time.monotonic() - t0 < limit:
        if http.get("/model").json()["version"] == v:
            return time.monotonic() - t0
        time.sleep(0.1)
    return None


with TestClient(api.create_app(refresh_s=0.5, store=st)) as http:
    t1 = wait_version(http, v_new)
    registry.set_champion(vC, "테스트")
    t2 = wait_version(http, vC)
    check(t1 is not None and t2 is not None and same_as(http.get("/forecast", params={"date": TARGET}).json(), eA),
          f"주기 0.5초: 시작 후 v{v_new} {t1 and round(t1, 2)}초, alias → v{vC} 후 {t2 and round(t2, 2)}초에 반영")

print("모든 테스트 통과" if not fails else f"실패 {len(fails)}개")
sys.exit(1 if fails else 0)
