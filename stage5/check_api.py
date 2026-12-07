"""stage5/verify.sh가 windfc 이미지 안에서 실행한다 (재생·check_serving.py 다음). DB(WINDFC_DB_URL), MLflow(MLFLOW_TRACKING_URI),
저장소(WINDFC_STORE), API 주소(인자, kubectl port-forward).

  python - API_URL WAIT_S

확인 (계획서 5장 "windfc 0.6.0 API")
 1) API가 들고 있는 champion(버전·run_id) = MLflow alias (WAIT_S초까지 기다림. 확인 주기 10초)
 2) curl 응답 = 같은 날 DB champion 예측: 지금 champion이 예측한 마지막 대상일 (LightGBM·기준선·GFS 회차, 값까지 같음)
 3) 적재되지 않은 날 404, 날짜 형식 422
 4) 롤백: alias를 첫 champion(운영 시작 모델)으로 옮기면 API가 그 버전으로 바뀌고, 그 모델이 champion이던 첫날의 응답 = DB
 5) alias를 지우면 503
 끝나면(실패해도) alias를 원래 버전으로 되돌리고 API가 따라왔는지 확인한다. check_serving.py ③(현재 alias)이 다음에도 통과하게
alias는 MlflowClient로 직접 옮긴다 (windfc champion 명령은 버전 태그 champion_reason을 남겨 재생 기록을 바꾼다)
"""
import json
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

import pandas as pd
from mlflow import MlflowClient

from windfc import db, ingest, registry
from windfc.store import Store

API, WAIT = sys.argv[1].rstrip("/"), float(sys.argv[2])
client = MlflowClient()
fail = 0


def check(cond, msg_ok, msg_bad):
    global fail
    print(f"OK    {msg_ok}" if cond else f"DIFF  {msg_bad}")
    fail |= not cond


def get(path, **params):
    url = f"{API}{path}" + (f"?{urllib.parse.urlencode(params)}" if params else "")
    try:
        with urllib.request.urlopen(url, timeout=30) as r:
            return r.status, json.loads(r.read())
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read() or b"null")


def wait_model(version, run_id):
    """API의 /model이 (version, run_id)가 될 때까지. 걸린 초, 시간 안에 안 되면 None"""
    t0 = time.monotonic()
    while time.monotonic() - t0 < WAIT:
        m = get("/model")[1]
        if (m["version"], m["run_id"]) == (version, run_id):
            return time.monotonic() - t0
        time.sleep(1)
    return None


def db_day(day):
    """그날 DB champion 예측 → API 응답과 같은 모양"""
    lo = pd.Timestamp(day, tz="UTC")
    with db.connect() as conn:
        rows = conn.execute("SELECT target_time, model_version, pred_kw, base_kw, gfs_init_time FROM forecast "
                            "WHERE role = 'champion' AND target_time >= %s AND target_time < %s ORDER BY target_time",
                            (lo, lo + pd.Timedelta(days=1))).fetchall()
    return {"model_version": rows[0][1] if rows else None, "gfs_init_time": rows[0][4].isoformat() if rows else None,
            "forecast": [{"target_time": r[0].isoformat(), "pred_kw": r[2], "base_kw": r[3]} for r in rows]}


def same_as_db(day, version, run_id):
    code, r = get("/forecast", date=day)
    want = db_day(day)
    ok = (code == 200 and len(want["forecast"]) == 8 and r["model_version"] == want["model_version"] == version
          and r["run_id"] == run_id and r["gfs_init_time"] == want["gfs_init_time"] and r["forecast"] == want["forecast"])
    diff = sum(a != b for a, b in zip(r.get("forecast", []), want["forecast"])) if code == 200 else "-"
    return ok, f"HTTP {code}, API v{r.get('model_version') if code == 200 else '-'}, DB v{want['model_version']}, 다른 구간 {diff}"


# 1) 들고 있는 champion = alias
mv = registry.champion_model_version()
orig_v, orig_run = int(mv.version), mv.run_id
t = wait_model(orig_v, orig_run)
check(t is not None, f"API champion = alias v{orig_v} (run {orig_run[:8]}, {t and round(t)}초 안에 확인)",
      f"API {get('/model')[1]} ≠ alias v{orig_v} run {orig_run} ({WAIT:g}초)")

# 2) 응답 = DB (지금 champion이 예측한 마지막 대상일)
with db.connect() as conn:
    last = conn.execute("SELECT max(target_time)::date FROM forecast WHERE role = 'champion' AND model_version = %s",
                        (orig_v,)).fetchone()[0]
ok, info = same_as_db(f"{last}", orig_v, orig_run) if last else (False, "지금 champion의 예측이 DB에 없음")
check(ok, f"curl /forecast?date={last} = 같은 날 DB champion 예측 (8구간, LightGBM·기준선·GFS 회차)", f"{last}: {info}")

# 3) 적재되지 않은 날, 형식 오류
last_date = json.loads(Store().get(ingest.STATE))["last_date"]
none_day = f"{pd.Timestamp(last_date) + pd.Timedelta(days=2):%Y-%m-%d}"  # 전날(last + 1) 회차는 적재된 적이 없다
codes = (get("/forecast", date=none_day)[0], get("/forecast", date="2018-13-01")[0])
check(codes == (404, 422), f"적재 안 된 회차({none_day} 대상) 404, 날짜 형식 422", f"{codes}")

try:
    # 4) 롤백: 첫 champion으로
    with db.connect() as conn:
        first_day, first_v = conn.execute("SELECT target_time::date, model_version FROM forecast WHERE role = 'champion' "
                                          "ORDER BY target_time LIMIT 1").fetchone()
    if first_v == orig_v:
        print(f"참고  운영 중 승격이 없어 첫 champion v{first_v} = 지금 champion: 롤백 확인 건너뜀")
        fail = 1
    else:
        first_run = client.get_model_version(registry.NAME, str(first_v)).run_id
        client.set_registered_model_alias(registry.NAME, registry.CHAMPION, str(first_v))
        t = wait_model(first_v, first_run)
        ok, info = same_as_db(f"{first_day}", first_v, first_run) if t is not None else (False, "API가 바뀌지 않음")
        check(ok, f"롤백 alias v{orig_v} → v{first_v}: {t and round(t)}초 안에 API 반영 (재배포 없음), "
                  f"{first_day} 응답 = 그날 DB champion 예측", f"롤백: {info}")

    # 5) alias 없음
    client.delete_registered_model_alias(registry.NAME, registry.CHAMPION)
    t = wait_model(None, None)
    code = get("/forecast", date=f"{last}")[0]
    check(t is not None and code == 503, f"alias 삭제: {t and round(t)}초 안에 모델 내려놓음, /forecast 503",
          f"alias 삭제 후 /model {get('/model')[1]}, /forecast {code}")
finally:
    client.set_registered_model_alias(registry.NAME, registry.CHAMPION, str(orig_v))
    t = wait_model(orig_v, orig_run)
    check(t is not None and registry.champion_version() == orig_v,
          f"alias를 원래 v{orig_v}로 되돌림, API도 v{orig_v} ({t and round(t)}초)", f"되돌리기 실패: API {get('/model')[1]}")
sys.exit(fail)
