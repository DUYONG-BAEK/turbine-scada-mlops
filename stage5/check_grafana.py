"""stage5/verify.sh가 windfc 이미지 안에서 실행한다 (재생·check_serving.py 다음). Grafana 주소(인자, kubectl port-forward),
관리자 비밀번호(GRAFANA_PASSWORD), DB(WINDFC_DB_URL).

  python - GRAFANA_URL DASHBOARD_JSON

확인 (계획서 5장 "5단계 Grafana")
 1) Grafana 상태, 데이터 소스 windfc-pg(읽기 role)가 DB에 접속됨
 2) 배포된 대시보드 = git의 JSON (패널 제목·SQL)
 3) 패널마다 Grafana가 대시보드 기간(2018-09-01 ~ 2019-01-01)으로 SQL을 실행해 행이 나온다 (화면에 그릴 데이터가 있음)
 4) 표시 값 = DB에서 따로 계산한 값: 기간 NMAE(champion·기준선), 대결 행 수
"""
import base64
import json
import os
import sys
import urllib.error
import urllib.request

import pandas as pd

from windfc import db
from windfc.common import CAP_KW

URL, DASH = sys.argv[1].rstrip("/"), json.load(open(sys.argv[2]))
AUTH = "Basic " + base64.b64encode(f"admin:{os.environ['GRAFANA_PASSWORD']}".encode()).decode()
UID = "windfc-pg"
fail = 0


def check(cond, msg_ok, msg_bad):
    global fail
    print(f"OK    {msg_ok}" if cond else f"DIFF  {msg_bad}")
    fail |= not cond


def call(path, body=None):
    req = urllib.request.Request(f"{URL}{path}", data=None if body is None else json.dumps(body).encode(),
                                 headers={"Authorization": AUTH, "Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=60) as r:
            return r.status, json.loads(r.read())
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read() or b"null")


def ms(t):
    return str(int(pd.Timestamp(t).timestamp() * 1000))


# 1) 상태, 데이터 소스
code, h = call("/api/health")
check(code == 200 and h.get("database") == "ok", f"Grafana {h.get('version')} 상태 정상", f"/api/health {code} {h}")
code, ds = call(f"/api/datasources/uid/{UID}")
code2, dh = call(f"/api/datasources/uid/{UID}/health")
check(code == 200 and ds.get("user") == "windfc_ro" and code2 == 200 and dh.get("status") == "OK",
      f"데이터 소스 {UID} ({ds.get('type')}, {ds.get('user')}): {dh.get('message')}",
      f"데이터 소스 {code} {ds.get('user') if code == 200 else ds}, health {code2} {dh}")

# 2) 배포된 대시보드 = git
code, d = call(f"/api/dashboards/uid/{DASH['uid']}")
key = lambda dash: [(p["id"], p["title"], p["targets"][0]["rawSql"]) for p in dash["panels"]]  # noqa: E731
check(code == 200 and key(d["dashboard"]) == key(DASH), f"대시보드 '{DASH['title']}' = git ({len(DASH['panels'])}개 패널)",
      f"대시보드 {code}: {'git과 다름' if code == 200 else d}")

# 3) 패널마다 SQL 실행 (대시보드 기간)
frm, to = ms(DASH["time"]["from"]), ms(DASH["time"]["to"])
got = {}
for p in DASH["panels"]:
    q = {**p["targets"][0], "datasource": {"uid": UID}}
    code, r = call("/api/ds/query", {"from": frm, "to": to, "queries": [q]})
    res = (r or {}).get("results", {}).get("A", {})
    frames = res.get("frames", [])
    n = len(frames[0]["data"]["values"][0]) if frames and frames[0]["data"]["values"] else 0
    got[p["id"]] = frames[0] if frames else None
    check(code == 200 and not res.get("error") and n > 0, f"패널 '{p['title']}': {n}행",
          f"패널 '{p['title']}': HTTP {code}, {res.get('error') or r}")

# 4) 표시 값 = DB에서 따로 계산
with db.connect() as conn:
    a = pd.DataFrame(conn.execute("SELECT target_time, actual_kw FROM actual WHERE valid").fetchall(), columns=["t", "actual"])
    f = pd.DataFrame(conn.execute("SELECT target_time, pred_kw, base_kw FROM forecast WHERE role = 'champion'").fetchall(),
                     columns=["t", "pred", "base"])
    n_trial = conn.execute("SELECT count(*) FROM trial").fetchone()[0]
m = f.merge(a, on="t")
m = m[(m.t >= pd.Timestamp(DASH["time"]["from"])) & (m.t <= pd.Timestamp(DASH["time"]["to"]))]
want = {"champion": ((m.pred - m.actual).abs() / CAP_KW).mean() * 100,
        "기준선": ((m.base.astype(float) - m.actual).abs() / CAP_KW).mean() * 100}
fr = got.get(3)
shown = {fl["name"]: v[0] for fl, v in zip(fr["schema"]["fields"], fr["data"]["values"])} if fr else {}
check(shown.keys() == want.keys() and all(abs(shown[k] - want[k]) < 1e-9 for k in want),
      "기간 NMAE 표시 = DB에서 따로 계산: " + ", ".join(f"{k} {v:.2f}%" for k, v in want.items()),
      f"기간 NMAE 표시 {shown} ≠ 계산 {want}")
fr = got.get(5)
n_shown = len(fr["data"]["values"][0]) if fr else 0
check(n_shown == n_trial, f"대결 표 {n_shown}행 = DB trial {n_trial}행", f"대결 표 {n_shown}행 ≠ DB {n_trial}행")
sys.exit(fail)
