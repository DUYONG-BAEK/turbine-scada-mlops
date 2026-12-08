"""7단계 검증에서 사람 역할: Airflow API로 HITL 태스크에 답한다. 호스트 python3 (표준 라이브러리만).

python3 stage7/hitl.py <Airflow URL> <dag_id> <dag_run_id> <task_id> <선택지>   (비밀번호: 환경변수 AIRFLOW_PASSWORD)
  종료 코드 0: 답함 (질문 제목·본문과 답을 출력), 3: 아직 답을 기다리는 상태가 아님 (나중에 다시)
python3 stage7/hitl.py <Airflow URL> <dag_id> --delete-runs
  그 DAG의 실행 기록을 모두 지운다 (verify.sh inject --reset. 실행 중인 것이 있으면 지우지 않고 실패)
Airflow 3.2 API: GET  /api/v2/dags/{dag}/dagRuns/{run}/hitlDetails
                 PATCH /api/v2/dags/{dag}/dagRuns/{run}/taskInstances/{task}/-1/hitlDetails {"chosen_options": [...]}
                 GET  /api/v2/dags/{dag}/dagRuns, DELETE /api/v2/dags/{dag}/dagRuns/{run}
토큰: FAB auth manager POST /auth/token {username, password}
"""
import json
import os
import sys
import urllib.error
import urllib.parse
import urllib.request

base, dag = sys.argv[1].rstrip("/"), sys.argv[2]


def call(method, path, body=None, token=None):
    req = urllib.request.Request(base + path, method=method, data=None if body is None else json.dumps(body).encode(),
                                 headers={"Content-Type": "application/json",
                                          **({"Authorization": f"Bearer {token}"} if token else {})})
    try:
        with urllib.request.urlopen(req, timeout=30) as r:
            return r.status, json.loads(r.read() or b"{}")
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode(errors="replace")[:500]


code, tok = call("POST", "/auth/token", {"username": os.environ.get("AIRFLOW_USER", "admin"),
                                         "password": os.environ["AIRFLOW_PASSWORD"]})
if code not in (200, 201):
    sys.exit(f"토큰 실패 HTTP {code}: {tok}")
token = tok["access_token"]
q = urllib.parse.quote

if sys.argv[3] == "--delete-runs":
    code, r = call("GET", f"/api/v2/dags/{q(dag)}/dagRuns?limit=100", token=token)
    if code != 200:
        sys.exit(f"dagRuns HTTP {code}: {r}")
    runs = r["dag_runs"]
    if len(runs) < r["total_entries"]:
        sys.exit(f"실행 기록 {r['total_entries']}개: 한 번에 100개까지만 지운다")
    busy = [x["dag_run_id"] for x in runs if x["state"] in ("queued", "running")]
    if busy:
        sys.exit(f"실행 중이라 지우지 않음: {busy}")
    for x in runs:
        code, r = call("DELETE", f"/api/v2/dags/{q(dag)}/dagRuns/{q(x['dag_run_id'])}", token=token)
        if code != 204:
            sys.exit(f"{x['dag_run_id']} 삭제 HTTP {code}: {r}")
    print(f"{dag} 실행 기록 {len(runs)}개 삭제: {[x['dag_run_id'] for x in runs]}")
    sys.exit(0)

run, task, option = sys.argv[3:6]
code, r = call("GET", f"/api/v2/dags/{q(dag)}/dagRuns/{q(run)}/hitlDetails", token=token)
if code == 404:
    sys.exit(3)
if code != 200:
    sys.exit(f"hitlDetails HTTP {code}: {r}")
mine = [h for h in r["hitl_details"] if h["task_instance"]["task_id"] == task]
if not mine or mine[0]["response_received"]:
    sys.exit(3)
h = mine[0]
if option not in h["options"]:
    sys.exit(f"선택지 {option!r} 없음: {h['options']}")
print(f"질문: {h['subject']}\n{h.get('body') or ''}\n선택지: {h['options']}")
code, r = call("PATCH", f"/api/v2/dags/{q(dag)}/dagRuns/{q(run)}/taskInstances/{q(task)}/-1/hitlDetails",
               {"chosen_options": [option]}, token)
if code != 200:
    sys.exit(f"답 실패 HTTP {code}: {r}")
print(f"답: {r['chosen_options']} (응답자 {r['responded_by']['name']}, {r['responded_at']})")
