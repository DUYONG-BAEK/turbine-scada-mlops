"""5단계 API (0.6.0): 요청이 오면 GFS 회차와 지금의 champion 모델로 바로 예측한다 (실시간 추론 경로, 계획서 5장).

  GET /forecast?date=YYYY-MM-DD  대상일 8구간. 입력은 전날 12 UTC GFS 회차(raw/gfs/<전날>.csv), 모델은 지금의 champion.
                                 피처·예측은 배치 forecast와 같은 함수(serving.day_rows, predict_day)
                                 503: champion 없음, 404: 그 회차가 아직 적재되지 않음(또는 데이터 범위 밖), 422: 날짜 형식
  GET /model                     들고 있는 champion(버전, run_id, 불러온 시각)과 마지막 alias 확인 결과
  GET /health                    프로세스 생존 (k8s 프로브)
  GET /metrics                   (0.7.0) Prometheus 지표: 사람 판단 대기, 마지막 리포트의 28일 신호·참고 드리프트 (DB 읽기 role)
  POST /alerts                   (0.7.0) Alertmanager 웹훅: 판단 대기 알림이면 Airflow windfc_decision DAG를 실행한다
                                 (run_id decision-<날짜>라 알림이 반복돼도 한 번. Airflow 토큰은 사용자·비밀번호로 받는다)

지난 날짜도 지금의 champion으로 다시 계산한다. 그날 실제로 쓰인 예측(그날의 champion)은 DB forecast 테이블에 있다.

alias 확인 (계획서 5장 "API의 모델 교체")
- REFRESH초마다 champion alias를 조회해 run_id가 바뀌었으면 다시 불러온다. 버전 번호가 아니라 run_id로 비교한다:
  stage5/verify.sh --reset은 등록 모델을 지우므로 다음 재생의 버전 번호가 v1부터 다시 시작한다 (같은 번호, 다른 모델)
- alias가 없으면(MLflow가 "없음"이라고 답함) 모델을 내려놓고 503. MLflow에 닿지 않으면 들고 있던 모델로 계속 응답한다
- 응답마다 모델 버전·run_id를 넣는다. 검증은 이 값이 alias와 같아질 때까지 기다린다 (정해진 시간을 기다리지 않음)
"""
import datetime as dt
import json
import os
import threading
import time
import traceback
from dataclasses import dataclass

import urllib.error
import urllib.request

import pandas as pd
from fastapi import FastAPI, HTTPException
from fastapi.responses import PlainTextResponse

from . import registry, serving
from .store import Store


@dataclass(frozen=True)
class Loaded:
    version: int
    run_id: str
    booster: object
    curve: object
    loaded_at: str


def now() -> str:
    return dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds")


class Champion:
    """들고 있는 champion. 요청은 current를 한 번 읽어 쓰고, 교체는 참조를 한 번에 바꾼다 (요청 중간에 모델이 섞이지 않음)"""

    def __init__(self):
        self.current: Loaded | None = None
        self.checked_at: str | None = None
        self.check_error: str | None = None

    def refresh(self) -> None:
        try:
            mv = registry.champion_model_version()
        except Exception as e:  # MLflow에 닿지 않음: 들고 있는 모델 유지
            self.check_error = f"{type(e).__name__}: {str(e)[:200]}"
            print(f"alias 확인 실패, v{self.current and self.current.version} 유지: {self.check_error}", flush=True)
            return
        self.checked_at, self.check_error = now(), None
        cur = self.current
        if mv is None:
            if cur is not None:
                print(f"champion alias 없음: v{cur.version} 내려놓음", flush=True)
            self.current = None
            return
        if cur is not None and cur.run_id == mv.run_id:
            return
        try:
            booster, curve = serving.load_version(int(mv.version))
        except Exception as e:  # 불러오기 실패: 다음 확인에서 다시
            self.check_error = f"v{mv.version} 불러오기 실패 {type(e).__name__}: {str(e)[:200]}"
            print(self.check_error, flush=True)
            return
        self.current = Loaded(int(mv.version), mv.run_id, booster, curve, now())
        print(f"champion 불러옴: v{mv.version} run {mv.run_id} (이전 {cur and f'v{cur.version} run {cur.run_id}'})",
              flush=True)

    def loop(self, every: float) -> None:
        while True:
            try:
                self.refresh()
            except Exception:  # 확인 스레드가 죽으면 교체가 멈춘다
                traceback.print_exc()
            time.sleep(every)


ALERT = "WindfcDecisionPending"  # stage7/k8s/alert.yaml 알림 규칙 이름
DECISION_DAG = "windfc_decision"


def metrics_text() -> str:
    """판단 대기와 마지막 리포트 (Prometheus 텍스트 형식). DB는 WINDFC_DB_URL (클러스터에서는 읽기 role windfc_ro)"""
    from . import db, report
    with db.connect() as conn:
        p = report.pending(conn)
        last = conn.execute("SELECT day, signal, resid_drift FROM daily_report ORDER BY day DESC LIMIT 1").fetchone()
    num = lambda v: "NaN" if v is None else repr(float(v))  # noqa: E731
    out = ["# HELP windfc_decision_pending 1 = 재학습 판단 대기 (label day: 신호가 기준을 넘은 날, signal: 28일 풍속 몫 %p)",
           "# TYPE windfc_decision_pending gauge"]
    if p is None:
        out.append("windfc_decision_pending 0")
    else:
        out.append(f'windfc_decision_pending{{day="{p[0]}",signal="{p[1]:.2f}"}} 1')
    out += ["# HELP windfc_signal_pct 마지막 리포트의 최근 28일 풍속 예측 몫 평균 (설비용량 대비 %)",
            "# TYPE windfc_signal_pct gauge", f"windfc_signal_pct {num(last and last[1])}",
            "# HELP windfc_resid_drift 참고: 최근 14일 (터빈 풍속 - GFS 풍속) Evidently 정규화 Wasserstein",
            "# TYPE windfc_resid_drift gauge", f"windfc_resid_drift {num(last and last[2])}",
            "# HELP windfc_report_day_seconds 마지막 리포트 날짜 (UNIX 초, 시나리오 시각)",
            "# TYPE windfc_report_day_seconds gauge",
            f"windfc_report_day_seconds {num(last and pd.Timestamp(last[0]).timestamp())}"]
    return "\n".join(out) + "\n"


def _post(url: str, body: dict, token: str | None = None) -> tuple[int, dict]:
    headers = {"Content-Type": "application/json", **({"Authorization": f"Bearer {token}"} if token else {})}
    req = urllib.request.Request(url, data=json.dumps(body).encode(), headers=headers, method="POST")
    try:
        with urllib.request.urlopen(req, timeout=30) as r:
            return r.status, json.loads(r.read() or b"{}")
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read() or b"{}")


def trigger_decision(day: str) -> str:
    """windfc_decision DAG 실행 (AIRFLOW_URL, AIRFLOW_USER, AIRFLOW_PASSWORD). 이미 있으면 already"""
    base = os.environ["AIRFLOW_URL"].rstrip("/")
    code, tok = _post(f"{base}/auth/token", {"username": os.environ["AIRFLOW_USER"],
                                            "password": os.environ["AIRFLOW_PASSWORD"]})
    if code not in (200, 201):
        raise RuntimeError(f"Airflow 토큰 실패 HTTP {code}: {tok}")
    code, r = _post(f"{base}/api/v2/dags/{DECISION_DAG}/dagRuns",
                    {"dag_run_id": f"decision-{day}", "logical_date": None, "conf": {"day": day}}, tok["access_token"])
    if code == 409:
        return "already"
    if code not in (200, 201):
        raise RuntimeError(f"{DECISION_DAG} 실행 실패 HTTP {code}: {r}")
    return "triggered"


def create_app(refresh_s: float, store: Store | None = None) -> FastAPI:
    champ = Champion()
    st = store or Store()

    async def lifespan(app):
        threading.Thread(target=champ.loop, args=(refresh_s,), daemon=True, name="alias-refresh").start()
        yield

    app = FastAPI(title="windfc", lifespan=lifespan)
    app.state.champion = champ

    @app.get("/health")
    def health():
        return {"status": "ok"}

    @app.get("/metrics", response_class=PlainTextResponse)
    def metrics():
        return metrics_text()

    @app.post("/alerts")
    def alerts(payload: dict):
        """Alertmanager 웹훅 (stage5/kps-values.yaml receiver windfc-decision)"""
        days = sorted({a["labels"]["day"] for a in payload.get("alerts", [])
                       if a.get("status") == "firing" and a.get("labels", {}).get("alertname") == ALERT
                       and "day" in a["labels"]})
        out = {}
        for d in days:
            try:
                out[d] = trigger_decision(d)
            except Exception as e:  # Alertmanager가 다시 보내도록 실패로 답한다
                print(f"판단 DAG 실행 실패 {d}: {e}", flush=True)
                raise HTTPException(502, f"{d}: {e}")
            print(f"알림 {d}: {DECISION_DAG} {out[d]}", flush=True)
        return out

    @app.get("/model")
    def model_info():
        c = champ.current
        return {"version": c and c.version, "run_id": c and c.run_id, "loaded_at": c and c.loaded_at,
                "refresh_s": refresh_s, "checked_at": champ.checked_at, "check_error": champ.check_error}

    @app.get("/forecast")
    def forecast(date: dt.date):
        c = champ.current
        if c is None:
            raise HTTPException(503, "champion이 없습니다 (운영 시작 전이거나 alias가 없음)")
        target = pd.Timestamp(date)
        prev = f"{target - pd.Timedelta(days=1):%Y-%m-%d}"
        gfs = st.get(f"raw/gfs/{prev}.csv")
        if gfs is None:
            raise HTTPException(404, f"{prev} 12 UTC GFS 회차가 적재되지 않았습니다")
        rows = serving.day_rows(gfs, target)
        pred, base = serving.predict_day(rows, c.booster, c.curve)
        return {
            "target_date": f"{target:%Y-%m-%d}",
            "model_version": c.version,
            "run_id": c.run_id,
            "gfs_init_time": rows.gfs_init_time.iloc[0].tz_localize("UTC").isoformat(),
            "forecast": [{"target_time": t.tz_localize("UTC").isoformat(), "pred_kw": float(p),
                          "base_kw": None if b is None or pd.isna(b) else float(b)}
                         for t, p, b in zip(rows.t, pred, base)],
        }

    return app


def main(host: str, port: int, refresh_s: float) -> None:
    import uvicorn
    uvicorn.run(create_app(refresh_s), host=host, port=port)
