"""공급기 DAG: 바깥 세상 역할. 원본을 틱(날짜)별로 잘라 s3://windfc/landing/에 보낸다 (windfc feed).

수동 실행. 값 days = 보낼 틱 수 (개발 중에는 며칠, 1년 재생은 366), interval = 틱 간격(초).
- interval = 0: days틱을 한 번에 보낸다. 끝나면 LANDING Asset 이벤트가 생겨 파이프라인 DAG가 실행된다
- interval > 0: 한 번에 하루치만 보내고(→ LANDING 이벤트), 실행 시작부터 interval초가 지나면 남은 days-1틱으로
  자신을 다시 실행한다. 시나리오의 "하루"를 일정한 간격으로 흘려보내는 방식 (계획서 5장 "재생 속도")
이어서 보낼 틱은 이미 있는 manifest로 정하므로 여러 번 나눠 실행해도 된다.
"""
import time
from datetime import datetime, timezone

from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.sdk import DAG, Param, task

from windfc_tasks import LANDING, LOCAL, windfc_pod

DAG_ID = "windfc_feed"

with DAG(
    dag_id=DAG_ID,
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    is_paused_upon_creation=False,
    max_active_runs=1,
    default_args={"executor": LOCAL},
    params={"days": Param(1, type="integer", minimum=1, description="보낼 틱(날짜) 수"),
            "interval": Param(0, type="integer", minimum=0, description="틱 간격(초). 0이면 한 번에 모두")},
    tags=["windfc"],
):
    feed = windfc_pod("feed", ["feed", "--days", "{{ 1 if params.interval else params.days }}"], outlets=[LANDING])

    @task.short_circuit
    def pace(params=None, dag_run=None) -> dict | None:
        """간격 공급이면 실행 시작부터 interval초까지 기다렸다가 남은 틱 수를 넘긴다 (없으면 끝)"""
        if not params["interval"] or params["days"] <= 1:
            return None
        wait = params["interval"] - (datetime.now(timezone.utc) - dag_run.start_date).total_seconds()
        if wait > 0:
            time.sleep(wait)
        return {"days": params["days"] - 1, "interval": params["interval"]}

    nxt = pace()
    feed >> nxt >> TriggerDagRunOperator(task_id="feed_next", trigger_dag_id=DAG_ID, logical_date=None, conf=nxt)
