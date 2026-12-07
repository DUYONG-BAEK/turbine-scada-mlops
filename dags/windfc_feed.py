"""공급기 DAG: 바깥 세상 역할. 원본을 틱(날짜)별로 잘라 s3://windfc/landing/에 보낸다 (windfc feed).

수동 실행. 값 days = 보낼 틱 수 (개발 중에는 며칠, 1년 재생은 366), interval = 틱 간격(초).
- interval = 0: days틱을 한 번에 보낸다. 끝나면 LANDING Asset 이벤트가 생겨 파이프라인 DAG가 실행된다
- interval > 0 (0.5.3): 첫 틱을 보내고(→ LANDING, 파이프라인이 시작됨) 나머지 days-1틱은 파드 하나에서 interval초 간격으로
  보낸다(끝나면 LANDING). 파이프라인 tick은 도착한 날을 이어서 처리하며 다음 날을 기다린다 (windfc_pipeline WAIT).
  시나리오의 "하루"를 일정한 간격으로 흘려보내는 방식 (계획서 5장 "재생 속도"). interval은 WAIT보다 짧게
이어서 보낼 틱은 이미 있는 manifest로 정하므로 여러 번 나눠 실행해도 된다.
"""
from datetime import datetime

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
    def has_rest(params=None) -> bool:
        """간격 공급이고 남은 틱이 있으면 나머지를 보낸다"""
        return bool(params["interval"]) and params["days"] > 1

    rest = windfc_pod("feed_rest", ["feed", "--days", "{{ params.days - 1 }}", "--interval", "{{ params.interval }}"],
                      outlets=[LANDING])

    feed >> has_rest() >> rest
