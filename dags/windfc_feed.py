"""공급기 DAG: 바깥 세상 역할. 원본을 틱(날짜)별로 잘라 s3://windfc/landing/에 보낸다 (windfc feed).

수동 실행. 값 days = 보낼 틱 수 (개발 중에는 며칠, 1년 재생은 366). 끝나면 LANDING Asset 이벤트가 생겨
파이프라인 DAG가 실행된다. 이어서 보낼 틱은 이미 있는 manifest로 정하므로 여러 번 나눠 실행해도 된다.
"""
from datetime import datetime

from airflow.sdk import DAG, Param

from windfc_tasks import LANDING, windfc_pod

with DAG(
    dag_id="windfc_feed",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    is_paused_upon_creation=False,
    max_active_runs=1,
    params={"days": Param(1, type="integer", minimum=1, description="보낼 틱(날짜) 수")},
    tags=["windfc"],
):
    windfc_pod("feed", ["feed", "--days", "{{ params.days }}"], outlets=[LANDING])
