"""파이프라인 DAG: 수집 → 검증 → 학습 → 평가 → 레지스트리 등록 (계획서 6장 4단계).

공급기가 보낸 LANDING Asset 이벤트로 실행된다.
1. ingest: 미처리 날짜를 날짜 순서대로 검증·적재. 학습할 월말에서 멈추고 결과(train_until 등)를 XCom으로 넘긴다
2. 학습할 달이면: prepare(병합·테이블) → train → register(MLflow, challenger) → evaluate_prev(직전 버전의 지난달 성적)
   아니면 학습 태스크들은 건너뛴다
3. 남은 날짜가 있으면 이 DAG를 다시 실행한다 (한 번에 학습 하나 → 학습 순서 보장). 학습이 실패하면 다시 실행하지 않는다
max_active_runs=1: 실행이 겹치지 않고 다음 실행은 앞 실행이 끝난 뒤에 시작한다.
"""
from datetime import datetime

from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.sdk import DAG, task

from windfc_tasks import LANDING, windfc_pod

DAG_ID = "windfc_pipeline"
U = "{{ ti.xcom_pull(task_ids='ingest')['train_until'] }}"  # 학습 기준일 (YYYY-MM-DD)
TABLE = f"train/{U}/table_3h.csv"                           # prepare가 올린 테이블
MODEL = f"train/{U}/lgbm.txt"                               # train이 올린 모델 파일

with DAG(
    dag_id=DAG_ID,
    schedule=[LANDING],
    start_date=datetime(2026, 1, 1),
    catchup=False,
    is_paused_upon_creation=False,
    max_active_runs=1,
    tags=["windfc"],
):
    ingest = windfc_pod("ingest", ["ingest", "--stop-at-month-end", "--result", "/airflow/xcom/return.json"],
                        do_xcom_push=True)

    @task.short_circuit(ignore_downstream_trigger_rules=False)
    def has_training(result: dict) -> bool:
        """학습할 달이 아니면 학습 태스크만 건너뛴다 (아래 has_more는 계속 실행)"""
        print(f"적재 결과: {result}")
        return bool(result["train_until"])

    prepare = windfc_pod("prepare", ["prepare", "--until", U])
    train = windfc_pod("train", [
        "--get", f"{TABLE}=archive/table_3h.csv", "--put", f"models/lgbm.txt={MODEL}",
        "--", "train", "--until", U, "--model", "models/lgbm.txt"], s3run=True)
    register = windfc_pod("register", [
        "--get", f"{TABLE}=archive/table_3h.csv", "--get", f"{MODEL}=models/lgbm.txt",
        "--", "register", "--until", U, "--model", "models/lgbm.txt"], s3run=True)
    evaluate_prev = windfc_pod("evaluate_prev", [
        "--get", f"{TABLE}=archive/table_3h.csv", "--", "evaluate-prev", "--until", U], s3run=True)

    @task.short_circuit(trigger_rule="none_failed")
    def has_more(result: dict) -> bool:
        """적재할 날짜가 남았으면 다시 실행. 학습 태스크가 실패했으면 이 태스크는 실행되지 않는다"""
        return result["pending_left"] > 0

    again = TriggerDagRunOperator(task_id="run_again", trigger_dag_id=DAG_ID, logical_date=None)

    result = ingest.output  # ingest가 /airflow/xcom/return.json에 쓴 JSON
    has_training(result) >> prepare >> train >> register >> evaluate_prev >> has_more(result) >> again
