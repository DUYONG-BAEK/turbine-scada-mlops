"""파이프라인 DAG: 수집 → 검증 → 실측·대결 → 학습 → 평가 → 등록 → 예측 (계획서 6장 4·5단계).

공급기가 보낸 LANDING Asset 이벤트로 실행된다. 틱 X(X일이 끝난 시점) 기준 순서 (계획서 5장 "5단계 설계 결정"):
1. tick (windfc 파드 하나): ingest → daily → 학습할 달이 아니면 forecast. 결과(processed, train_until 등)를 XCom으로
   - ingest: 미처리 날짜를 날짜 순서대로 검증·적재. 학습할 월말(FIRST_TRAIN부터)에서 멈춘다.
     champion이 있으면(운영 중) 한 번에 하루만 적재하고, tick이 하루씩 반복한다 (0.5.3): 도착한 날을 이어서 처리하고
     남은 날이 없으면 다음 날을 WAIT초까지 기다린다. 학습할 월말이나 기다림이 끝나면 멈춘다 → 실행 1번 = 여러 날
   - daily: 적재한 날의 실측 8구간 → DB, 7일 대결 채점·승격 (학습보다 먼저: 월말 X일은 지난 대결에 속함)
   - forecast: 마지막 적재일의 GFS 회차로 다음 날 예측 (champion, 대결 중이면 challenger) → DB
2. 학습할 달이면: prepare(병합·테이블) → train(모델 + 기준선 곡선) → register(MLflow challenger, champion이 있으면 대결 시작)
   → evaluate_prev(직전 버전의 지난달 성적) → forecast(새 challenger 포함). 아니면 이 태스크들은 건너뛴다
3. 남은 날짜가 있거나 학습했으면 이 DAG를 다시 실행한다 (학습하는 동안 공급기가 보낸 날을 이어받는다).
   학습·예측이 실패하면 다시 실행하지 않는다
4. (7단계, windfc 0.7.0) tick은 매일 리포트를 쓰고, 28일 풍속 몫 신호가 기준을 넘으면 사람 판단 대기를 기록하고 멈춘다
   (결과 paused). 판단 대기 중에는 tick이 아무것도 하지 않고 이 DAG도 다시 실행하지 않는다.
   알림 → windfc_decision DAG에서 사람이 고르면 그 DAG가 이 DAG를 다시 실행한다 (계획서 5장 "7단계 설계 결정")
max_active_runs=1: 실행이 겹치지 않고 다음 실행은 앞 실행이 끝난 뒤에 시작한다.
속도 (계획서 5장 "재생 속도"): 학습이 없는 날은 windfc 파드 하나. 태스크는 LocalExecutor(스케줄러 안)에서 실행해
태스크마다 워커 파드를 띄우지 않는다. windfc 작업은 여전히 KubernetesPodOperator의 windfc 파드에서 돈다.
"""
from datetime import datetime

from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.sdk import DAG, task

from windfc_tasks import LANDING, LOCAL, windfc_pod

DAG_ID = "windfc_pipeline"
U = "{{ ti.xcom_pull(task_ids='tick')['train_until'] }}"  # 학습 기준일 (YYYY-MM-DD)
TABLE = f"train/{U}/table_3h.csv"                           # prepare가 올린 테이블
MODEL = f"train/{U}/lgbm.txt"                               # train이 올린 모델 파일
CURVE = f"train/{U}/curve.json"                             # train이 올린 기준선 곡선 (모델과 같은 학습 행)
FIRST_TRAIN = "2018-09-01"  # 재생 시나리오의 운영 시작일: 이 전 월말은 학습하지 않는다 (첫 학습 = 1~8월, 계획서 5장)
WAIT = 30  # 운영 중 tick이 다음 날을 기다리는 최대 시간(초). 공급 간격(windfc_feed interval)보다 길어야 한 실행이 이어진다

with DAG(
    dag_id=DAG_ID,
    schedule=[LANDING],
    start_date=datetime(2026, 1, 1),
    catchup=False,
    is_paused_upon_creation=False,
    max_active_runs=1,
    default_args={"executor": LOCAL},
    tags=["windfc"],
):
    tick = windfc_pod("tick", ["tick", "--stop-at-month-end", "--one-day-if-champion", "--first-train", FIRST_TRAIN,
                               "--wait", str(WAIT), "--result", "/airflow/xcom/return.json"], do_xcom_push=True)

    @task.short_circuit(ignore_downstream_trigger_rules=False)
    def has_training(result: dict) -> bool:
        """학습할 달이 아니면 학습 태스크만 건너뛴다 (아래 has_more는 계속 실행)"""
        print(f"적재 결과: {result}")
        return bool(result["train_until"])

    prepare = windfc_pod("prepare", ["prepare", "--until", U])
    train = windfc_pod("train", [
        "--get", f"{TABLE}=archive/table_3h.csv", "--put", f"models/lgbm.txt={MODEL}", "--put", f"models/curve.json={CURVE}",
        "--", "train", "--until", U, "--model", "models/lgbm.txt", "--curve", "models/curve.json"], s3run=True)
    register = windfc_pod("register", [
        "--get", f"{TABLE}=archive/table_3h.csv", "--get", f"{MODEL}=models/lgbm.txt", "--get", f"{CURVE}=models/curve.json",
        "--", "register", "--until", U, "--model", "models/lgbm.txt", "--curve", "models/curve.json"], s3run=True)
    evaluate_prev = windfc_pod("evaluate_prev", [
        "--get", f"{TABLE}=archive/table_3h.csv", "--", "evaluate-prev", "--until", U], s3run=True)

    # 학습한 날만 (학습이 없는 날은 tick이 예측한다)
    forecast = windfc_pod("forecast", ["forecast"])

    @task.short_circuit(trigger_rule="none_failed")
    def has_more(result: dict) -> bool:
        """적재할 날짜가 남았거나 학습했으면 다시 실행. 학습·예측 태스크가 실패했으면 이 태스크는 실행되지 않는다.
        사람 판단 대기 중(paused)이면 다시 실행하지 않는다 (판단 뒤 windfc_decision DAG가 실행한다)"""
        return not result.get("paused") and (result["pending_left"] > 0 or bool(result["train_until"]))

    again = TriggerDagRunOperator(task_id="run_again", trigger_dag_id=DAG_ID, logical_date=None)

    result = tick.output  # tick이 /airflow/xcom/return.json에 쓴 JSON
    tick >> has_training(result) >> prepare >> train >> register >> evaluate_prev >> forecast
    forecast >> has_more(result) >> again
