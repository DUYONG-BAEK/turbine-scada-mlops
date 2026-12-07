"""사람 판단 DAG (7단계, 계획서 5장 "7단계 설계 결정").

windfc_pipeline의 tick이 28일 풍속 몫 신호가 기준(12%p)을 넘은 날 X에 판단 대기를 기록하고 멈추면,
windfc-api /metrics → Prometheus 알림 규칙 → Alertmanager 웹훅 → windfc-api /alerts가 이 DAG를 실행한다
(run_id = decision-<X>: 알림이 반복돼도 한 번만). 사람이 Airflow UI에서 직접 실행해도 된다.

1. status: 판단 대기(날짜, 28일 풍속 몫, 참고 드리프트) → XCom
2. choose (HITL): 사람이 "재학습" / "안 함"을 고른다 (Airflow UI의 Required Actions, 또는 API)
3. 재학습: prepare → train → register(challenger, 7일 대결 시작) → forecast(X+1일 challenger 예측) → decide retrain
   학습 기준일 = X+1 (X일까지의 데이터). 월 학습과 같은 경로이고, 승격은 7일 대결이 정한다
   안 함: decide none
4. windfc_pipeline을 다시 실행한다 (판단 대기 중 공급기가 보낸 날을 이어서 처리)
"""
from datetime import datetime

from airflow.providers.standard.operators.hitl import HITLBranchOperator
from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.sdk import DAG

from windfc_tasks import LOCAL, windfc_pod

DAG_ID = "windfc_decision"
RETRAIN, NO = "재학습", "안 함"
U = "{{ ti.xcom_pull(task_ids='status')['until'] }}"  # 학습 기준일 = 판단 대기일 다음 날
TABLE, MODEL, CURVE = f"train/{U}/table_3h.csv", f"train/{U}/lgbm.txt", f"train/{U}/curve.json"

with DAG(
    dag_id=DAG_ID,
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    is_paused_upon_creation=False,
    max_active_runs=1,
    default_args={"executor": LOCAL},
    tags=["windfc"],
):
    status = windfc_pod("status", ["decision-status", "--result", "/airflow/xcom/return.json"], do_xcom_push=True)

    choose = HITLBranchOperator(
        task_id="choose",
        subject="windfc 재학습 판단: {{ ti.xcom_pull(task_ids='status')['day'] }}",
        body=("{% set x = ti.xcom_pull(task_ids='status') %}"
              "최근 28일 풍속 예측 몫 평균이 **{{ '%.2f' % x['signal'] }}%p** 로 "
              "기준(±12%p)을 넘었습니다 (예보 풍속이 터빈 지점 바람과 체계적으로 어긋남).\n\n"
              "참고: 최근 14일 (터빈 풍속 − GFS 풍속) 분포 드리프트(Evidently 정규화 Wasserstein) "
              "{{ '%.3f' % x['resid_drift'] if x['resid_drift'] is not none else '계산 안 됨' }}\n\n"
              f"- {RETRAIN}: 그날까지의 데이터로 다시 학습해 challenger로 등록하고 7일 대결로 승격을 정합니다\n"
              f"- {NO}: 지금 모델을 유지합니다. 28일 동안 같은 알림을 다시 내지 않습니다\n\n"
              "판단할 때까지 파이프라인은 새 날을 적재하지 않습니다 (예측은 이미 다음 날까지 나가 있음)."),
        options=[RETRAIN, NO],
        options_mapping={RETRAIN: "prepare", NO: "decide_none"},
    )

    prepare = windfc_pod("prepare", ["prepare", "--until", U])
    train = windfc_pod("train", [
        "--get", f"{TABLE}=archive/table_3h.csv", "--put", f"models/lgbm.txt={MODEL}", "--put", f"models/curve.json={CURVE}",
        "--", "train", "--until", U, "--model", "models/lgbm.txt", "--curve", "models/curve.json"], s3run=True)
    register = windfc_pod("register", [
        "--get", f"{TABLE}=archive/table_3h.csv", "--get", f"{MODEL}=models/lgbm.txt", "--get", f"{CURVE}=models/curve.json",
        "--", "register", "--until", U, "--model", "models/lgbm.txt", "--curve", "models/curve.json"], s3run=True)
    forecast = windfc_pod("forecast", ["forecast"])
    decide_retrain = windfc_pod("decide_retrain", ["decide", "--choice", "retrain"])
    decide_none = windfc_pod("decide_none", ["decide", "--choice", "none"])

    resume = TriggerDagRunOperator(task_id="resume_pipeline", trigger_dag_id="windfc_pipeline", logical_date=None,
                                   trigger_rule="none_failed_min_one_success")

    status >> choose >> [prepare, decide_none]
    prepare >> train >> register >> forecast >> decide_retrain >> resume
    decide_none >> resume
