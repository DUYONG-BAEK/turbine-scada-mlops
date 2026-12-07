"""windfc DAG 공용: 이미지, Asset, windfc 파드를 띄우는 KubernetesPodOperator 생성 함수 (DAG 정의 없음)."""
from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator
from airflow.sdk import Asset
from kubernetes.client import models as k8s

WINDFC_IMAGE = "localhost:5000/windfc:0.7.0"
NAMESPACE = "airflow"
# windfc DAG 태스크를 실행할 executor. 스케줄러 안에서 돌아 태스크마다 워커 파드를 띄우지 않는다
# (Airflow 설정 executor = KubernetesExecutor,LocalExecutor, stage4/values.yaml)
LOCAL = "LocalExecutor"

# 공급기가 하루치를 떨어뜨리면 생기는 이벤트. 파이프라인 DAG는 이것으로 실행된다
LANDING = Asset("s3://windfc/landing")
# 7단계 드리프트 서비스 (stage7/install-monitor.sh). 리포트의 참고 정보만 계산한다: 닿지 않아도 파이프라인은 계속 (windfc.report)
MONITOR_URL = "http://windfc-monitor.windfc.svc:8000"


def windfc_pod(task_id: str, arguments: list[str], s3run: bool = False, **kwargs) -> KubernetesPodOperator:
    """windfc 이미지 파드. s3run=True면 python -m windfc.s3run으로 감싼다 (저장소 ↔ 작업 폴더)"""
    return KubernetesPodOperator(
        task_id=task_id,
        name=f"windfc-{task_id.replace('_', '-')}",
        namespace=NAMESPACE,
        image=WINDFC_IMAGE,
        image_pull_policy="IfNotPresent",
        cmds=["python", "-m", "windfc.s3run"] if s3run else None,  # 기본은 이미지 ENTRYPOINT (python -m windfc)
        arguments=arguments,
        # windfc-env: 저장소·MLflow (4단계), windfc-db: 예측·실측·대결 DB (5단계 stage5/install-db.sh)
        env_from=[k8s.V1EnvFromSource(secret_ref=k8s.V1SecretEnvSource(name=s)) for s in ("windfc-env", "windfc-db")],
        env_vars={"MONITOR_URL": MONITOR_URL},
        get_logs=True,
        on_finish_action="delete_pod",
        **kwargs,
    )
