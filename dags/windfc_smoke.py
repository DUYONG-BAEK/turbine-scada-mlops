"""설치 확인용 DAG (stage4/verify-install.sh가 실행).

KubernetesPodOperator로 windfc 이미지를 띄워 클러스터 안에서 다음을 확인한다.
- 파이프라인 저장소(s3://windfc) 쓰기·읽기
- MLflow 서버 응답
태스크 로그가 s3://airflow-logs에 올라가는지는 verify-install.sh가 확인한다.
"""
from datetime import datetime

from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator
from airflow.sdk import DAG
from kubernetes.client import models as k8s

WINDFC_IMAGE = "localhost:5000/windfc:0.3.0"

CHECK = """
import os, urllib.request
import windfc
from windfc.store import Store
st = Store()
st.put("smoke/ok.txt", b"ok")
assert st.get("smoke/ok.txt") == b"ok"
print("S3 ok:", st.url, "| source/", st.list("source/"))
health = urllib.request.urlopen(os.environ["MLFLOW_TRACKING_URI"] + "/health", timeout=10).read()
print("MLflow ok:", health)
print("windfc", windfc.__version__)
"""

with DAG(
    dag_id="windfc_smoke",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["windfc", "check"],
):
    KubernetesPodOperator(
        task_id="check",
        name="windfc-smoke",
        namespace="airflow",
        image=WINDFC_IMAGE,
        image_pull_policy="IfNotPresent",
        cmds=["python", "-c"],
        arguments=[CHECK],
        env_from=[k8s.V1EnvFromSource(secret_ref=k8s.V1SecretEnvSource(name="windfc-env"))],
        get_logs=True,
        on_finish_action="delete_pod",
    )
