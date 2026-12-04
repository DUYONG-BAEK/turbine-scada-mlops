"""verify.sh가 클러스터 안 파드에서 실행한다. 이 파드에는 S3 자격증명이 없다(아티팩트 프록시 확인).

run 기록 → 모델 등록 → champion alias → alias로 모델 로드·예측까지 한 바퀴 돈다.
마지막 줄에 'SMOKE key=value ...'를 출력한다.
"""
import mlflow
import mlflow.pyfunc
import pandas as pd
from mlflow import MlflowClient

NAME = "stage2-smoke"


class Double(mlflow.pyfunc.PythonModel):
    def predict(self, context, model_input, params=None):
        return model_input * 2


mlflow.set_experiment(NAME)
with mlflow.start_run() as run:
    mlflow.log_param("p", 1)
    mlflow.log_metric("m", 0.5)
    mlflow.log_text("hello", "smoke.txt")
    info = mlflow.pyfunc.log_model(
        name="model",
        python_model=Double(),
        registered_model_name=NAME,
        pip_requirements=[f"mlflow=={mlflow.__version__}"],  # 의존성 추론 생략
    )

version = info.registered_model_version
MlflowClient().set_registered_model_alias(NAME, "champion", version)

pred = mlflow.pyfunc.load_model(f"models:/{NAME}@champion").predict(pd.DataFrame({"x": [1.0, 2.0]}))
assert list(pred["x"]) == [2.0, 4.0], pred

print(
    f"SMOKE exp_id={run.info.experiment_id} run_id={run.info.run_id} "
    f"model_id={info.model_id} version={version} artifact_uri={run.info.artifact_uri}"
)
