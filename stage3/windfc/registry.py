"""MLflow 연동: 학습한 모델 등록, 직전 버전의 지난달 성적 평가 (계획서 5장 "평가와 등록 범위").

- register: 모델 파일을 MLflow에 기록·등록하고 `challenger` alias를 붙인다. `champion`은 건드리지 않는다 (6단계)
            기준선 곡선(JSON)을 주면 같은 run의 baseline/ 아티팩트로 둔다 (0.4.0: 모델과 기준선이 짝으로 움직임)
            버전 태그 until = 학습 기준일. 끝나면 state/train.json에 until을 쓴다 (ingest가 학습 완료를 확인)
- evaluate-prev: 학습 시점에는 새 모델의 성적을 잴 데이터가 없다. 대신 직전 버전(until = 한 달 전)이 지난달을
            얼마나 맞혔는지를 기준선과 함께 계산해 직전 버전의 run에 기록한다. 값은 0단계 expanding fold의 그 달과 같아야 한다
- champion (0.5.0): 운영 모델 alias. 첫 지정(운영 시작)과 롤백은 사람이 `champion` 명령으로, 이후 승격은 7일 대결(serving)이 한다
MLFLOW_TRACKING_URI 환경변수가 필요하다. 아티팩트는 MLflow 서버 프록시를 거친다 (S3 자격증명 불필요).
"""
import hashlib
import json
from pathlib import Path

import lightgbm as lgb
import pandas as pd

from . import __version__, evaluate, model, table
from .common import CAP_KW
from .ingest import TRAIN_STATE
from .store import Store

NAME = "windfc-lgbm"
EXPERIMENT = "windfc"
ALIAS = "challenger"
CHAMPION = "champion"
CURVE_DIR = "baseline"  # run 아티팩트 안 기준선 곡선 폴더


def register(table_csv: Path, model_path: Path, until: str, curve_path: Path | None = None) -> int:
    import mlflow
    import mlflow.lightgbm
    from mlflow import MlflowClient

    t = table.read(table_csv)
    tr = t[model.trainable(t) & (t.date < pd.Timestamp(until))]
    booster = lgb.Booster(model_file=str(model_path))
    mlflow.set_experiment(EXPERIMENT)
    with mlflow.start_run(run_name=f"train-until-{until}") as run:
        mlflow.log_params({**model.PARAMS, "n_rounds": model.N_ROUNDS, "cap_kw": CAP_KW, "until": until})
        mlflow.set_tags({
            "windfc_version": __version__,
            "table_sha256": hashlib.sha256(table_csv.read_bytes()).hexdigest(),
            "train_rows": len(tr),
            "train_start": f"{tr.date.min():%Y-%m-%d}",
            "train_end": f"{tr.date.max():%Y-%m-%d}",
        })
        info = mlflow.lightgbm.log_model(booster, name="model", registered_model_name=NAME,
                                         pip_requirements=[f"lightgbm=={lgb.__version__}"])
        if curve_path:
            mlflow.log_artifact(str(curve_path), CURVE_DIR)
    version = info.registered_model_version
    client = MlflowClient()
    client.set_model_version_tag(NAME, version, "until", until)
    client.set_registered_model_alias(NAME, ALIAS, version)
    Store().put(TRAIN_STATE, json.dumps({"last_until": until, "version": str(version)}).encode())
    print(f"REGISTER name={NAME} version={version} run_id={run.info.run_id} until={until} rows={len(tr)} alias={ALIAS}")
    return int(version)


def champion_model_version():
    """지금 champion alias가 가리키는 ModelVersion. 없으면 None (운영 시작 전, --reset으로 등록 모델을 지운 뒤).
    MLflow에 닿지 않으면 예외를 그대로 낸다 (0.6.0). 예전에는 모든 MlflowException을 "없음"으로 봐서, MLflow가 잠깐
    죽으면 파이프라인이 운영 전으로 판단했다(예측 건너뜀, --one-day-if-champion이 묶음 적재)
    서버가 답한 "없음": 등록 모델이 없으면 RESOURCE_DOES_NOT_EXIST, alias가 없으면 INVALID_PARAMETER_VALUE (MLflow 3.18)"""
    from mlflow import MlflowClient
    from mlflow.exceptions import RestException

    try:
        return MlflowClient().get_model_version_by_alias(NAME, CHAMPION)
    except RestException as e:  # 서버가 답한 오류만. 연결 실패는 RestException이 아님 (INTERNAL_ERROR MlflowException)
        if e.error_code in ("RESOURCE_DOES_NOT_EXIST", "INVALID_PARAMETER_VALUE"):
            return None
        raise


def champion_version() -> int | None:
    """지금 champion alias가 가리키는 버전. 없으면 None (운영 시작 전)"""
    mv = champion_model_version()
    return None if mv is None else int(mv.version)


def version_by_until(until: str) -> int:
    """학습 기준일(until 태그)로 버전을 찾는다. 같은 달을 다시 학습했으면 최신"""
    from mlflow import MlflowClient

    found = [int(v.version) for v in MlflowClient().search_model_versions(f"name='{NAME}'") if v.tags.get("until") == until]
    if not found:
        raise LookupError(f"until={until}인 {NAME} 버전이 없습니다")
    return max(found)


def set_champion(version: int, reason: str) -> None:
    """champion alias를 옮기고 그 버전에 이유를 태그로 남긴다 (운영 시작, 승격, 롤백)"""
    from mlflow import MlflowClient

    client = MlflowClient()
    before = champion_version()
    client.set_registered_model_alias(NAME, CHAMPION, str(version))
    client.set_model_version_tag(NAME, str(version), "champion_reason", reason)
    print(f"CHAMPION {before} → {version} ({reason})")


def evaluate_prev(table_csv: Path, until: str, out_csv: Path) -> None:
    import mlflow.lightgbm
    from mlflow import MlflowClient

    u = pd.Timestamp(until)
    prev = u - pd.DateOffset(months=1)  # 직전 버전의 until = 지난달 1일
    client = MlflowClient()
    found = [v for v in client.search_model_versions(f"name='{NAME}'") if v.tags.get("until") == f"{prev:%Y-%m-%d}"]
    if not found:
        print(f"EVALUATE skip: until={prev:%Y-%m-%d}인 버전이 없습니다 (첫 모델)")
        return
    mv = max(found, key=lambda v: int(v.version))  # 같은 달을 다시 학습했으면 최신
    mdl = mlflow.lightgbm.load_model(f"models:/{NAME}/{mv.version}")

    # evaluate.run의 expanding fold 한 달치와 같은 계산
    t = evaluate.load(table_csv)
    tr = t[model.trainable(t) & (t.date < prev)]
    te = t[(t.date >= prev) & (t.date < u)]
    p = evaluate.baseline_predict(tr[tr.ws.notna()], te)
    p["lgbm"] = model.predict_kw(mdl, te)
    methods = [*evaluate.BASE_METHODS, "lgbm"]
    d = te.join(p.add_prefix("p_"))
    ev = d[d.valid & d[[f"p_{m}" for m in methods]].notna().all(axis=1)]  # 모든 방법이 같은 표본

    for m in methods:
        for k, v in evaluate.metrics(ev, ev[f"p_{m}"]).items():
            key = k.replace("%", "").lower()  # MLflow 지표 이름에는 %를 쓸 수 없다
            client.log_metric(mv.run_id, f"eval_{m}_{key}", float(v))
    client.log_metric(mv.run_id, "eval_n", len(ev))
    client.set_tag(mv.run_id, "eval_month", f"{prev:%Y-%m}")

    cols = ["t", *[f"p_{m}" for m in methods]]
    out = d[cols]
    out_csv.parent.mkdir(parents=True, exist_ok=True)
    out.round({c: 2 for c in cols[1:]}).to_csv(out_csv, index=False)
    client.log_artifact(mv.run_id, str(out_csv), "eval")
    nmae = {m: ((ev[f"p_{m}"] - ev.target) / CAP_KW).abs().mean() * 100 for m in ("gfs_curve_dir", "lgbm")}
    print(f"EVALUATE version={mv.version} month={prev:%Y-%m} n={len(ev)} "
          f"nmae_lgbm={nmae['lgbm']:.2f} nmae_baseline={nmae['gfs_curve_dir']:.2f}")
