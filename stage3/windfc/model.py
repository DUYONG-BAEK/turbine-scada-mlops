"""LightGBM 모델: 피처, 학습, 예측. 평가(evaluate)와 운영용 학습·추론(train·predict 명령)이 같은 함수를 쓴다.

- 입력: GFS 구간 시작·끝 피처 18개 + 구간 번호(block). 월 피처는 넣지 않음(1년치라 학습에 없던 달을 예측하게 됨)
- 타깃: 3시간 평균 출력 / 설비용량. 목적함수 L1 (평가 지표 NMAE와 같은 MAE)
- 하이퍼파라미터는 고정 (평가 구간을 보고 고르지 않음). 단조 제약은 L1 목적함수에서 지원되지 않아 뺐음
"""
from pathlib import Path

import lightgbm as lgb
import pandas as pd

from . import table
from .common import CAP_KW

# 재현성: 스레드 수가 바뀌면 결과가 미세하게 달라질 수 있어 고정 (컨테이너는 CPU 수가 다름)
PARAMS = dict(objective="l1", learning_rate=0.03, num_leaves=15, min_data_in_leaf=20,
              bagging_fraction=0.8, bagging_freq=1, feature_fraction=0.8, seed=0, verbose=-1,
              deterministic=True, force_row_wise=True, num_threads=4)
N_ROUNDS = 300  # 트리 수


def feature_cols(t: pd.DataFrame) -> list[str]:
    return [c for c in t.columns if c.startswith(("gfs_s_", "gfs_e_"))] + ["block"]


def trainable(t: pd.DataFrame) -> pd.Series:
    """학습에 쓰는 행: 타깃이 온전하고(valid) 정지·저출력이 없는(정상) 구간."""
    return t.valid & ~t.abnormal


def fit(X: pd.DataFrame, target_kw: pd.Series) -> lgb.Booster:
    return lgb.train(PARAMS, lgb.Dataset(X, label=target_kw / CAP_KW), num_boost_round=N_ROUNDS)


def predict_kw(mdl: lgb.Booster, t: pd.DataFrame):
    """모델에 저장된 피처 이름으로 컬럼을 골라 예측. 출력은 0~설비용량(kW)."""
    return mdl.predict(t[mdl.feature_name()]).clip(0, 1) * CAP_KW


def train(table_csv: Path, until: str | None, model_path: Path) -> None:
    """until(그날 0시 UTC, 미포함) 이전의 학습 가능한 행으로 학습해 모델 파일로 저장."""
    t = table.read(table_csv)
    mask = trainable(t)
    if until:
        mask &= t.date < pd.Timestamp(until)
    tr = t[mask]
    mdl = fit(tr[feature_cols(t)], tr.target)
    model_path.parent.mkdir(parents=True, exist_ok=True)
    mdl.save_model(model_path)
    print(f"학습 {len(tr):,}행 ({tr.date.min():%Y-%m-%d} ~ {tr.date.max():%Y-%m-%d}) → {model_path}")


def predict(table_csv: Path, model_path: Path, start: str, end: str, out_csv: Path) -> None:
    """[start, end) 대상일의 구간별 출력 예측을 CSV(t, pred_kw)로 저장."""
    t = table.read(table_csv)
    te = t[(t.date >= pd.Timestamp(start)) & (t.date < pd.Timestamp(end))]
    mdl = lgb.Booster(model_file=str(model_path))
    out = pd.DataFrame({"t": te.t, "pred_kw": predict_kw(mdl, te)})
    out_csv.parent.mkdir(parents=True, exist_ok=True)
    out.round({"pred_kw": 2}).to_csv(out_csv, index=False)
    print(f"예측 {len(out):,}구간 ({start} ~ {end}, 끝 미포함) → {out_csv}")
