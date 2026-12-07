"""7단계 드리프트 계산 서비스 (Evidently ValueDrift). windfc tick·분석 스크립트가 HTTP로 부른다.

  GET  /health
  POST /drift  {"method": null | "wasserstein" | "ks" | "psi" | ..., "threshold": null | float,
                "columns": {"<이름>": {"reference": [float|null, ...], "current": [float|null, ...]}}}
    → {"<이름>": {"score", "method", "threshold", "drift", "n_ref", "n_cur"}}

null은 버린다. method·threshold가 null이면 Evidently 기본값 (기준 데이터 1000행 초과면 정규화 Wasserstein 0.1, 아니면 K-S p값 0.05).
drift: Evidently 판정 그대로 (p값 방법은 score가 threshold 아래, 거리 방법은 threshold 이상이면 드리프트. 경계 포함 여부는 방법마다 다름)
"""
import pandas as pd
from evidently import Report
from evidently.metrics import ValueDrift
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel

MIN_ROWS = 5  # 한쪽이 이보다 적으면 계산하지 않는다 (422)

app = FastAPI(title="windfc-monitor")


class Column(BaseModel):
    reference: list[float | None]
    current: list[float | None]


class DriftRequest(BaseModel):
    method: str | None = None
    threshold: float | None = None
    columns: dict[str, Column]


def drift(ref: pd.Series, cur: pd.Series, method: str | None, threshold: float | None) -> dict:
    name = ref.name
    d = Report([ValueDrift(column=name, method=method, threshold=threshold)], include_tests=True).run(
        current_data=cur.to_frame(), reference_data=ref.to_frame()).dict()
    m, t = d["metrics"][0], d["tests"][0]
    return {"score": float(m["value"]), "method": m["config"]["method"], "threshold": float(m["config"]["threshold"]),
            "drift": t["status"].value == "FAIL", "n_ref": len(ref), "n_cur": len(cur)}


@app.get("/health")
def health():
    return {"status": "ok"}


@app.post("/drift")
def post_drift(req: DriftRequest):
    out = {}
    for name, col in req.columns.items():
        ref = pd.Series(col.reference, name=name, dtype=float).dropna()
        cur = pd.Series(col.current, name=name, dtype=float).dropna()
        if min(len(ref), len(cur)) < MIN_ROWS:
            raise HTTPException(422, f"{name}: 값이 {MIN_ROWS}개 미만 (reference {len(ref)}, current {len(cur)})")
        out[name] = drift(ref, cur, req.method, req.threshold)
    return out
