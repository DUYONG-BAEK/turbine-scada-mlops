"""5단계 API (0.6.0): 요청이 오면 GFS 회차와 지금의 champion 모델로 바로 예측한다 (실시간 추론 경로, 계획서 5장).

  GET /forecast?date=YYYY-MM-DD  대상일 8구간. 입력은 전날 12 UTC GFS 회차(raw/gfs/<전날>.csv), 모델은 지금의 champion.
                                 피처·예측은 배치 forecast와 같은 함수(serving.day_rows, predict_day)
                                 503: champion 없음, 404: 그 회차가 아직 적재되지 않음(또는 데이터 범위 밖), 422: 날짜 형식
  GET /model                     들고 있는 champion(버전, run_id, 불러온 시각)과 마지막 alias 확인 결과
  GET /health                    프로세스 생존 (k8s 프로브)

지난 날짜도 지금의 champion으로 다시 계산한다. 그날 실제로 쓰인 예측(그날의 champion)은 DB forecast 테이블에 있다.

alias 확인 (계획서 5장 "API의 모델 교체")
- REFRESH초마다 champion alias를 조회해 run_id가 바뀌었으면 다시 불러온다. 버전 번호가 아니라 run_id로 비교한다:
  stage5/verify.sh --reset은 등록 모델을 지우므로 다음 재생의 버전 번호가 v1부터 다시 시작한다 (같은 번호, 다른 모델)
- alias가 없으면(MLflow가 "없음"이라고 답함) 모델을 내려놓고 503. MLflow에 닿지 않으면 들고 있던 모델로 계속 응답한다
- 응답마다 모델 버전·run_id를 넣는다. 검증은 이 값이 alias와 같아질 때까지 기다린다 (정해진 시간을 기다리지 않음)
"""
import datetime as dt
import threading
import time
import traceback
from dataclasses import dataclass

import pandas as pd
from fastapi import FastAPI, HTTPException

from . import registry, serving
from .store import Store


@dataclass(frozen=True)
class Loaded:
    version: int
    run_id: str
    booster: object
    curve: object
    loaded_at: str


def now() -> str:
    return dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds")


class Champion:
    """들고 있는 champion. 요청은 current를 한 번 읽어 쓰고, 교체는 참조를 한 번에 바꾼다 (요청 중간에 모델이 섞이지 않음)"""

    def __init__(self):
        self.current: Loaded | None = None
        self.checked_at: str | None = None
        self.check_error: str | None = None

    def refresh(self) -> None:
        try:
            mv = registry.champion_model_version()
        except Exception as e:  # MLflow에 닿지 않음: 들고 있는 모델 유지
            self.check_error = f"{type(e).__name__}: {str(e)[:200]}"
            print(f"alias 확인 실패, v{self.current and self.current.version} 유지: {self.check_error}", flush=True)
            return
        self.checked_at, self.check_error = now(), None
        cur = self.current
        if mv is None:
            if cur is not None:
                print(f"champion alias 없음: v{cur.version} 내려놓음", flush=True)
            self.current = None
            return
        if cur is not None and cur.run_id == mv.run_id:
            return
        try:
            booster, curve = serving.load_version(int(mv.version))
        except Exception as e:  # 불러오기 실패: 다음 확인에서 다시
            self.check_error = f"v{mv.version} 불러오기 실패 {type(e).__name__}: {str(e)[:200]}"
            print(self.check_error, flush=True)
            return
        self.current = Loaded(int(mv.version), mv.run_id, booster, curve, now())
        print(f"champion 불러옴: v{mv.version} run {mv.run_id} (이전 {cur and f'v{cur.version} run {cur.run_id}'})",
              flush=True)

    def loop(self, every: float) -> None:
        while True:
            try:
                self.refresh()
            except Exception:  # 확인 스레드가 죽으면 교체가 멈춘다
                traceback.print_exc()
            time.sleep(every)


def create_app(refresh_s: float, store: Store | None = None) -> FastAPI:
    champ = Champion()
    st = store or Store()

    async def lifespan(app):
        threading.Thread(target=champ.loop, args=(refresh_s,), daemon=True, name="alias-refresh").start()
        yield

    app = FastAPI(title="windfc", lifespan=lifespan)
    app.state.champion = champ

    @app.get("/health")
    def health():
        return {"status": "ok"}

    @app.get("/model")
    def model_info():
        c = champ.current
        return {"version": c and c.version, "run_id": c and c.run_id, "loaded_at": c and c.loaded_at,
                "refresh_s": refresh_s, "checked_at": champ.checked_at, "check_error": champ.check_error}

    @app.get("/forecast")
    def forecast(date: dt.date):
        c = champ.current
        if c is None:
            raise HTTPException(503, "champion이 없습니다 (운영 시작 전이거나 alias가 없음)")
        target = pd.Timestamp(date)
        prev = f"{target - pd.Timedelta(days=1):%Y-%m-%d}"
        gfs = st.get(f"raw/gfs/{prev}.csv")
        if gfs is None:
            raise HTTPException(404, f"{prev} 12 UTC GFS 회차가 적재되지 않았습니다")
        rows = serving.day_rows(gfs, target)
        pred, base = serving.predict_day(rows, c.booster, c.curve)
        return {
            "target_date": f"{target:%Y-%m-%d}",
            "model_version": c.version,
            "run_id": c.run_id,
            "gfs_init_time": rows.gfs_init_time.iloc[0].tz_localize("UTC").isoformat(),
            "forecast": [{"target_time": t.tz_localize("UTC").isoformat(), "pred_kw": float(p),
                          "base_kw": None if b is None or pd.isna(b) else float(b)}
                         for t, p, b in zip(rows.t, pred, base)],
        }

    return app


def main(host: str, port: int, refresh_s: float) -> None:
    import uvicorn
    uvicorn.run(create_app(refresh_s), host=host, port=port)
