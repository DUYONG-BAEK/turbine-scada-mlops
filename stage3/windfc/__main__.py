"""python -m windfc <명령> [옵션]

명령 (전처리 → 학습·평가 → 추론)
  merge    SCADA·ERA5·GFS → 10분 병합 CSV
  table    병합 CSV + GFS → 3시간 학습 테이블
  evaluate 기준선·LightGBM 월별 fold 평가 → reports/baseline, reports/lgbm
  train    모델 학습 → 모델 파일
  predict  모델 파일로 대상일 구간별 출력 예측 (입력: 학습 테이블 또는 GFS 회차, 0.4.0)

4단계 파이프라인 (저장소 WINDFC_STORE 사용, 0.3.0)
  feed          공급기: 원본을 틱(날짜)별로 잘라 landing/에 보냄
  ingest        landing/ → 검증 → raw/ (미처리 날짜를 날짜 순서대로)
  prepare       raw/를 이어 붙여 merge → table, 결과를 train/<until>/에 올림
  register      모델을 MLflow에 등록하고 challenger alias
  evaluate-prev 직전 버전의 지난달 성적을 기준선과 함께 MLflow에 기록
  (train·register·evaluate-prev는 클러스터에서 python -m windfc.s3run으로 감싸 실행)

5단계 운영 (DB WINDFC_DB_URL 사용, 0.5.0. ingest --first-train 0.5.1)
  daily         적재한 날의 실측 8구간 → DB, 7일 대결 채점·승격
  forecast      마지막 적재일의 GFS 회차로 다음 날 예측 (champion, 대결 중이면 challenger) → DB
  champion      champion alias 지정 (운영 시작, 롤백). 사람이 실행
  tick          ingest → daily → (학습할 달이 아니면) forecast를 한 파드에서 (0.5.2, DAG가 쓴다. 옵션은 ingest와 같음)
                운영 중에는 도착한 날을 하루씩 이어서 처리, 남은 날이 없으면 --wait초까지 다음 날을 기다림 (0.5.3)
  register는 등록 뒤 champion이 있으면 7일 대결을 시작한다
  decision-status  판단 대기 → JSON (7단계 0.7.0, windfc_decision DAG가 쓴다)
  decide        사람의 선택(retrain | none)을 기록하고 판단 대기를 끝낸다 (7단계 0.7.0)
  api           FastAPI 서버: 요청한 대상일을 GFS 회차와 지금의 champion으로 바로 예측 (0.6.0, 저장소·MLflow 사용, DB 안 씀)

경로 기본값은 0단계와 같은 상대 경로(작업 폴더 기준)다.
"""
import argparse
from pathlib import Path

from . import evaluate, merge, model, table


def main() -> None:
    ap = argparse.ArgumentParser(prog="windfc", description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)

    p = sub.add_parser("merge")
    p.add_argument("--scada", type=Path, default="archive/T1.csv")
    p.add_argument("--era5", type=Path, default="archive/weather_2018_era5.csv")
    p.add_argument("--gfs", type=Path, default="archive/gfs_0p25_2018_dayahead.csv")
    p.add_argument("--out", type=Path, default="archive/merged_2018_10min.csv")

    p = sub.add_parser("table")
    p.add_argument("--merged", type=Path, default="archive/merged_2018_10min.csv")
    p.add_argument("--gfs", type=Path, default="archive/gfs_0p25_2018_dayahead.csv")
    p.add_argument("--out", type=Path, default="archive/table_3h.csv")

    p = sub.add_parser("evaluate")
    p.add_argument("--table", type=Path, default="archive/table_3h.csv")
    p.add_argument("--out-dir", type=Path, default="reports")

    p = sub.add_parser("train")
    p.add_argument("--table", type=Path, default="archive/table_3h.csv")
    p.add_argument("--until", help="이 날짜(UTC 0시) 이전 데이터로만 학습. 생략하면 전체")
    p.add_argument("--model", type=Path, required=True)
    p.add_argument("--curve", type=Path, help="같은 학습 행으로 만든 기준선 풍향 곡선 JSON 저장 경로")

    p = sub.add_parser("predict")
    src = p.add_mutually_exclusive_group()
    src.add_argument("--table", type=Path, default="archive/table_3h.csv")
    src.add_argument("--gfs", type=Path, help="GFS 회차 CSV에서 바로 입력을 만듦 (SCADA 없는 대상일도 예측)")
    p.add_argument("--model", type=Path, required=True)
    p.add_argument("--curve", type=Path, help="기준선 곡선 JSON. 주면 기준선 예측 base_kw도 저장")
    p.add_argument("--start", required=True, help="첫 대상일 (YYYY-MM-DD)")
    p.add_argument("--end", required=True, help="끝 대상일 (미포함)")
    p.add_argument("--out", type=Path, required=True)

    p = sub.add_parser("feed")
    p.add_argument("--days", type=int, required=True, help="보낼 틱(날짜) 수")
    p.add_argument("--interval", type=float, default=0, help="틱 간격(초). 0이면 한 번에 모두")
    p.add_argument("--inject", default="", help="7단계 검증용 주입 (쉼표로 구분: wind08, stop). 비우면 원본 그대로")

    for name in ("ingest", "tick"):
        p = sub.add_parser(name)
        p.add_argument("--stop-at-month-end", action="store_true", help="월말을 적재하면 멈춤 (한 번에 학습 하나)")
        p.add_argument("--result", type=Path, required=name == "tick",
                       help="결과 JSON 저장 경로 (Airflow XCom: /airflow/xcom/return.json)")
        p.add_argument("--max-days", type=int, help="한 번 실행에 적재할 최대 날 수 (운영 중에는 1)")
        p.add_argument("--one-day-if-champion", action="store_true",
                       help="champion이 있으면(운영 중) 한 번에 하루만. 없으면(운영 전) --max-days대로")
        p.add_argument("--first-train", help="학습 기준일이 이 날짜(YYYY-MM-DD) 전인 월말은 학습하지 않음 (운영 시작일)")
        if name == "tick":
            p.add_argument("--wait", type=float, default=0, help="운영 중 다음 날을 기다릴 최대 시간(초)")

    p = sub.add_parser("prepare")
    p.add_argument("--until", required=True, help="학습 기준일. 그 전날까지의 데이터로 병합·테이블")

    p = sub.add_parser("register")
    p.add_argument("--table", type=Path, default="archive/table_3h.csv")
    p.add_argument("--model", type=Path, required=True)
    p.add_argument("--until", required=True)
    p.add_argument("--curve", type=Path, help="기준선 곡선 JSON (같은 run의 baseline/ 아티팩트로 저장)")

    p = sub.add_parser("daily")
    p.add_argument("--days", default="", help="적재한 날짜들 (쉼표로 구분, 비어 있으면 아무것도 안 함)")

    sub.add_parser("forecast")

    p = sub.add_parser("champion")
    g = p.add_mutually_exclusive_group(required=True)
    g.add_argument("--version", type=int)
    g.add_argument("--until", help="학습 기준일 태그로 버전을 찾음 (예: 2018-04-01 = 1~3월 학습)")
    p.add_argument("--reason", default="수동 지정")

    p = sub.add_parser("decision-status")
    p.add_argument("--result", type=Path, required=True, help="JSON 저장 경로 (Airflow XCom: /airflow/xcom/return.json)")

    p = sub.add_parser("decide")
    p.add_argument("--choice", choices=["retrain", "none"], required=True)

    p = sub.add_parser("api")
    p.add_argument("--host", default="0.0.0.0")
    p.add_argument("--port", type=int, default=8000)
    p.add_argument("--refresh", type=float, default=10, help="champion alias 확인 주기(초)")

    p = sub.add_parser("evaluate-prev")
    p.add_argument("--table", type=Path, default="archive/table_3h.csv")
    p.add_argument("--until", required=True, help="이번 학습 기준일. 직전 버전은 한 달 전 기준")
    p.add_argument("--out", type=Path, default="eval/preds_prev_month.csv")

    a = ap.parse_args()
    if a.cmd == "merge":
        merge.main(a.scada, a.era5, a.gfs, a.out)
    elif a.cmd == "table":
        table.main(a.merged, a.gfs, a.out)
    elif a.cmd == "evaluate":
        evaluate.main(a.table, a.out_dir)
    elif a.cmd == "train":
        model.train(a.table, a.until, a.model, a.curve)
    elif a.cmd == "predict":
        rows = table.from_gfs(a.gfs) if a.gfs else table.read(a.table)
        model.predict(rows, a.model, a.start, a.end, a.out, a.curve)
    elif a.cmd == "feed":
        from . import feed
        feed.main(a.days, a.interval, {x for x in a.inject.split(",") if x})
    elif a.cmd in ("ingest", "tick"):
        from . import ingest
        max_days = a.max_days
        if a.one_day_if_champion:
            from . import registry
            if registry.champion_version() is not None:
                max_days = 1
        if a.cmd == "ingest":
            ingest.main(a.stop_at_month_end, a.result, max_days, a.first_train)
        else:  # 파드 하나로 처리 (파드 기동 비용을 한 번만)
            from . import serving
            serving.tick(a.stop_at_month_end, a.result, max_days, a.first_train, a.wait)
    elif a.cmd == "prepare":
        from . import prepare
        prepare.main(a.until)
    elif a.cmd == "register":
        from . import registry, serving
        version = registry.register(a.table, a.model, a.until, a.curve)
        serving.open_trial(version, a.until)
    elif a.cmd == "daily":
        from . import serving
        serving.daily([d for d in a.days.split(",") if d])
    elif a.cmd == "forecast":
        from . import serving
        serving.forecast()
    elif a.cmd == "champion":
        from . import registry
        registry.set_champion(a.version or registry.version_by_until(a.until), a.reason)
    elif a.cmd == "decision-status":
        from . import report
        report.status(a.result)
    elif a.cmd == "decide":
        from . import report
        report.decide(a.choice)
    elif a.cmd == "api":
        from . import api
        api.main(a.host, a.port, a.refresh)
    elif a.cmd == "evaluate-prev":
        from . import registry
        registry.evaluate_prev(a.table, a.until, a.out)


if __name__ == "__main__":
    main()
