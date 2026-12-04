"""python -m windfc <명령> [옵션]

명령 (전처리 → 학습·평가 → 추론)
  merge    SCADA·ERA5·GFS → 10분 병합 CSV
  table    병합 CSV + GFS → 3시간 학습 테이블
  evaluate 기준선·LightGBM 월별 fold 평가 → reports/baseline, reports/lgbm
  train    모델 학습 → 모델 파일
  predict  모델 파일로 대상일 구간별 출력 예측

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

    p = sub.add_parser("predict")
    p.add_argument("--table", type=Path, default="archive/table_3h.csv")
    p.add_argument("--model", type=Path, required=True)
    p.add_argument("--start", required=True, help="첫 대상일 (YYYY-MM-DD)")
    p.add_argument("--end", required=True, help="끝 대상일 (미포함)")
    p.add_argument("--out", type=Path, required=True)

    a = ap.parse_args()
    if a.cmd == "merge":
        merge.main(a.scada, a.era5, a.gfs, a.out)
    elif a.cmd == "table":
        table.main(a.merged, a.gfs, a.out)
    elif a.cmd == "evaluate":
        evaluate.main(a.table, a.out_dir)
    elif a.cmd == "train":
        model.train(a.table, a.until, a.model)
    elif a.cmd == "predict":
        model.predict(a.table, a.model, a.start, a.end, a.out)


if __name__ == "__main__":
    main()
