#!/usr/bin/env bash
# 3단계 검증. 호스트에서 root로 실행 (build.sh 다음).
#  1) 0단계와 바이트 단위로 같아야 하는 것: 병합 CSV, 3시간 테이블, 기준선 예측(설비용량을 쓰지 않음)
#  2) 설비용량 변경(3,619 → 3,600) 점검: 기준선 NMAE%_all·normal = 0단계 값 × 3619/3600 (반올림 오차 안)
#  3) 1~11월로 학습해 저장한 모델을 다시 불러 12월 예측 = 이번 evaluate의 expanding 12월 fold
#  4) 0.4.0 예측 입력·기준선 곡선: GFS 회차에서 바로 만든 예측 = 테이블 경로 예측 (1년 전체),
#     모델과 함께 저장한 곡선의 12월 기준선 예측 = evaluate expanding 12월 fold의 GFS+풍향 곡선
#  5) 지표·LightGBM 결과를 이 이미지 버전의 기준 결과와 비교. 기준이 아직 없으면 1~4 통과 시 이번 결과를 기준으로 저장
set -euo pipefail
cd "$(dirname "$0")"

IMAGE=${IMAGE:-localhost:5000/windfc:0.2.0}
SRC=${SRC:-/data/mlops}                    # 0단계 프로젝트 루트: 입력 원본과 0단계 결과
REF=${REF:-$SRC/ref/windfc-${IMAGE##*:}}   # 이 버전의 기준 결과
OLD_CAP=3619 NEW_CAP=3600                  # 0단계 → windfc 0.2.0 설비용량
WORK=$(mktemp -d /var/tmp/stage3-verify.XXXXXX)
echo "작업 폴더: $WORK"

# 원본 폴더는 마운트하지 않고 입력 3개만 복사한다 (원본에 SELinux 라벨이 바뀌거나 결과가 덮어써지지 않게)
mkdir -p "$WORK/archive"
cp "$SRC"/archive/{T1.csv,weather_2018_era5.csv,gfs_0p25_2018_dayahead.csv} "$WORK/archive/"

run() { podman run --rm -v "$WORK:/work:Z" "$IMAGE" "$@"; }
fail=0
ok()  { echo "OK    $1"; }
bad() { echo "DIFF  $1"; fail=1; }
same() { if cmp -s "$1" "$2"; then ok "$3"; else bad "$3"; fi; }  # same <결과> <정답> <이름>

echo "== 실행: merge → table → evaluate =="
run merge
run table
run evaluate > "$WORK/evaluate.log"
echo "(평가 출력: $WORK/evaluate.log)"

echo "== 1) 0단계와 동일 =="
for f in archive/merged_2018_10min.csv archive/table_3h.csv reports/baseline/preds_3h.csv; do
  same "$WORK/$f" "$SRC/$f" "$f"
done

echo "== 2) 설비용량 변경 점검 =="
# metrics_3h.csv 컬럼: scheme,method,n,NMAE%_all,NMAE%_normal,... (9개). paste로 붙이면 새 파일은 +9 컬럼
if paste -d, "$SRC/reports/baseline/metrics_3h.csv" "$WORK/reports/baseline/metrics_3h.csv" |
   awk -F, -v o="$OLD_CAP" -v n="$NEW_CAP" '
     NR > 1 {
       if ($1 != $10 || $2 != $11 || $3 != $12) bad = 1          # 같은 scheme·method·표본 수
       for (c = 4; c <= 5; c++) { d = $c * o / n - $(c + 9); if (d < 0) d = -d; if (d > 0.011) bad = 1 }
     }
     END { exit bad }'; then
  ok "기준선 NMAE = 0단계 × $OLD_CAP/$NEW_CAP (표본 수 동일)"
else
  bad "기준선 NMAE가 분모 변경만으로 설명되지 않음: paste -d, $SRC/reports/baseline/metrics_3h.csv $WORK/reports/baseline/metrics_3h.csv"
fi

echo "== 3) 모델 저장 → 로드 → 추론 =="
run train --until 2018-12-01 --model models/lgbm_until_2018-12-01.txt --curve models/curve_until_2018-12-01.json
run predict --model models/lgbm_until_2018-12-01.txt --start 2018-12-01 --end 2019-01-01 --out preds/2018-12.csv
# 정답: 이번 evaluate의 lgbm/preds_3h.csv에서 scheme=expanding, month=12인 행의 t와 p_lgbm(마지막 컬럼)
awk -F, 'NR>1 && $1=="expanding" && $3==12 {print $2","$NF}' "$WORK/reports/lgbm/preds_3h.csv" > "$WORK/expected_2018-12.csv"
tail -n +2 "$WORK/preds/2018-12.csv" > "$WORK/actual_2018-12.csv"
n=$(wc -l < "$WORK/expected_2018-12.csv")
if [ "$n" -gt 0 ] && cmp -s "$WORK/actual_2018-12.csv" "$WORK/expected_2018-12.csv"; then
  ok "12월 추론 ${n}구간 = expanding 12월 fold"
else
  bad "12월 추론 (정답 ${n}행): diff $WORK/expected_2018-12.csv $WORK/actual_2018-12.csv"
fi

echo "== 4) 0.4.0 예측 입력·기준선 곡선 =="
M=models/lgbm_until_2018-12-01.txt C=models/curve_until_2018-12-01.json G=archive/gfs_0p25_2018_dayahead.csv
run predict --model $M --start 2018-01-01 --end 2019-01-01 --out preds/year_table.csv
run predict --gfs $G --model $M --start 2018-01-01 --end 2019-01-01 --out preds/year_gfs.csv
n=$(($(wc -l < "$WORK/preds/year_table.csv") - 1))
same "$WORK/preds/year_gfs.csv" "$WORK/preds/year_table.csv" "GFS 회차 경로 예측 = 테이블 경로 예측 (${n}구간)"
run predict --gfs $G --model $M --curve $C --start 2018-12-01 --end 2019-01-01 --out preds/2018-12_gfs.csv
# 정답: expanding 12월의 t와 p_gfs_curve_dir(뒤에서 두 번째 컬럼). 예측 파일은 t,pred_kw,base_kw
awk -F, 'NR>1 && $1=="expanding" && $3==12 {print $2","$(NF-1)}' "$WORK/reports/lgbm/preds_3h.csv" > "$WORK/expected_base_2018-12.csv"
tail -n +2 "$WORK/preds/2018-12_gfs.csv" | cut -d, -f1,3 > "$WORK/actual_base_2018-12.csv"
tail -n +2 "$WORK/preds/2018-12_gfs.csv" | cut -d, -f1,2 > "$WORK/actual_gfs_2018-12.csv"
same "$WORK/actual_base_2018-12.csv" "$WORK/expected_base_2018-12.csv" "저장한 곡선의 12월 기준선 = expanding 12월 GFS+풍향 곡선"
same "$WORK/actual_gfs_2018-12.csv" "$WORK/expected_2018-12.csv" "GFS 회차 경로 12월 LightGBM = expanding 12월 fold"

echo "== 5) 기준 결과 ($REF) =="
if [ -d "$REF/reports" ]; then
  for f in baseline/metrics_3h.csv lgbm/metrics_3h.csv lgbm/preds_3h.csv; do
    same "$WORK/reports/$f" "$REF/reports/$f" "reports/$f"
  done
elif [ "$fail" -eq 0 ]; then
  mkdir -p "$REF" && cp -a "$WORK/reports" "$WORK/evaluate.log" "$REF/"
  echo "NEW   기준 결과가 없어 이번 결과를 기준으로 저장: $REF"
else
  echo "SKIP  1~4에 차이가 있어 기준 결과를 저장하지 않음"
fi

if [ "$fail" -eq 0 ]; then
  echo "3단계 검증 통과"
else
  echo "차이가 있습니다. 작업 폴더에서 확인하세요: $WORK"
  exit 1
fi
