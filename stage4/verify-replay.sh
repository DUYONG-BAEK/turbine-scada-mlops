#!/usr/bin/env bash
# windfc 0.3.0 재생 검증: Airflow·S3·MLflow 없이 podman + 로컬 폴더 저장소로 2018년 1년을 하루씩 흘려보낸다.
# 호스트에서 root로 실행 (stage3/build.sh 다음).
#  1) 공급 366틱 → 적재(학습할 월말마다 멈춤) → 월말마다 prepare → train. register 대신 state/train.json을 직접 쓴다
#  2) 4~12월용 모델 9개의 해당 월 예측 = 정답(ref/windfc-0.2.0) expanding의 p_lgbm
#  3) 마지막 prepare(2019-01-01)의 병합 CSV·테이블 = 0단계 결과(바이트), 이어 붙인 원본 = 원본 파일(줄 순서는 달라도 됨)
#  4) 틱 366개 모두 manifest와 검증 기록(ok)이 있음. SCADA가 없는 날 수를 보여 준다
# MLflow 등록(register)·직전 버전 평가(evaluate-prev)는 클러스터가 필요해서 4단계 verify.sh에서 확인한다.
set -euo pipefail
cd "$(dirname "$0")"

IMAGE=${IMAGE:-localhost:5000/windfc:0.3.0}
SRC=${SRC:-/data/mlops}                     # 0단계 프로젝트 루트: 원본과 0단계 결과
REF=${REF:-$SRC/ref/windfc-0.2.0}           # 0.2.0 기준 결과
WORK=$(mktemp -d /var/tmp/replay-verify.XXXXXX)
STORE=$WORK/store                           # 저장소 (컨테이너 /store)
RUN=$WORK/run                               # 작업 폴더 (컨테이너 /work)
echo "작업 폴더: $WORK"

mkdir -p "$STORE/source" "$STORE/state" "$RUN"
cp "$SRC"/archive/{T1.csv,gfs_0p25_2018_dayahead.csv,weather_2018_era5.csv} "$STORE/source/"

run() { podman run --rm -v "$STORE:/store:Z" -v "$RUN:/work:Z" -e WINDFC_STORE=file:///store "$IMAGE" "$@"; }
json() { python3 -c 'import json,sys; v=json.load(open(sys.argv[1]))[sys.argv[2]]; print("" if v is None else v)' "$@"; }
fail=0
ok()  { echo "OK    $1"; }
bad() { echo "DIFF  $1"; fail=1; }
same() { if cmp -s "$1" "$2"; then ok "$3"; else bad "$3"; fi; }

echo "== 1) 재생 =="
run feed --days 1000 > "$WORK/feed.log"
tail -n 2 "$WORK/feed.log"
untils=()
while :; do
  run ingest --stop-at-month-end --result /work/ingest.json | grep '^INGEST'
  until=$(json "$RUN/ingest.json" train_until)
  [ -n "$until" ] || break
  run prepare --until "$until" | grep -E '^(행|valid)'
  run train --until "$until" --model "models/$until.txt"
  printf '{"last_until": "%s"}' "$until" > "$STORE/state/train.json"   # register가 하는 일
  untils+=("$until")
done
[ "$(json "$RUN/ingest.json" pending_left)" = 0 ] && ok "적재 끝 (남은 날짜 0)" || bad "적재가 끝나지 않음"
[ "${#untils[@]}" -eq 10 ] && ok "학습 10번: ${untils[*]}" || bad "학습 ${#untils[@]}번 (10번이어야 함): ${untils[*]}"

echo "== 2) 월별 모델 예측 = 정답 expanding =="
# 마지막 prepare(2019-01-01)의 테이블에 1년 전체가 있다. 모델 u는 u가 속한 달을 예측한다
for u in "${untils[@]}"; do
  m=$((10#${u:5:2}))
  [ "${u:0:4}" = 2018 ] || continue                 # 2019-01-01 모델은 정답이 없음
  run predict --model "models/$u.txt" --start "$u" --end "$(date -d "$u +1 month" +%F)" --out "preds/$u.csv" > /dev/null
  awk -F, -v m="$m" 'NR>1 && $1=="expanding" && $3==m {print $2","$NF}' "$REF/reports/lgbm/preds_3h.csv" > "$WORK/expected_$u.csv"
  tail -n +2 "$RUN/preds/$u.csv" > "$WORK/actual_$u.csv"
  n=$(wc -l < "$WORK/expected_$u.csv")
  if [ "$n" -gt 0 ] && cmp -s "$WORK/actual_$u.csv" "$WORK/expected_$u.csv"; then
    ok "$m월 ${n}구간 (모델 until $u)"
  else
    bad "$m월 (모델 until $u): diff $WORK/expected_$u.csv $WORK/actual_$u.csv"
  fi
done

echo "== 3) 마지막 조립·병합·테이블 = 원본·0단계 =="
# 이어 붙인 원본: 하루치를 날짜(틱) 순서로 붙이므로 원본의 줄 순서와 다를 수 있다 (GFS는 회차 단위로 묶임).
# 바이트가 다르면 줄을 정렬해 비교한다. 학습에 쓰이는 병합 CSV·테이블은 바이트로 비교한다
for f in T1.csv gfs_0p25_2018_dayahead.csv weather_2018_era5.csv; do
  if cmp -s "$RUN/archive/$f" "$SRC/archive/$f"; then
    ok "archive/$f"
  elif cmp -s <(sort "$RUN/archive/$f") <(sort "$SRC/archive/$f"); then
    ok "archive/$f (줄 순서만 다름)"
  else
    bad "archive/$f: diff <(sort $RUN/archive/$f) <(sort $SRC/archive/$f)"
  fi
done
for f in merged_2018_10min.csv table_3h.csv; do
  same "$RUN/archive/$f" "$SRC/archive/$f" "archive/$f"
done

echo "== 4) manifest·검증 기록 =="
python3 - "$STORE" <<'PY' && ok "틱 366개 모두 manifest와 검증 통과 기록" || bad "manifest·검증 기록 이상"
import json, sys
from pathlib import Path
s = Path(sys.argv[1])
mans = sorted(s.glob("landing/*/manifest.json"))
vals = {p.stem: json.loads(p.read_text()) for p in s.glob("validation/*.json")}
no_scada = [m.parent.name for m in mans if json.loads(m.read_text())["rows"]["scada"] == 0]
print(f"      틱 {len(mans)}개 ({mans[0].parent.name} ~ {mans[-1].parent.name}), SCADA가 없는 날 {len(no_scada)}일: {', '.join(no_scada)}")
print(f"      SCADA가 일부만 있는 날 {sum(1 for v in vals.values() if 0 < v['detail'].get('scada', {}).get('missing_steps', 0) < 144)}일")
sys.exit(0 if len(mans) == 366 and len(vals) == 366 and all(v["ok"] for v in vals.values()) else 1)
PY

if [ "$fail" -eq 0 ]; then
  echo "재생 검증 통과"
else
  echo "차이가 있습니다. 작업 폴더에서 확인하세요: $WORK"
  exit 1
fi
