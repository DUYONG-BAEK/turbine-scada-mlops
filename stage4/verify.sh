#!/usr/bin/env bash
# 4단계 완료 확인: Airflow로 2018년 1년(366틱)을 흘려보내고 결과를 정답과 비교한다. 호스트에서 root로 실행.
#   stage4/verify.sh --reset   이전 재생 결과(S3 파이프라인 데이터, 등록 모델 windfc-lgbm)를 지우고 처음부터
#   stage4/verify.sh           이어서 (이미 끝났으면 확인만)
#  1) windfc_feed(366틱) → windfc_pipeline이 학습할 월말마다 학습·등록·평가하고 스스로 다시 실행 → 끝까지 대기
#  2) 파이프라인 실행 중 실패 없음, 적재 마지막 날 2018-12-31, 마지막 학습 기준일 2019-01-01, 검증 기록 366개
#  3) MLflow: 버전 10개, challenger = 마지막 버전, 직전 버전 평가(4~12월) = 정답 expanding (check_mlflow.py)
#  4) 마지막 학습 테이블·병합 CSV(s3://windfc/train/2019-01-01/) = 0단계 결과 (바이트)
# 1년 재생은 태스크마다 파드가 떠서 오래 걸린다 (수십 분).
set -euo pipefail
. "$(dirname "$0")/common.sh"

REF=${REF:-$SRC/ref/windfc-0.2.0}
TIMEOUT_MIN=${TIMEOUT_MIN:-180}
PF_PORT=15001
af() { kubectl -n "$NS" exec deploy/$RELEASE-scheduler -c scheduler -- "$@"; }
pass() { echo "PASS: $*"; }

# MLflow 연결 (호스트 → 클러스터). check_mlflow.py를 windfc 이미지로 실행
k3s kubectl -n mlflow port-forward svc/mlflow "$PF_PORT:5000" >/dev/null 2>&1 &   # 함수가 아닌 실제 프로세스라야 종료할 수 있다
PF_PID=$!
WORK=$(mktemp -d /var/tmp/stage4-verify.XXXXXX)
trap 'kill $PF_PID 2>/dev/null || true' EXIT
sleep 3
mlflow_py() {
  podman run --rm -i --pull=never --network host -v "$WORK:/w:Z" \
    -e MLFLOW_TRACKING_URI="http://127.0.0.1:$PF_PORT" \
    --entrypoint python "$WINDFC_IMAGE" - "$@" < "$HERE/check_mlflow.py"
}

# 0. 준비: DAG 등록, (--reset이면) 이전 결과 삭제
for d in windfc_feed windfc_pipeline; do
  [[ $(psql_q "SELECT count(*) FROM dag WHERE dag_id = '$d'") == 1 ]] \
    || die "DAG $d 가 등록되지 않음 (dags/를 GitHub에 푸시했는지 확인)"
done
errs=$(psql_q "SELECT filename || ': ' || left(stacktrace, 300) FROM import_error")
[[ -z $errs ]] || { echo "$errs"; die "DAG import 오류"; }
pass "DAG windfc_feed, windfc_pipeline 등록"
if [[ ${1:-} == --reset ]]; then
  running=$(psql_q "SELECT count(*) FROM dag_run WHERE dag_id IN ('windfc_feed', 'windfc_pipeline') AND state IN ('queued', 'running')")
  [[ $running == 0 ]] || die "실행 중인 windfc DAG가 있어 지우지 않습니다 ($running개)"
  log "이전 결과 삭제: s3://$DATA_BUCKET/{landing,raw,validation,state,train}/, 등록 모델 windfc-lgbm"
  s3tool delete-prefix "$DATA_BUCKET" landing/ raw/ validation/ state/ train/
  mlflow_py reset
fi

# 1. 재생 (이미 끝났으면 건너뜀)
state_of() { s3tool cat "$DATA_BUCKET" "$1" | python3 -c 'import json,sys; t=sys.stdin.read(); print(json.loads(t).get(sys.argv[1], "") if t else "")' "$2"; }
since=$(psql_q "SELECT coalesce(max(id), 0) FROM dag_run WHERE dag_id = 'windfc_pipeline'")
if [[ $(state_of state/train.json last_until) != 2019-01-01 ]]; then
  log "windfc_feed 실행 (366틱)"
  af airflow dags trigger windfc_feed -c '{"days": 366}' >/dev/null
  log "파이프라인 대기 (최대 ${TIMEOUT_MIN}분, 1분마다 진행 상황)"
  for i in $(seq "$TIMEOUT_MIN"); do
    sleep 60
    failed=$(psql_q "SELECT count(*) FROM dag_run WHERE dag_id IN ('windfc_feed', 'windfc_pipeline') AND state = 'failed' AND id > $since")
    [[ $failed == 0 ]] || die "실패한 DAG 실행 ${failed}개 (UI에서 확인: 태스크 로그는 s3://$LOG_BUCKET)"
    last=$(state_of state/ingest.json last_date); trained=$(state_of state/train.json last_until)
    active=$(psql_q "SELECT count(*) FROM dag_run WHERE dag_id IN ('windfc_feed', 'windfc_pipeline') AND state IN ('queued', 'running')")
    echo "  ${i}분: 적재 ${last:-없음}, 학습 ${trained:-없음}, 실행 중 ${active}개"
    [[ $last == 2018-12-31 && $trained == 2019-01-01 && $active == 0 ]] && break
  done
fi

# 2. 파이프라인 상태
fail=0
[[ $(state_of state/ingest.json last_date) == 2018-12-31 ]] && pass "적재 마지막 날 2018-12-31" || { echo "FAIL: 적재가 끝나지 않음"; fail=1; }
[[ $(state_of state/train.json last_until) == 2019-01-01 ]] && pass "마지막 학습 기준일 2019-01-01" || { echo "FAIL: 학습이 끝나지 않음"; fail=1; }
n_val=$(s3tool count "$DATA_BUCKET" validation/)
[[ $n_val == 366 ]] && pass "검증 기록 366개" || { echo "FAIL: 검증 기록 ${n_val}개"; fail=1; }
runs=$(psql_q "SELECT state || ' ' || count(*) FROM dag_run WHERE dag_id = 'windfc_pipeline' AND id > $since GROUP BY state")
echo "      이번 windfc_pipeline 실행: ${runs:-없음 (이미 끝난 상태에서 확인만)}"

# 3. MLflow
echo "== MLflow (check_mlflow.py) =="
cp "$REF/reports/lgbm/preds_3h.csv" "$WORK/ref_preds.csv"
mlflow_py check /w/ref_preds.csv || fail=1

# 4. 마지막 학습 테이블 = 0단계
for f in table_3h.csv merged_2018_10min.csv; do
  S3TOOL_MOUNT=(-v "$WORK:/w:Z")
  s3tool get "$DATA_BUCKET" "train/2019-01-01/$f" "/w/$f"
  S3TOOL_MOUNT=()
  if cmp -s "$WORK/$f" "$SRC/archive/$f"; then pass "s3://$DATA_BUCKET/train/2019-01-01/$f = 0단계"; else echo "FAIL: $f 다름 ($WORK/$f)"; fail=1; fi
done

if [[ $fail == 0 ]]; then
  rm -rf "$WORK"
  echo "4단계 검증 통과"
else
  echo "차이가 있습니다. 작업 폴더: $WORK"
  exit 1
fi
