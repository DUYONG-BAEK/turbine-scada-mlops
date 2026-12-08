#!/usr/bin/env bash
# 5단계 완료 확인: 운영 시나리오로 2018년을 재생하고 결과를 확인한다. 호스트에서 root로 실행.
#   stage5/verify.sh --reset   이전 재생 결과(S3 파이프라인 데이터, 등록 모델, DB 예측·실측·대결)를 지우고 처음부터
#   stage5/verify.sh           이어서 (끝난 단계는 건너뛰고 확인만)
# 시나리오 (계획서 5장 "5단계 설계 결정")
#  1) 운영 전: windfc_feed 244틱(2017-12-31 ~ 2018-08-31) → 파이프라인이 묶음 적재, 학습은 8/31 틱에 1~8월 모델(v1) 하나
#  2) 운영 시작: 이 스크립트가 사람 역할로 1~8월 모델 v1(until 2018-09-01)을 champion으로 지정 → 파이프라인 실행 1번 → 9/1 예측
#  3) 운영: windfc_feed가 나머지 122틱을 FEED_INTERVAL초(기본 5)마다 하루씩 → 파이프라인 tick이 도착한 날을 하루씩 이어서 처리
#     (실측·대결 채점·승격, 다음 날 예측). 월말에는 멈춰 학습한 뒤 다시 실행되어 이어받는다 (0.5.3)
#  4) check_serving.py: 완전성, 시점 누수, 대결·승격 재현, 예측 재계산, 9월 = 정답, 실측 = 학습 테이블
#  5) check_api.py (0.6.0): API champion = alias, curl 응답 = DB, 404·422, 롤백(alias 이동)·alias 삭제(503) 후 원래대로 되돌림
#  6) check_grafana.py: 데이터 소스 접속, 배포된 대시보드 = git, 패널마다 데이터, 표시 값 = DB에서 따로 계산
# 5)·6) 전에 stage5/install-api.sh, stage5/install-grafana.sh. 재생이 끝난 뒤 다시 실행하면 1)~3)은 건너뛰고 확인만 한다
# 운영 구간은 122틱 × FEED_INTERVAL초 (기본 5초면 약 10분). 진행 상황과 하루당 시간을 1분마다 출력
set -euo pipefail
WINDFC_IMAGE=${WINDFC_IMAGE:-localhost:5000/windfc:0.8.0}
S5="$(cd "$(dirname "$0")" && pwd)"
. "$S5/../stage4/common.sh"            # NS=airflow, psql_q(Airflow 메타DB), s3tool, DATA_BUCKET, REF 위치(SRC)
HERE="$(cd "$S5/../stage4" && pwd)"    # s3tool이 stage4/s3tool.py를 쓴다
WINDFC_ENV=/etc/mlops/windfc.env
[[ -r $WINDFC_ENV ]] || die "$WINDFC_ENV 이 없습니다 (stage5/install-db.sh)"
. "$WINDFC_ENV"

REF=${REF:-$SRC/ref/windfc-0.2.0}
TIMEOUT_MIN=${TIMEOUT_MIN:-300}        # 운영 구간 대기 한도 (분)
FEED_INTERVAL=${FEED_INTERVAL:-5}      # 운영 구간 틱 간격 (초). windfc_pipeline WAIT(30초)보다 짧게. 처리가 느리면 밀렸다가 따라잡는다
PF_PORT=15002
API_PORT=18001                         # windfc-api port-forward
GRAFANA_PORT=13001                     # Grafana port-forward
API_WAIT=${API_WAIT:-60}               # API가 alias를 따라올 때까지 기다리는 한도(초). 확인 주기 10초 (stage5/k8s/api.yaml)
GRAFANA_ENV=/etc/mlops/grafana.env
DAGS="'windfc_feed', 'windfc_pipeline'"
af() { kubectl -n "$NS" exec deploy/$RELEASE-scheduler -c scheduler -- "$@"; }
pass() { echo "PASS: $*"; }
wdb() { podman exec "$PG_CONTAINER" psql -U "$PG_SU" -d windfc -tAc "$1"; }   # 5단계 DB 조회

# windfc 이미지로 호스트에서 실행: MLflow(port-forward), DB, S3 (파이프라인 파드와 같은 환경변수)
PF_PIDS=()
trap 'kill "${PF_PIDS[@]}" 2>/dev/null || true' EXIT
k3s kubectl -n mlflow port-forward svc/mlflow "$PF_PORT:5000" >/dev/null 2>&1 &
PF_PIDS+=($!)
WORK=$(mktemp -d /var/tmp/stage5-verify.XXXXXX)
sleep 3
windfc_run() {
  podman run --rm -i --pull=never --network host -v "$WORK:/w:Z" \
    -e MLFLOW_TRACKING_URI="http://127.0.0.1:$PF_PORT" \
    -e WINDFC_DB_URL="postgresql://windfc:$WINDFC_DB_PASSWORD@127.0.0.1:5432/windfc" \
    -e WINDFC_STORE="s3://$DATA_BUCKET" -e AWS_ENDPOINT_URL=http://127.0.0.1:8333 \
    -e AWS_ACCESS_KEY_ID -e AWS_SECRET_ACCESS_KEY -e AWS_DEFAULT_REGION=us-east-1 \
    -e AWS_REQUEST_CHECKSUM_CALCULATION=when_required -e AWS_RESPONSE_CHECKSUM_VALIDATION=when_required "$@"
}
check_py() { windfc_run --entrypoint python "$WINDFC_IMAGE" - "$@" < "$S5/check_serving.py"; }
check_api() { windfc_run --entrypoint python "$WINDFC_IMAGE" - "http://127.0.0.1:$API_PORT" "$API_WAIT" < "$S5/check_api.py"; }
check_grafana() { windfc_run -e GRAFANA_PASSWORD="$GRAFANA_ADMIN_PASSWORD" --entrypoint python "$WINDFC_IMAGE" - \
                    "http://127.0.0.1:$GRAFANA_PORT" /w/dashboard.json < "$S5/check_grafana.py"; }
champion_now() { windfc_run --entrypoint python "$WINDFC_IMAGE" -c 'from windfc import registry; print(registry.champion_version() or "")'; }
state_of() { s3tool cat "$DATA_BUCKET" "$1" | python3 -c 'import json,sys; t=sys.stdin.read(); print(json.loads(t).get(sys.argv[1], "") if t else "")' "$2"; }
has_key() { [[ -n $(s3tool cat "$DATA_BUCKET" "$1") ]]; }
active() { psql_q "SELECT count(*) FROM dag_run WHERE dag_id IN ($DAGS) AND state IN ('queued', 'running')"; }
n_forecast() { wdb "SELECT count(*) FROM forecast WHERE role = 'champion'"; }

# 0. 준비
podman image exists "$WINDFC_IMAGE" || die "$WINDFC_IMAGE 이미지가 없습니다 (stage3/build.sh)"
kubectl -n "$NS" get secret windfc-db >/dev/null || die "Secret $NS/windfc-db 가 없습니다 (stage5/install-db.sh)"
api_image=$(kubectl -n windfc get deploy windfc-api -o jsonpath='{.spec.template.spec.containers[0].image}' 2>/dev/null) \
  || die "windfc-api가 없습니다 (stage5/install-api.sh)"
[[ $api_image == "$WINDFC_IMAGE" ]] || die "windfc-api 이미지 $api_image ≠ $WINDFC_IMAGE (stage5/install-api.sh 다시 실행)"
kubectl -n monitoring get svc kps-grafana >/dev/null || die "Grafana가 없습니다 (stage5/install-grafana.sh)"
[[ -r $GRAFANA_ENV ]] || die "$GRAFANA_ENV 이 없습니다 (stage5/install-grafana.sh)"
. "$GRAFANA_ENV"
errs=$(psql_q "SELECT filename || ': ' || left(stacktrace, 300) FROM import_error")
[[ -z $errs ]] || { echo "$errs"; die "DAG import 오류"; }
# dag-processor가 마지막으로 파싱한 DAG 소스 (스케줄러 컨테이너에는 DAG 폴더가 없을 수 있어 메타DB로 본다)
src=$(psql_q "SELECT source_code FROM dag_code WHERE dag_id = 'windfc_pipeline' ORDER BY last_updated DESC LIMIT 1")
[[ $src == *'windfc_pod("tick"'* && $src == *'FIRST_TRAIN = "2018-09-01"'* ]] \
  || die "windfc_pipeline이 5단계 DAG(tick 태스크, FIRST_TRAIN 2018-09-01)가 아닙니다 (main에 머지돼 git-sync·dag-processor에 반영됐는지 확인)"
check_dag_images "$WINDFC_IMAGE" windfc_feed windfc_pipeline
pass "5단계 DAG (windfc_pipeline: tick → (월말) 학습 → forecast, 첫 학습 2018-09-01), DAG 이미지 $WINDFC_IMAGE (windfc_feed, windfc_pipeline)"
if [[ ${1:-} == --reset ]]; then
  [[ $(active) == 0 ]] || die "실행 중인 windfc DAG가 있어 지우지 않습니다"
  log "이전 결과 삭제: s3://$DATA_BUCKET/{landing,raw,validation,state,train}/, 등록 모델, DB 예측·실측·대결"
  s3tool delete-prefix "$DATA_BUCKET" landing/ raw/ validation/ state/ train/
  check_py reset
fi
since=$(psql_q "SELECT coalesce(max(id), 0) FROM dag_run")

# DAG 실행이 끝날 때까지 기다린다. 사용: wait_for <설명> <한도(분)> <조건 명령...>
wait_for() {
  local desc=$1 limit=$2 t0=$SECONDS f0 i failed last trained n per
  shift 2
  f0=$(n_forecast)
  log "$desc (최대 ${limit}분)"
  for i in $(seq "$limit"); do
    sleep 60
    failed=$(psql_q "SELECT count(*) FROM dag_run WHERE dag_id IN ($DAGS) AND state = 'failed' AND id > $since")
    [[ $failed == 0 ]] || die "실패한 DAG 실행 ${failed}개 (UI에서 확인: 태스크 로그는 s3://$LOG_BUCKET)"
    last=$(state_of state/ingest.json last_date); trained=$(state_of state/train.json last_until); n=$(n_forecast)
    per=""; (( n > f0 )) && per=" (하루당 $(( (SECONDS - t0) * 8 / (n - f0) ))초)"   # 예측이 늘어난 뒤에만 (운영 구간)
    echo "  ${i}분: 적재 ${last:-없음}, 학습 ${trained:-없음}, champion 예측 $((n / 8))일${per}, 실행 중 $(active)개"
    "$@" && { log "완료: $(( (SECONDS - t0) / 60 ))분"; return 0; }
  done
  die "$desc: ${limit}분 안에 끝나지 않음"
}

# 1. 운영 전 (2017-12-31 ~ 2018-08-31 묶음 적재, 8/31 틱에 첫 학습)
phase1_done() { [[ $(state_of state/ingest.json last_date) > 2018-08-30 && $(state_of state/train.json last_until) > 2018-08-31 && $(active) == 0 ]]; }
if ! has_key landing/2017-12-31/manifest.json; then
  log "windfc_feed 실행 (244틱: 2017-12-31 ~ 2018-08-31)"
  af airflow dags trigger windfc_feed -c '{"days": 244}' >/dev/null
fi
phase1_done || wait_for "운영 전 적재·학습 대기" 120 phase1_done
pass "운영 전: 적재 $(state_of state/ingest.json last_date), 학습 기준일 $(state_of state/train.json last_until)"

# 2. 운영 시작: 사람 역할로 1~8월 모델(until 2018-09-01)을 champion으로 지정하고 파이프라인을 한 번 실행 → 9/1 예측
golive_done() { [[ $(wdb "SELECT count(*) FROM forecast WHERE role = 'champion' AND target_time < '2018-09-02'") == 8 && $(active) == 0 ]]; }
if [[ -z $(champion_now) ]]; then
  windfc_run "$WINDFC_IMAGE" champion --until 2018-09-01 --reason "운영 시작 (stage5/verify.sh가 사람 역할)"
fi
if ! golive_done; then
  [[ $(active) == 0 ]] && af airflow dags trigger windfc_pipeline >/dev/null
  wait_for "운영 시작: 9/1 예측 대기" 15 golive_done
fi
pass "운영 시작: champion v$(champion_now), 9/1 예측 8구간"

# 3. 운영 (나머지 틱, FEED_INTERVAL초마다 하루씩)
phase3_done() { [[ $(state_of state/ingest.json last_date) == 2018-12-31 && $(state_of state/train.json last_until) == 2019-01-01 && $(active) == 0 ]]; }
if ! has_key landing/2018-09-01/manifest.json; then
  log "windfc_feed 실행 (나머지 122틱: 2018-09-01 ~ 2018-12-31, ${FEED_INTERVAL}초 간격)"
  af airflow dags trigger windfc_feed -c "{\"days\": 122, \"interval\": $FEED_INTERVAL}" >/dev/null
fi
phase3_done || wait_for "운영 구간 재생 대기" "$TIMEOUT_MIN" phase3_done
runs=$(psql_q "SELECT state || ' ' || count(*) FROM dag_run WHERE dag_id = 'windfc_pipeline' AND id > $since GROUP BY state")
pass "운영 끝: 적재 2018-12-31, 학습 기준일 2019-01-01 (이번 windfc_pipeline 실행: ${runs:-없음})"

# 4. 확인
echo "== check_serving.py =="
cp "$REF/reports/lgbm/preds_3h.csv" "$WORK/ref_preds.csv"
check_py check /w/ref_preds.csv || { echo "차이가 있습니다. 작업 폴더: $WORK"; exit 1; }
pass "재생 결과 (check_serving.py)"

# 5. API (check_serving.py 다음: alias를 잠시 옮겼다가 되돌린다)
echo "== check_api.py =="
k3s kubectl -n windfc port-forward svc/windfc-api "$API_PORT:8000" >/dev/null 2>&1 &
PF_PIDS+=($!)
sleep 3
check_api || { echo "API 확인 실패 (로그: kubectl -n windfc logs deploy/windfc-api)"; exit 1; }
pass "API (check_api.py)"

# 6. Grafana
echo "== check_grafana.py =="
k3s kubectl -n monitoring port-forward svc/kps-grafana "$GRAFANA_PORT:80" >/dev/null 2>&1 &
PF_PIDS+=($!)
sleep 3
cp "$S5/grafana/windfc.json" "$WORK/dashboard.json"
check_grafana || { echo "Grafana 확인 실패 (로그: kubectl -n monitoring logs deploy/kps-grafana -c grafana)"; exit 1; }
pass "Grafana (check_grafana.py)"
rm -rf "$WORK"
echo "5단계 검증 통과"
