#!/usr/bin/env bash
# 7단계 완료 확인 (계획서 6장 7단계: 인위적으로 넣은 드리프트에 알림·재학습 동작. 인위적 정지는 리포트에서 '터빈'으로 분류되고
# 재학습은 안 일어남). 호스트에서 root로, stage7/install.sh 다음에 실행.
#   stage7/verify.sh natural [--reset]   자연 재생: stage5/verify.sh(재생·5단계 확인)를 그대로 실행한 뒤
#                                        리포트 122일, 판단 대기 0건, Prometheus 지표 0·알림 없음을 확인
#   stage7/verify.sh inject [--reset]    주입 재생: 공급기가 GFS 풍속 × 0.8(11/01 예보부터)과 터빈 정지(10/20~22)를 넣어 보낸다.
#                                        판단 대기가 생기면 알림 → windfc_decision DAG가 뜨는지 보고, 사람 역할로 답한다
#                                        (첫 번째 재학습, 그다음은 안 함). 끝나면 분류·판단·재학습·대결을 확인
# --reset: 이전 재생 결과(S3 파이프라인 데이터, 등록 모델, DB)를 지우고 처음부터. 없으면 이어서
# 주입 재생 뒤 DB·저장소에는 주입된 결과가 남는다. 5단계 상태로 돌리려면 stage7/verify.sh natural --reset
set -euo pipefail
MODE=${1:-}
[[ $MODE == natural || $MODE == inject ]] || { echo "사용: $0 natural|inject [--reset]" >&2; exit 2; }
shift
WINDFC_IMAGE=${WINDFC_IMAGE:-localhost:5000/windfc:0.8.0}
S7="$(cd "$(dirname "$0")" && pwd)"
S5="$(cd "$S7/../stage5" && pwd)"
. "$S7/../stage4/common.sh"            # NS=airflow, psql_q(Airflow 메타DB), s3tool, DATA_BUCKET, AIRFLOW_ENV
HERE="$(cd "$S7/../stage4" && pwd)"    # s3tool이 stage4/s3tool.py를 쓴다
WINDFC_ENV=/etc/mlops/windfc.env
[[ -r $WINDFC_ENV ]] || die "$WINDFC_ENV 이 없습니다 (stage5/install-db.sh)"
. "$WINDFC_ENV"
[[ -r $AIRFLOW_ENV ]] || die "$AIRFLOW_ENV 이 없습니다 (4단계)"
. "$AIRFLOW_ENV"

INJECT=wind08,stop
TIMEOUT_MIN=${TIMEOUT_MIN:-300}        # 주입 재생 운영 구간 대기 한도 (분)
FEED_INTERVAL=${FEED_INTERVAL:-5}      # 운영 구간 틱 간격 (초, stage5/verify.sh와 같음)
ALERT_WAIT_MIN=${ALERT_WAIT_MIN:-10}   # 판단 대기 기록 → windfc_decision 실행까지 한도 (지표 수집 30초 + 규칙 평가 + 웹훅)
DECIDE_WAIT_MIN=${DECIDE_WAIT_MIN:-60} # 답한 뒤 판단 DAG(재학습 경로 포함)가 끝날 때까지 한도
PF_PORT=15003                          # MLflow port-forward (stage5/verify.sh의 15002와 겹치지 않게)
AF_PORT=18081                          # Airflow API port-forward
PROM_PORT=19090                        # Prometheus port-forward
DAGS="'windfc_feed', 'windfc_pipeline', 'windfc_decision'"
pass() { echo "PASS: $*"; }
af() { kubectl -n "$NS" exec deploy/$RELEASE-scheduler -c scheduler -- "$@"; }
wdb() { podman exec "$PG_CONTAINER" psql -U "$PG_SU" -d windfc -tAc "$1"; }   # windfc DB 조회
active() { psql_q "SELECT count(*) FROM dag_run WHERE dag_id IN ($DAGS) AND state IN ('queued', 'running')"; }
state_of() { s3tool cat "$DATA_BUCKET" "$1" | python3 -c 'import json,sys; t=sys.stdin.read(); print(json.loads(t).get(sys.argv[1], "") if t else "")' "$2"; }
has_key() { [[ -n $(s3tool cat "$DATA_BUCKET" "$1") ]]; }

# 0. 준비 (공통)
podman image exists "$WINDFC_IMAGE" || die "$WINDFC_IMAGE 이미지가 없습니다 (stage3/build.sh)"
kubectl -n windfc rollout status deploy/windfc-monitor --timeout=60s >/dev/null || die "windfc-monitor가 없습니다 (stage7/install.sh)"
kubectl -n windfc get prometheusrule windfc >/dev/null || die "알림 규칙이 없습니다 (stage7/install.sh)"
[[ -n $(kubectl -n "$NS" get pods -l component=triggerer -o name) ]] \
  || die "Airflow triggerer 파드가 없습니다 (HITL 태스크는 triggerer에서 기다린다)"
errs=$(psql_q "SELECT filename || ': ' || left(stacktrace, 300) FROM import_error")
[[ -z $errs ]] || { echo "$errs"; die "DAG import 오류"; }
src=$(psql_q "SELECT source_code FROM dag_code WHERE dag_id = 'windfc_pipeline' ORDER BY last_updated DESC LIMIT 1")
[[ $src == *'result.get("paused")'* ]] || die "windfc_pipeline이 0.7.0 DAG(판단 대기면 멈춤)가 아닙니다 (main 머지·git-sync 확인)"
[[ -n $(psql_q "SELECT 1 FROM dag WHERE dag_id = 'windfc_decision' AND NOT is_stale") ]] \
  || die "windfc_decision DAG가 없습니다 (main 머지·git-sync 확인)"
api_image=$(kubectl -n windfc get deploy windfc-api -o jsonpath='{.spec.template.spec.containers[0].image}')
[[ $api_image == "$WINDFC_IMAGE" ]] || die "windfc-api 이미지 $api_image ≠ $WINDFC_IMAGE (stage5/install-api.sh 다시 실행)"
check_dag_images "$WINDFC_IMAGE" windfc_feed windfc_pipeline windfc_decision
pass "준비: 0.7.0 DAG(windfc_pipeline, windfc_decision), DAG 이미지 $WINDFC_IMAGE, triggerer, windfc-monitor, 알림 규칙, API $api_image"

PF_PIDS=()
WORK=$(mktemp -d /var/tmp/stage7-verify.XXXXXX)
trap 'kill "${PF_PIDS[@]}" 2>/dev/null || true; rm -rf "$WORK"' EXIT
pf() { k3s kubectl -n "$1" port-forward "svc/$2" "$3" >/dev/null 2>&1 & PF_PIDS+=($!); }
prom_svc=$(kubectl -n monitoring get svc -o name | grep -E -- '-prometheus$' | head -1)
[[ -n $prom_svc ]] || die "Prometheus 서비스를 찾지 못함 (monitoring)"
pf monitoring "${prom_svc#service/}" "$PROM_PORT:9090"
pf "$NS" "$RELEASE-api-server" "$AF_PORT:8080"
pf mlflow mlflow "$PF_PORT:5000"
sleep 3
# Prometheus 즉시 조회 → 결과 벡터를 "라벨 JSON 값" 줄로
prom() { curl -sf --get "http://127.0.0.1:$PROM_PORT/api/v1/query" --data-urlencode "query=$1" \
           | python3 -c 'import json,sys; [print(json.dumps(r["metric"], ensure_ascii=False), r["value"][1]) for r in json.load(sys.stdin)["data"]["result"]]'; }
windfc_run() {
  podman run --rm -i --pull=never --network host -v "$WORK:/w:Z" \
    -e MLFLOW_TRACKING_URI="http://127.0.0.1:$PF_PORT" \
    -e WINDFC_DB_URL="postgresql://windfc:$WINDFC_DB_PASSWORD@127.0.0.1:5432/windfc" \
    -e WINDFC_STORE="s3://$DATA_BUCKET" -e AWS_ENDPOINT_URL=http://127.0.0.1:8333 \
    -e AWS_ACCESS_KEY_ID -e AWS_SECRET_ACCESS_KEY -e AWS_DEFAULT_REGION=us-east-1 \
    -e AWS_REQUEST_CHECKSUM_CALCULATION=when_required -e AWS_RESPONSE_CHECKSUM_VALIDATION=when_required "$@"
}
champion_now() { windfc_run --entrypoint python "$WINDFC_IMAGE" -c 'from windfc import registry; print(registry.champion_version() or "")'; }
report_summary() {
  echo "== 리포트 (운영 구간) =="
  wdb "SELECT cause, count(*), round(avg(n_abn), 1) FROM daily_report GROUP BY cause ORDER BY cause" | sed 's/^/  원인|날 수|평균 비정상 구간: /'
  wdb "SELECT 'max |신호| ' || round(max(abs(signal))::numeric, 2) || '%p (' || (array_agg(day ORDER BY abs(signal) DESC NULLS LAST))[1] || ')' FROM daily_report" | sed 's/^/  /'
  echo "== 판단 =="
  wdb "SELECT day, round(signal::numeric, 2), round(resid_drift::numeric, 3), status, retrain_version FROM decision ORDER BY day" | sed 's/^/  /'
}

# ---------------------------------------------------------------- 자연 재생
if [[ $MODE == natural ]]; then
  log "stage5/verify.sh $* (재생과 5단계 확인. 판단 대기가 생기면 재생이 멈춰 시간 초과로 실패한다)"
  "$S5/verify.sh" "$@"
  n=$(wdb "SELECT count(*) FROM daily_report WHERE day BETWEEN '2018-09-01' AND '2018-12-31'")
  [[ $n == 122 ]] || die "리포트 ${n}일 (기대 122일: 2018-09-01 ~ 12-31)"
  [[ $(wdb "SELECT count(*) FROM daily_report WHERE cause IS NULL AND n_valid > 0") == 0 ]] || die "실측이 있는데 원인이 없는 날"
  pass "리포트 122일 (2018-09-01 ~ 12-31)"
  nd=$(wdb "SELECT count(resid_drift) FROM daily_report")
  (( nd > 0 )) || die "참고 드리프트가 하루도 계산되지 않음 (windfc-monitor 로그 확인)"
  pass "참고 드리프트 ${nd}일 계산 (windfc-monitor)"
  [[ $(wdb "SELECT count(*) FROM decision") == 0 ]] || { report_summary; die "자연 재생에서 판단 대기가 생김"; }
  pass "판단 대기 0건 (max |신호| $(wdb "SELECT round(max(abs(signal))::numeric, 2) FROM daily_report")%p < 12)"
  up=$(prom 'up{namespace="windfc", job="windfc-api"}')
  [[ $up == *' 1' ]] || die "Prometheus가 windfc-api /metrics를 수집하지 않음: ${up:-결과 없음}"
  v=$(prom 'windfc_decision_pending')
  [[ $v == *' 0' && $(wc -l <<< "$v") == 1 ]] || die "windfc_decision_pending ≠ 0: $v"
  [[ -z $(prom 'ALERTS{alertname="WindfcDecisionPending"}') ]] || die "판단 대기 알림이 떠 있음"
  pass "Prometheus: windfc-api 수집, windfc_decision_pending 0, 알림 없음 (신호 $(prom 'windfc_signal_pct' | awk '{print $NF}')%p)"
  report_summary
  echo "7단계 자연 재생 확인 통과"
  exit 0
fi

# ---------------------------------------------------------------- 주입 재생
since=$(psql_q "SELECT coalesce(max(id), 0) FROM dag_run")
if [[ ${1:-} == --reset ]]; then
  [[ $(active) == 0 ]] || die "실행 중인 windfc DAG가 있어 지우지 않습니다"
  log "이전 결과 삭제: s3://$DATA_BUCKET/{landing,raw,validation,state,train}/, 등록 모델, DB"
  s3tool delete-prefix "$DATA_BUCKET" landing/ raw/ validation/ state/ train/
  windfc_run --entrypoint python "$WINDFC_IMAGE" - reset < "$S5/check_serving.py"
  # 판단 실행 run_id는 decision-<날짜>라 이전 재생의 실행이 남아 있으면 같은 날 알림이 409(이미 있음)로 끝난다 (2026-12-08 0.8.0 검증에서 겪음)
  AIRFLOW_PASSWORD=$AIRFLOW_ADMIN_PASSWORD python3 "$S7/hitl.py" "http://127.0.0.1:$AF_PORT" windfc_decision --delete-runs
fi
failed_runs() { psql_q "SELECT count(*) FROM dag_run WHERE dag_id IN ($DAGS) AND state = 'failed' AND id > $since"; }
progress() {
  echo "  적재 $(state_of state/ingest.json last_date), 리포트 $(wdb "SELECT day || ' 신호 ' || coalesce(round(signal::numeric, 2)::text, '-') FROM daily_report ORDER BY day DESC LIMIT 1"), 실행 중 $(active)개"
}
# 조건이 참이 될 때까지 1분마다 (판단 대기는 처리하지 않음). 사용: wait_until <설명> <한도(분)> <명령...>
wait_until() {
  local desc=$1 limit=$2 i
  shift 2
  log "$desc (최대 ${limit}분)"
  for i in $(seq "$limit"); do
    "$@" && return 0
    [[ $(failed_runs) == 0 ]] || die "실패한 DAG 실행 (UI에서 확인: 태스크 로그는 s3://$LOG_BUCKET)"
    sleep 60
    echo -n "  ${i}분:"; progress
  done
  die "$desc: ${limit}분 안에 끝나지 않음"
}

# 1. 운영 전 (stage5/verify.sh와 같음. 주입 날짜는 운영 구간에 있다)
phase1_done() { [[ $(state_of state/ingest.json last_date) > 2018-08-30 && $(state_of state/train.json last_until) > 2018-08-31 && $(active) == 0 ]]; }
if ! has_key landing/2017-12-31/manifest.json; then
  log "windfc_feed 실행 (244틱, 주입 $INJECT)"
  af airflow dags trigger windfc_feed -c "{\"days\": 244, \"inject\": \"$INJECT\"}" >/dev/null
fi
phase1_done || wait_until "운영 전 적재·학습 대기" 120 phase1_done
golive_done() { [[ $(wdb "SELECT count(*) FROM forecast WHERE role = 'champion' AND target_time < '2018-09-02'") == 8 && $(active) == 0 ]]; }
[[ -n $(champion_now) ]] || windfc_run "$WINDFC_IMAGE" champion --until 2018-09-01 --reason "운영 시작 (stage7/verify.sh가 사람 역할)"
if ! golive_done; then
  [[ $(active) == 0 ]] && af airflow dags trigger windfc_pipeline >/dev/null
  wait_until "운영 시작: 9/1 예측 대기" 15 golive_done
fi
pass "운영 시작: champion v$(champion_now)"

# 2. 운영 구간: 판단 대기가 생기면 알림 → windfc_decision 실행을 기다렸다가 사람 역할로 답한다
if ! has_key landing/2018-09-01/manifest.json; then
  log "windfc_feed 실행 (나머지 122틱, ${FEED_INTERVAL}초 간격, 주입 $INJECT)"
  af airflow dags trigger windfc_feed -c "{\"days\": 122, \"interval\": $FEED_INTERVAL, \"inject\": \"$INJECT\"}" >/dev/null
fi
answer() {   # 판단 대기 day에 답한다: 알림으로 뜬 실행을 기다리고, HITL에 답하고, 판단이 기록될 때까지
  local day=$1 choice run="decision-$1" i rc
  choice=$([[ -z $(wdb "SELECT 1 FROM decision WHERE status = 'retrain'") ]] && echo 재학습 || echo "안 함")
  log "판단 대기 $day (신호 $(wdb "SELECT round(signal::numeric, 2) FROM decision WHERE day = '$day'")%p): 알림 → $run 대기"
  for i in $(seq $((ALERT_WAIT_MIN * 6))); do
    [[ -n $(psql_q "SELECT 1 FROM dag_run WHERE dag_id = 'windfc_decision' AND run_id = '$run' AND id > $since") ]] && break
    sleep 10
  done
  [[ -n $(psql_q "SELECT 1 FROM dag_run WHERE dag_id = 'windfc_decision' AND run_id = '$run' AND id > $since") ]] \
    || die "${ALERT_WAIT_MIN}분 안에 $run 이 없음 (확인: Prometheus 알림 WindfcDecisionPending, kubectl -n windfc logs deploy/windfc-api)"
  pass "알림 → windfc_decision 실행 $run (판단 대기 기록부터 $(wdb "SELECT round(extract(epoch FROM now() - created_at)) FROM decision WHERE day = '$day'")초)"
  for i in $(seq 60); do
    rc=0; AIRFLOW_PASSWORD=$AIRFLOW_ADMIN_PASSWORD python3 "$S7/hitl.py" "http://127.0.0.1:$AF_PORT" windfc_decision "$run" choose "$choice" || rc=$?
    [[ $rc == 0 ]] && break
    [[ $rc == 3 ]] || die "HITL 답 실패"
    sleep 10
  done
  [[ $rc == 0 ]] || die "10분 안에 choose 태스크가 답을 기다리지 않음 (triggerer 로그 확인)"
  for i in $(seq "$DECIDE_WAIT_MIN"); do
    [[ $(psql_q "SELECT state FROM dag_run WHERE dag_id = 'windfc_decision' AND run_id = '$run'") == success ]] && break
    [[ $(failed_runs) == 0 ]] || die "실패한 DAG 실행 ($run 등)"
    sleep 60
  done
  [[ $(wdb "SELECT status FROM decision WHERE day = '$day'") != pending ]] || die "$run: ${DECIDE_WAIT_MIN}분 안에 판단이 기록되지 않음"
  pass "사람 역할 답 '$choice' → 판단 $(wdb "SELECT status || coalesce(' v' || retrain_version, '') FROM decision WHERE day = '$day'")"
}
phase3_done() { [[ $(state_of state/ingest.json last_date) == 2018-12-31 && $(active) == 0 && -z $(wdb "SELECT 1 FROM decision WHERE status = 'pending'") ]]; }
t0=$SECONDS
log "운영 구간 재생 (최대 ${TIMEOUT_MIN}분)"
until phase3_done; do
  (( SECONDS - t0 < TIMEOUT_MIN * 60 )) || die "운영 구간: ${TIMEOUT_MIN}분 안에 끝나지 않음"
  [[ $(failed_runs) == 0 ]] || die "실패한 DAG 실행 (UI에서 확인: 태스크 로그는 s3://$LOG_BUCKET)"
  p=$(wdb "SELECT day FROM decision WHERE status = 'pending'")
  if [[ -n $p ]]; then answer "$p"; continue; fi
  sleep 60
  echo -n "  $(( (SECONDS - t0) / 60 ))분:"; progress
done
pass "운영 끝: 적재 2018-12-31 (실행 중 0, 판단 대기 없음)"

# 3. 확인
report_summary
# 정지 주입: 10/20~22는 터빈 원인, 비정상 구간이 있다. 그 때문에 판단 대기가 생기지 않았다 (첫 판단은 풍속 주입 뒤)
stop=$(wdb "SELECT string_agg(day || ':' || cause || ':' || n_abn, ' ' ORDER BY day) FROM daily_report WHERE day BETWEEN '2018-10-20' AND '2018-10-22'")
[[ $(wdb "SELECT count(*) FROM daily_report WHERE day BETWEEN '2018-10-20' AND '2018-10-22' AND cause = '터빈' AND n_abn > 0") == 3 ]] \
  || die "정지 주입 3일이 모두 '터빈'이 아님: $stop"
pass "정지 주입 10/20~22 → 원인 '터빈' ($stop)"
[[ $(wdb "SELECT count(*) FROM decision WHERE day < '2018-11-01'") == 0 ]] || die "풍속 주입 전에 판단 대기가 생김 (정지에 신호가 흔들림)"
pass "정지 주입으로는 판단 대기·재학습 없음 (10월 max |신호| $(wdb "SELECT round(max(abs(signal))::numeric, 2) FROM daily_report WHERE day < '2018-11-01'")%p)"
# 풍속 주입: 11월에 신호가 -12%p 아래로, 첫 판단 = 재학습 → challenger 등록(until = 판단일+1) → 7일 대결 시작
read -r d1 s1 st1 v1 <<< "$(wdb "SELECT day, signal, status, retrain_version FROM decision ORDER BY day LIMIT 1" | tr '|' ' ')"
[[ -n ${d1:-} && $d1 > 2018-10-31 && $d1 < 2018-12-01 ]] || die "첫 판단 대기가 11월이 아님: ${d1:-없음}"
python3 -c "import sys; sys.exit(0 if float(sys.argv[1]) <= -12 else 1)" "$s1" || die "첫 판단 신호 $s1 > -12"
[[ $st1 == retrain && -n $v1 ]] || die "첫 판단이 재학습으로 기록되지 않음: $st1 v${v1:-}"
u1=$(date -d "$d1 + 1 day" +%F)
[[ $(windfc_run --entrypoint python "$WINDFC_IMAGE" -c "from windfc import registry; print(registry.version_by_until('$u1'))") == "$v1" ]] \
  || die "재학습 v$v1 이 학습 기준일 $u1 등록 버전이 아님"
trial=$(wdb "SELECT start_day || ' ' || coalesce(result, '진행 중') FROM trial WHERE challenger_version = $v1")
[[ $trial == "$u1 "* ]] || die "재학습 v$v1 의 7일 대결이 $u1 에 시작하지 않음: ${trial:-없음}"
pass "풍속 주입 → $d1 판단 대기(신호 ${s1}%p) → 재학습 v$v1 (until $u1) → 7일 대결 $trial"
# 두 번째 이후 판단: 안 함, 앞 판단에서 28일 뒤
while read -r d s st; do
  [[ -z $d ]] && continue
  [[ $st == none ]] || die "$d 판단이 '안 함'이 아님: $st"
  pass "이후 판단 $d (신호 ${s}%p): 안 함, 앞 판단 뒤 $(( ($(date -d "$d" +%s) - $(date -d "$d1" +%s)) / 86400 ))일"
  d1=$d
done <<< "$(wdb "SELECT day, signal, status FROM decision ORDER BY day OFFSET 1" | tr '|' ' ')"
[[ $(wdb "SELECT count(*) FROM decision d1 JOIN decision d2 ON d2.day > d1.day AND d2.day < d1.day + 28") == 0 ]] \
  || die "28일 안에 판단 대기가 다시 생김"
echo "7단계 주입 재생 확인 통과 (5단계 상태로 돌리려면: stage7/verify.sh natural --reset)"
