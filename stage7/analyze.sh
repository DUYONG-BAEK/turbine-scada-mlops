#!/usr/bin/env bash
# 7단계 규칙 기준값 분석 (stage7/analyze.py). 호스트에서 root로, 5단계 재생(stage5/verify.sh)이 끝난 상태에서 실행.
# 드리프트 서비스 이미지를 호스트 포트에 잠시 띄우고, windfc 이미지로 analyze.py를 실행한다. 클러스터·DB는 읽기만 한다.
# 결과: $OUT/daily.csv (날짜·시나리오별 값), $OUT/summary.txt (화면 출력과 같음)
set -euo pipefail
WINDFC_IMAGE=${WINDFC_IMAGE:-localhost:5000/windfc:0.7.0}
MONITOR_IMAGE=${MONITOR_IMAGE:-localhost:5000/windfc-monitor:0.1.1}
S7="$(cd "$(dirname "$0")" && pwd)"
. "$S7/../stage4/common.sh"            # S3 자격증명(/etc/mlops/s3.env), DATA_BUCKET, log/die
WINDFC_ENV=/etc/mlops/windfc.env
[[ -r $WINDFC_ENV ]] || die "$WINDFC_ENV 이 없습니다 (stage5/install-db.sh)"
. "$WINDFC_ENV"
OUT=${OUT:-/var/tmp/stage7-analysis}
PF_PORT=15002
MON_PORT=18100
MON_NAME=windfc-monitor-analyze

podman image exists "$WINDFC_IMAGE" || die "$WINDFC_IMAGE 이미지가 없습니다 (stage3/build.sh)"
podman image exists "$MONITOR_IMAGE" || die "$MONITOR_IMAGE 이미지가 없습니다 (stage7/build-monitor.sh)"

PF_PIDS=()
cleanup() { kill "${PF_PIDS[@]}" 2>/dev/null || true; podman rm -f "$MON_NAME" >/dev/null 2>&1 || true; }
trap cleanup EXIT
k3s kubectl -n mlflow port-forward svc/mlflow "$PF_PORT:5000" >/dev/null 2>&1 &
PF_PIDS+=($!)
podman rm -f "$MON_NAME" >/dev/null 2>&1 || true
podman run -d --name "$MON_NAME" --pull=never --network host "$MONITOR_IMAGE" --host 127.0.0.1 --port "$MON_PORT" >/dev/null
for _ in $(seq 30); do
  curl -sf "http://127.0.0.1:$MON_PORT/health" >/dev/null && break
  sleep 1
done
curl -sf "http://127.0.0.1:$MON_PORT/health" >/dev/null || { podman logs "$MON_NAME"; die "드리프트 서비스가 뜨지 않음"; }

mkdir -p "$OUT"
log "분석 실행 (원본 병합·테이블, 시나리오 3개, 드리프트 계산 약 1,000번). 결과 → $OUT"
podman run --rm -i --pull=never --network host -v "$OUT:/w:Z" \
  -e MLFLOW_TRACKING_URI="http://127.0.0.1:$PF_PORT" -e MLFLOW_DISABLE_AGENT_HINT=1 -e MLFLOW_ENABLE_ARTIFACTS_PROGRESS_BAR=false \
  -e WINDFC_DB_URL="postgresql://windfc:$WINDFC_DB_PASSWORD@127.0.0.1:5432/windfc" \
  -e WINDFC_STORE="s3://$DATA_BUCKET" -e AWS_ENDPOINT_URL=http://127.0.0.1:8333 \
  -e AWS_ACCESS_KEY_ID -e AWS_SECRET_ACCESS_KEY -e AWS_DEFAULT_REGION=us-east-1 \
  -e AWS_REQUEST_CHECKSUM_CALCULATION=when_required -e AWS_RESPONSE_CHECKSUM_VALIDATION=when_required \
  -e MONITOR_URL="http://127.0.0.1:$MON_PORT" \
  --entrypoint python "$WINDFC_IMAGE" - /w < "$S7/analyze.py" 2>&1 | tee "$OUT/summary.txt" \
  || die "분석 실패 (출력: $OUT/summary.txt)"
log "완료: $OUT/summary.txt 를 붙여 주세요 (daily.csv는 필요하면)"
