#!/usr/bin/env bash
# 5단계 API: windfc 이미지의 api 명령을 k3s Deployment로 띄운다 (네임스페이스 windfc, Service windfc-api:8000).
# 예측은 저장소(S3)·MLflow만 쓴다. 0.7.0부터 /metrics는 windfc DB(읽기 role), /alerts는 Airflow API를 쓴다 (7단계).
# 호스트에서 root로 실행 (install-db.sh, 4단계 install.sh 다음). 다시 실행해도 된다 (매번 rollout restart).
set -euo pipefail
. "$(dirname "$0")/common.sh"

IMAGE=${WINDFC_IMAGE:-localhost:5000/windfc:0.8.0}
API_NS=windfc
S3_ENV=/etc/mlops/s3.env
AIRFLOW_ENV=/etc/mlops/airflow.env   # 4단계: Airflow 관리자 비밀번호

systemctl is-active --quiet k3s || die "k3s 서비스가 실행 중이 아닙니다 (1단계 확인)"
podman image exists "$IMAGE" || die "$IMAGE 이미지가 없습니다 (stage3/build.sh)"
kubectl -n mlflow get svc mlflow >/dev/null || die "MLflow 서비스가 없습니다 (2단계)"
[[ -r $S3_ENV ]] || die "$S3_ENV 이 없습니다 (1단계)"
set -a; . "$S3_ENV"; set +a
[[ -r $WINDFC_ENV ]] || die "$WINDFC_ENV 이 없습니다 (stage5/install-db.sh)"
. "$WINDFC_ENV"
[[ -r $AIRFLOW_ENV ]] || die "$AIRFLOW_ENV 이 없습니다 (4단계)"
. "$AIRFLOW_ENV"

log "네임스페이스·Secret ($API_NS/windfc-api-env: 저장소·MLflow(4단계 windfc-env와 같은 값, 1단계 S3 계정), DB 읽기 role, Airflow)"
kubectl create namespace "$API_NS" --dry-run=client -o yaml | kubectl apply -f -
kubectl -n "$API_NS" create secret generic windfc-api-env \
  --from-literal=WINDFC_STORE=s3://windfc \
  --from-literal=AWS_ENDPOINT_URL=http://s3.infra.svc.cluster.local:8333 \
  --from-literal=AWS_ACCESS_KEY_ID="$AWS_ACCESS_KEY_ID" \
  --from-literal=AWS_SECRET_ACCESS_KEY="$AWS_SECRET_ACCESS_KEY" \
  --from-literal=AWS_DEFAULT_REGION=us-east-1 \
  --from-literal=AWS_REQUEST_CHECKSUM_CALCULATION=when_required \
  --from-literal=AWS_RESPONSE_CHECKSUM_VALIDATION=when_required \
  --from-literal=MLFLOW_TRACKING_URI=http://mlflow.mlflow.svc.cluster.local:5000 \
  --from-literal=WINDFC_DB_URL="postgresql://$RO:$WINDFC_RO_PASSWORD@$PG_HOST:5432/$DB" \
  --from-literal=AIRFLOW_URL=http://airflow-api-server.airflow.svc.cluster.local:8080 \
  --from-literal=AIRFLOW_USER=admin \
  --from-literal=AIRFLOW_PASSWORD="$AIRFLOW_ADMIN_PASSWORD" \
  --dry-run=client -o yaml | kubectl apply -f -

log "Deployment windfc-api ($IMAGE)"
sed "s|@IMAGE@|$IMAGE|g" "$HERE/k8s/api.yaml" | kubectl apply -f -
# Secret만 바뀌면 파드가 재시작되지 않는다 (2·4단계와 같음)
kubectl -n "$API_NS" rollout restart deploy/windfc-api
kubectl -n "$API_NS" rollout status deploy/windfc-api --timeout=300s

log "완료. 확인: stage5/verify.sh (재생 결과 확인 뒤 API를 확인한다)"
log "접속: kubectl -n $API_NS port-forward svc/windfc-api 18000:8000 → curl 'http://localhost:18000/forecast?date=2018-12-31'"
