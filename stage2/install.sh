#!/usr/bin/env bash
# 2단계: k3s 위에 MLflow 서버 배포. run·레지스트리 → Postgres(DB mlflow), 아티팩트·모델 → SeaweedFS(s3://mlflow/artifacts)
# 호스트에서 root로 실행. 다시 실행해도 된다 (DB 비밀번호 유지).
set -euo pipefail
. "$(dirname "$0")/common.sh"

for u in registry postgres seaweedfs k3s; do
  systemctl is-active --quiet "$u" || die "$u 서비스가 실행 중이 아닙니다 (1단계 확인)"
done

# 1. MLflow 전용 DB 비밀번호 (처음에만 생성)
if [[ ! -s $MLFLOW_ENV ]]; then
  ( umask 077; printf 'MLFLOW_DB_PASSWORD=%s\n' "$(od -An -N24 -tx1 /dev/urandom | tr -d ' \n')" > "$MLFLOW_ENV" )
  log "$MLFLOW_ENV 생성"
fi
. "$MLFLOW_ENV"

# 2. 이미지 빌드 → 로컬 레지스트리
log "이미지 빌드: $IMAGE"
podman build --build-arg MLFLOW_VERSION="$MLFLOW_VERSION" -t "$IMAGE" -f "$HERE/Containerfile" "$HERE"
podman push "$IMAGE"

# 3. Postgres: role·DB (슈퍼유저 계정과 분리). 비밀번호는 stdin으로 넘겨 프로세스 목록에 남기지 않는다
log "Postgres: role/DB $DB"
podman exec -i "$PG_CONTAINER" psql -q -v ON_ERROR_STOP=1 -U "$PG_SU" -d postgres <<SQL
\set pw '$MLFLOW_DB_PASSWORD'
SELECT format('CREATE ROLE %I LOGIN', '$DB') WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '$DB')\gexec
ALTER ROLE $DB WITH LOGIN PASSWORD :'pw';
SELECT format('CREATE DATABASE %I OWNER %I', '$DB', '$DB') WHERE NOT EXISTS (SELECT 1 FROM pg_database WHERE datname = '$DB')\gexec
SQL

# 4. SeaweedFS 버킷
log "S3 버킷: $BUCKET"
s3tool ensure-bucket "$BUCKET"

# 5. 네임스페이스·Secret·Deployment
log "k8s 배포 (namespace $NS)"
kubectl apply -f "$HERE/k8s/namespace.yaml"
kubectl -n "$NS" create secret generic mlflow-db \
  --from-literal=uri="postgresql+psycopg2://$DB:$MLFLOW_DB_PASSWORD@postgres.infra.svc.cluster.local:5432/$DB" \
  --dry-run=client -o yaml | kubectl apply -f -
kubectl -n "$NS" create secret generic mlflow-s3 \
  --from-literal=AWS_ACCESS_KEY_ID="$AWS_ACCESS_KEY_ID" \
  --from-literal=AWS_SECRET_ACCESS_KEY="$AWS_SECRET_ACCESS_KEY" \
  --dry-run=client -o yaml | kubectl apply -f -
sed "s|@IMAGE@|$IMAGE|g" "$HERE/k8s/mlflow.yaml" | kubectl apply -f -
# Secret 값은 컨테이너 시작 때만 읽힌다. Secret만 바뀌면 Deployment는 그대로라 파드가 재시작되지 않으므로 항상 재시작한다
kubectl -n "$NS" rollout restart deploy/mlflow
kubectl -n "$NS" rollout status deploy/mlflow --timeout=300s

log "완료. 확인: $HERE/verify.sh"
log "UI: kubectl -n $NS port-forward svc/mlflow 15000:5000 → http://localhost:15000 (원격이면 ssh -L 15000:localhost:15000)"
