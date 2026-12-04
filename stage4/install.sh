#!/usr/bin/env bash
# 4단계: k3s 위에 Airflow 설치 (Helm 차트, KubernetesExecutor, git-sync, 원격 로깅 → SeaweedFS).
# 메타DB → Postgres(DB airflow), 파이프라인 데이터 → s3://windfc, 태스크 로그 → s3://airflow-logs
# 호스트에서 root로 실행. 다시 실행해도 된다 (비밀번호·키 유지). 실행 전에 dags/를 GitHub에 푸시해 둔다.
set -euo pipefail
. "$(dirname "$0")/common.sh"

for u in registry postgres seaweedfs k3s; do
  systemctl is-active --quiet "$u" || die "$u 서비스가 실행 중이 아닙니다 (1단계 확인)"
done
podman image exists "$WINDFC_IMAGE" || die "$WINDFC_IMAGE 이미지가 없습니다 (stage3/build.sh)"
kubectl -n mlflow get svc mlflow >/dev/null || die "MLflow 서비스가 없습니다 (2단계)"

# 1. helm (없거나 3.19 미만이면 고정 버전 설치. 체크섬 확인)
need_helm=1
if command -v helm >/dev/null; then
  v=$(helm version --template '{{.Version}}' 2>/dev/null || true)
  [[ $(printf '%s\n' v3.19.0 "$v" | sort -V | head -n1) == v3.19.0 ]] && need_helm=0
  log "helm $v"
fi
if (( need_helm )); then
  log "helm $HELM_VERSION 설치 → /usr/local/bin/helm"
  tmp=$(mktemp -d)
  tgz="helm-$HELM_VERSION-linux-amd64.tar.gz"
  curl -fsSL -o "$tmp/$tgz" "https://get.helm.sh/$tgz"
  curl -fsSL -o "$tmp/$tgz.sha256sum" "https://get.helm.sh/$tgz.sha256sum"
  (cd "$tmp" && sha256sum -c "$tgz.sha256sum")
  tar -xzf "$tmp/$tgz" -C "$tmp"
  install -m 0755 "$tmp/linux-amd64/helm" /usr/local/bin/helm
  rm -rf "$tmp"
fi

# 2. 비밀번호·키 (처음에만 생성). fernet 키는 32바이트 url-safe base64
if [[ ! -s $AIRFLOW_ENV ]]; then
  ( umask 077
    {
      printf 'AIRFLOW_DB_PASSWORD=%s\n' "$(openssl rand -hex 24)"
      printf 'AIRFLOW_FERNET_KEY=%s\n' "$(openssl rand 32 | base64 | tr '+/' '-_')"
      printf 'AIRFLOW_API_SECRET_KEY=%s\n' "$(openssl rand -hex 32)"
      printf 'AIRFLOW_JWT_SECRET=%s\n' "$(openssl rand -hex 64)"
      printf 'AIRFLOW_ADMIN_PASSWORD=%s\n' "$(openssl rand -hex 12)"
    } > "$AIRFLOW_ENV" )
  log "$AIRFLOW_ENV 생성"
fi
. "$AIRFLOW_ENV"

# 3. Postgres: role·DB (2단계와 같은 방식. 비밀번호는 stdin으로)
log "Postgres: role/DB $DB"
podman exec -i "$PG_CONTAINER" psql -q -v ON_ERROR_STOP=1 -U "$PG_SU" -d postgres <<SQL
\set pw '$AIRFLOW_DB_PASSWORD'
SELECT format('CREATE ROLE %I LOGIN', '$DB') WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '$DB')\gexec
ALTER ROLE $DB WITH LOGIN PASSWORD :'pw';
SELECT format('CREATE DATABASE %I OWNER %I', '$DB', '$DB') WHERE NOT EXISTS (SELECT 1 FROM pg_database WHERE datname = '$DB')\gexec
SQL

# 4. S3: 버킷, 공급기 원본 (바깥 세상 데이터. 다시 올려도 같은 내용)
log "S3: 버킷 $DATA_BUCKET, $LOG_BUCKET / 원본 → s3://$DATA_BUCKET/source/"
s3tool ensure-bucket "$DATA_BUCKET" "$LOG_BUCKET"
stage=$(mktemp -d /var/tmp/stage4-source.XXXXXX)   # 원본 폴더는 마운트하지 않는다 (SELinux 라벨 보존)
cp "$SRC"/archive/{T1.csv,gfs_0p25_2018_dayahead.csv,weather_2018_era5.csv} "$stage/"
S3TOOL_MOUNT=(-v "$stage:/src:Z")
s3tool put "$DATA_BUCKET" source /src/T1.csv /src/gfs_0p25_2018_dayahead.csv /src/weather_2018_era5.csv
S3TOOL_MOUNT=()
rm -rf "$stage"

# 5. 네임스페이스·Secret
log "k8s Secret (namespace $NS)"
kubectl create namespace "$NS" --dry-run=client -o yaml | kubectl apply -f -
secret() { local name=$1; shift; kubectl -n "$NS" create secret generic "$name" "$@" --dry-run=client -o yaml | kubectl apply -f -; }
secret airflow-metadata \
  --from-literal=connection="postgresql+psycopg2://$DB:$AIRFLOW_DB_PASSWORD@postgres.infra.svc.cluster.local:5432/$DB"
secret airflow-fernet-key --from-literal=fernet-key="$AIRFLOW_FERNET_KEY"
secret airflow-api-secret-key --from-literal=api-secret-key="$AIRFLOW_API_SECRET_KEY"
secret airflow-jwt-secret --from-literal=jwt-secret="$AIRFLOW_JWT_SECRET"
# 원격 로깅 연결. path 방식 주소를 강제한다 (가상 호스트 방식이면 버킷이 DNS 이름에 붙어 클러스터 안에서 풀리지 않음)
secret airflow-s3-logs --from-literal=conn="$(printf '{"conn_type": "aws", "login": "%s", "password": "%s", "extra": {"endpoint_url": "http://s3.infra.svc.cluster.local:8333", "region_name": "us-east-1", "config_kwargs": {"s3": {"addressing_style": "path"}}}}' "$AWS_ACCESS_KEY_ID" "$AWS_SECRET_ACCESS_KEY")"
# windfc 파드(KubernetesPodOperator)용: 저장소·MLflow. 1단계 S3 계정을 그대로 쓴다 (계획서 5장 "재생 규칙")
secret windfc-env \
  --from-literal=WINDFC_STORE="s3://$DATA_BUCKET" \
  --from-literal=AWS_ENDPOINT_URL=http://s3.infra.svc.cluster.local:8333 \
  --from-literal=AWS_ACCESS_KEY_ID="$AWS_ACCESS_KEY_ID" \
  --from-literal=AWS_SECRET_ACCESS_KEY="$AWS_SECRET_ACCESS_KEY" \
  --from-literal=AWS_DEFAULT_REGION=us-east-1 \
  --from-literal=AWS_REQUEST_CHECKSUM_CALCULATION=when_required \
  --from-literal=AWS_RESPONSE_CHECKSUM_VALIDATION=when_required \
  --from-literal=MLFLOW_TRACKING_URI=http://mlflow.mlflow.svc.cluster.local:5000

# 6. Helm 차트. 관리자 비밀번호는 명령줄(프로세스 목록)에 남기지 않도록 임시 값 파일로 넘긴다
log "Helm: apache-airflow/airflow $CHART_VERSION"
helm repo add apache-airflow https://airflow.apache.org --force-update >/dev/null
helm repo update apache-airflow >/dev/null
pw_values=$(mktemp)
chmod 600 "$pw_values"
printf 'createUserJob:\n  defaultUser:\n    password: "%s"\n' "$AIRFLOW_ADMIN_PASSWORD" > "$pw_values"
# --wait는 쓰지 않는다: DB 마이그레이션 job이 설치 후 hook이라, 파드가 Ready가 되길 기다리면 서로 기다린다
helm upgrade --install "$RELEASE" apache-airflow/airflow --version "$CHART_VERSION" \
  --namespace "$NS" -f "$HERE/values.yaml" -f "$pw_values" --timeout 20m
rm -f "$pw_values"

# 7. Secret만 바뀌면 파드가 재시작되지 않으므로(2단계와 같음) 재시작 후 준비될 때까지 기다린다
log "rollout"
for r in $(kubectl -n "$NS" get deploy,sts -o name); do
  kubectl -n "$NS" rollout restart "$r" >/dev/null
done
for r in $(kubectl -n "$NS" get deploy,sts -o name); do
  kubectl -n "$NS" rollout status "$r" --timeout=600s
done

log "완료. 확인: $HERE/verify-install.sh"
log "UI: kubectl -n $NS port-forward svc/$RELEASE-api-server 18080:8080 → http://localhost:18080 (admin / $AIRFLOW_ENV 의 AIRFLOW_ADMIN_PASSWORD)"
