# install.sh·verify-install.sh 공용. 직접 실행하지 않는다.
CHART_VERSION="${CHART_VERSION:-1.22.0}"   # Airflow Helm 차트 (기본 Airflow 3.2.2)
HELM_VERSION="${HELM_VERSION:-v3.19.5}"    # 차트 최소 요구 3.19.0
NS=airflow
RELEASE=airflow
DB=airflow                                  # Postgres DB·role 이름
WINDFC_IMAGE="${WINDFC_IMAGE:-localhost:5000/windfc:0.3.0}"
DATA_BUCKET=windfc                          # 파이프라인 데이터 (계획서 5장 "windfc 0.3.0" 키 구조)
LOG_BUCKET=airflow-logs                     # Airflow 태스크 로그 (원격 로깅)
SRC=${SRC:-/data/mlops}                     # 원본 CSV가 있는 0단계 프로젝트
AIRFLOW_ENV=/etc/mlops/airflow.env
S3_ENV=/etc/mlops/s3.env
HERE="$(cd "$(dirname "$0")" && pwd)"

export PATH="/usr/local/bin:$PATH"   # sudo secure_path에는 k3s·helm 설치 위치(/usr/local/bin)가 없다
kubectl() { k3s kubectl "$@"; }
export KUBECONFIG=/etc/rancher/k3s/k3s.yaml   # helm이 k3s 클러스터를 보게 한다
log() { echo "==> $*"; }
die() { echo "ERROR: $*" >&2; exit 1; }

[[ $EUID -eq 0 ]] || die "root로 실행하세요"

# Postgres 컨테이너 이름 (2단계 common.sh와 같은 방식)
if [[ -z ${PG_CONTAINER:-} ]]; then
  for c in postgres systemd-postgres; do
    podman container exists "$c" && { PG_CONTAINER=$c; break; }
  done
fi
[[ -n ${PG_CONTAINER:-} ]] || die "Postgres 컨테이너를 찾지 못했습니다. PG_CONTAINER=<이름> 으로 지정하세요"
PG_SU="$(podman exec "$PG_CONTAINER" printenv POSTGRES_USER || echo postgres)"
psql_q() { podman exec "$PG_CONTAINER" psql -U "$PG_SU" -d "$DB" -tAc "$1"; }

[[ -r $S3_ENV ]] || die "$S3_ENV 이 없습니다 (1단계)"
set -a; . "$S3_ENV"; set +a

# 호스트에서 SeaweedFS(127.0.0.1:8333) 접근. windfc 이미지에 boto3가 있어서 재사용한다
s3tool() {
  podman run --rm -i --pull=never --network host "${S3TOOL_MOUNT[@]}" \
    -e AWS_ACCESS_KEY_ID -e AWS_SECRET_ACCESS_KEY -e AWS_DEFAULT_REGION=us-east-1 \
    -e AWS_ENDPOINT_URL=http://127.0.0.1:8333 \
    -e AWS_REQUEST_CHECKSUM_CALCULATION=when_required -e AWS_RESPONSE_CHECKSUM_VALIDATION=when_required \
    --entrypoint python "$WINDFC_IMAGE" - "$@" < "$HERE/s3tool.py"
}
S3TOOL_MOUNT=()
