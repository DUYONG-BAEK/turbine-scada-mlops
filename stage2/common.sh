# install.sh·verify.sh 공용. 직접 실행하지 않는다.
MLFLOW_VERSION="${MLFLOW_VERSION:-3.18.0}"
IMAGE="localhost:5000/mlflow:${MLFLOW_VERSION}"
NS=mlflow
DB=mlflow          # Postgres DB·role 이름
BUCKET=mlflow      # k8s/mlflow.yaml 의 --artifacts-destination 과 같아야 한다
MLFLOW_ENV=/etc/mlops/mlflow.env
S3_ENV=/etc/mlops/s3.env
HERE="$(cd "$(dirname "$0")" && pwd)"

export PATH="/usr/local/bin:$PATH"   # sudo secure_path에는 k3s 설치 위치(/usr/local/bin)가 없다
kubectl() { k3s kubectl "$@"; }
log() { echo "==> $*"; }
die() { echo "ERROR: $*" >&2; exit 1; }

[[ $EUID -eq 0 ]] || die "root로 실행하세요"

# Postgres 컨테이너 이름 (quadlet ContainerName 설정에 따라 다름)
if [[ -z ${PG_CONTAINER:-} ]]; then
  for c in postgres systemd-postgres; do
    podman container exists "$c" && { PG_CONTAINER=$c; break; }
  done
fi
[[ -n ${PG_CONTAINER:-} ]] || die "Postgres 컨테이너를 찾지 못했습니다. PG_CONTAINER=<이름> 으로 지정하세요 (podman ps 참고)"
PG_SU="$(podman exec "$PG_CONTAINER" printenv POSTGRES_USER || echo postgres)"

# S3 자격증명 (1단계 파일)
[[ -r $S3_ENV ]] || die "$S3_ENV 이 없습니다 (1단계)"
set -a; . "$S3_ENV"; set +a
[[ -n ${AWS_ACCESS_KEY_ID:-} && -n ${AWS_SECRET_ACCESS_KEY:-} ]] \
  || die "$S3_ENV 에 AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY 가 있어야 합니다"

# 호스트에서 SeaweedFS(127.0.0.1:8333)에 boto3로 접근. MLflow 이미지에 boto3가 있어서 재사용한다.
s3tool() {
  podman run --rm -i --pull=never --network host \
    -e AWS_ACCESS_KEY_ID -e AWS_SECRET_ACCESS_KEY -e AWS_DEFAULT_REGION=us-east-1 \
    -e AWS_REQUEST_CHECKSUM_CALCULATION=when_required -e AWS_RESPONSE_CHECKSUM_VALIDATION=when_required \
    "$IMAGE" python - "$@" < "$HERE/s3tool.py"
}
