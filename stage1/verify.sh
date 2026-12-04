#!/usr/bin/env bash
# 1단계 완료 확인: install.sh 다음에 root로 실행  sudo bash verify.sh
#   [1] 노드 Ready  [2] 호스트 S3 읽기·쓰기  [3] 호스트 Postgres
#   [4] 로컬 레지스트리 push  [5] 파드 안에서 레지스트리 pull + S3 + Postgres  ← 2단계 MLflow가 쓰는 경로
set -euo pipefail
cd "$(dirname "$0")"
export PATH="$PATH:/usr/local/bin"
set -a; source /etc/mlops/s3.env; source /etc/mlops/postgres.env; set +a

AWS_CLI=docker.io/amazon/aws-cli:latest
PG=$(grep -h '^Image=' quadlet/postgres.container | cut -d= -f2)

aws() {  # 호스트에 AWS CLI를 설치하지 않고 컨테이너로 실행
  podman run --rm -i --network host \
    -e AWS_ACCESS_KEY_ID -e AWS_SECRET_ACCESS_KEY -e AWS_DEFAULT_REGION=us-east-1 \
    -e AWS_REQUEST_CHECKSUM_CALCULATION=when_required -e AWS_RESPONSE_CHECKSUM_VALIDATION=when_required \
    "$AWS_CLI" --endpoint-url http://localhost:8333 "$@"
}

echo "== [1] k3s 노드"
kubectl get nodes -o wide
kubectl wait --for=condition=Ready node --all --timeout=60s

echo "== [2] 호스트에서 S3 읽기·쓰기"
aws s3 ls s3://smoke >/dev/null 2>&1 || aws s3 mb s3://smoke
echo "from-host" | aws s3 cp - s3://smoke/host.txt
aws s3 cp s3://smoke/host.txt -

echo "== [3] 호스트에서 Postgres"
podman run --rm --network host -e PGPASSWORD="$POSTGRES_PASSWORD" "$PG" \
  psql -h 127.0.0.1 -U postgres -tAc "select 'host ok'"

echo "== [4] 로컬 레지스트리에 테스트 이미지 push"
podman tag "$AWS_CLI" localhost:5000/smoke/aws-cli:1 && podman push -q localhost:5000/smoke/aws-cli:1
podman tag "$PG" localhost:5000/smoke/postgres:17 && podman push -q localhost:5000/smoke/postgres:17
curl -s http://localhost:5000/v2/_catalog; echo

echo "== [5] 파드 안에서: 레지스트리 pull + S3 + Postgres"
kubectl -n infra delete pod infra-check --ignore-not-found --wait
kubectl apply -f k8s/infra-check.yaml
if kubectl -n infra wait --for=jsonpath='{.status.phase}'=Succeeded pod/infra-check --timeout=180s; then
  echo "-- s3 컨테이너";  kubectl -n infra logs infra-check -c s3
  echo "-- pg 컨테이너";  kubectl -n infra logs infra-check -c pg
  echo
  echo "1단계 완료 기준 통과"
else
  kubectl -n infra get pod infra-check
  kubectl -n infra describe pod infra-check | tail -25
  kubectl -n infra logs infra-check --all-containers 2>/dev/null || true
  exit 1
fi
