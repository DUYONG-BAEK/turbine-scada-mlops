#!/usr/bin/env bash
# 1단계 설치: 레지스트리·Postgres·SeaweedFS(podman, k3s 밖) + k3s + 클러스터 안 접속용 Service·Secret
# Rocky Linux 9 호스트에서 root로 실행 (컨테이너 안 X):  sudo bash install.sh
# 다시 실행해도 됨 (자격증명은 처음 한 번만 생성, 나머지는 덮어쓰기)
set -euo pipefail
cd "$(dirname "$0")"
export PATH="$PATH:/usr/local/bin"   # Rocky의 sudo는 /usr/local/bin(k3s, kubectl)을 PATH에 안 넣음

[[ $EUID -eq 0 ]] || { echo "root로 실행하세요: sudo bash install.sh"; exit 1; }
HOST_IP=${HOST_IP:-$(ip -4 route get 1.1.1.1 | awk '{for (i = 1; i < NF; i++) if ($i == "src") { print $(i + 1); exit }}')}
echo "호스트 IP: $HOST_IP (다르면 HOST_IP=x.x.x.x sudo -E bash install.sh)"

wait_for() {  # wait_for <이름> <명령...>: 명령이 성공할 때까지 최대 2분 대기
  local name=$1; shift
  for _ in $(seq 60); do
    if "$@" >/dev/null 2>&1; then echo "  $name OK"; return; fi
    sleep 2
  done
  echo "  $name 응답 없음 → journalctl -u $name -n 50 확인"; exit 1
}

echo "== 1. 패키지, 디렉터리, 자격증명"
dnf install -y podman openssl curl >/dev/null
mkdir -p /etc/mlops /srv/mlops/{registry,postgres,seaweedfs/data}
chmod 700 /etc/mlops /srv/mlops/seaweedfs
[[ -f /etc/mlops/postgres.env ]] || printf 'POSTGRES_PASSWORD=%s\n' "$(openssl rand -hex 16)" > /etc/mlops/postgres.env
[[ -f /etc/mlops/s3.env ]] || printf 'AWS_ACCESS_KEY_ID=mlops\nAWS_SECRET_ACCESS_KEY=%s\n' "$(openssl rand -hex 20)" > /etc/mlops/s3.env
chmod 600 /etc/mlops/*.env
set -a; source /etc/mlops/s3.env; set +a
cat > /srv/mlops/seaweedfs/s3.json <<EOF
{"identities": [{"name": "mlops",
  "credentials": [{"accessKey": "$AWS_ACCESS_KEY_ID", "secretKey": "$AWS_SECRET_ACCESS_KEY"}],
  "actions": ["Admin", "Read", "Write", "List", "Tagging"]}]}
EOF
chmod 644 /srv/mlops/seaweedfs/s3.json  # 컨테이너 안 seaweed 사용자가 읽음. 호스트에서는 상위 디렉터리 700으로 막음

echo "== 2. podman: localhost:5000 레지스트리를 http로 허용"
cat > /etc/containers/registries.conf.d/50-mlops-local.conf <<'EOF'
[[registry]]
location = "localhost:5000"
insecure = true
EOF

echo "== 3. 인프라 컨테이너 (quadlet → systemd 서비스)"
grep -h '^Image=' quadlet/*.container | cut -d= -f2 | xargs -n1 podman pull -q  # 서비스 시작 시간 초과 방지
install -m 644 quadlet/*.container /etc/containers/systemd/
systemctl daemon-reload
systemctl restart registry postgres seaweedfs
wait_for registry curl -sf http://localhost:5000/v2/
wait_for postgres podman exec postgres pg_isready -U postgres
wait_for seaweedfs curl -s -o /dev/null http://localhost:8333

echo "== 4. 방화벽: 파드(10.42/16)·서비스(10.43/16) 대역 허용 (k3s 문서 권장)"
if systemctl is-active -q firewalld; then
  firewall-cmd -q --permanent --zone=trusted --add-source=10.42.0.0/16
  firewall-cmd -q --permanent --zone=trusted --add-source=10.43.0.0/16
  firewall-cmd -q --reload
fi
if systemctl is-enabled -q nm-cloud-setup.service 2>/dev/null; then
  systemctl disable --now nm-cloud-setup.service nm-cloud-setup.timer
  echo "  nm-cloud-setup을 껐습니다. k3s 네트워크가 이상하면 재부팅 후 다시 실행하세요"
fi

echo "== 5. k3s (containerd가 localhost:5000에서 http로 pull)"
mkdir -p /etc/rancher/k3s
cat > /etc/rancher/k3s/registries.yaml <<'EOF'
mirrors:
  "localhost:5000":
    endpoint:
      - "http://localhost:5000"
EOF
if command -v k3s >/dev/null; then
  systemctl restart k3s  # registries.yaml 변경 반영
else
  curl -sfL https://get.k3s.io | sh -  # RHEL 계열이면 k3s-selinux도 설치됨
fi
wait_for k3s sh -c 'kubectl get nodes --no-headers | grep -q .'  # 노드 객체가 생길 때까지
kubectl wait --for=condition=Ready node --all --timeout=180s

echo "== 6. 클러스터 안에서 쓸 Service·Secret (namespace infra)"
sed "s/__HOST_IP__/$HOST_IP/g" k8s/infra.yaml | kubectl apply -f -
kubectl -n infra create secret generic s3-credentials --from-env-file=/etc/mlops/s3.env \
  --dry-run=client -o yaml | kubectl apply -f -
kubectl -n infra create secret generic pg-credentials --from-env-file=/etc/mlops/postgres.env \
  --dry-run=client -o yaml | kubectl apply -f -

echo
echo "설치 끝. 버전 기록용: $(k3s --version | head -1)"
echo "다음: sudo bash verify.sh"
