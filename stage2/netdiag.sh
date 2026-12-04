#!/usr/bin/env bash
# 2단계 진단 (읽기 전용). 호스트에서 root로 실행: sudo bash stage2/netdiag.sh 2>&1 | tee /tmp/netdiag.txt
export PATH="/usr/local/bin:$PATH"
K="k3s kubectl -n mlflow"

echo "### 1. mlflow 파드 상태"
$K get pods -o wide
$K describe pod -l app=mlflow | sed -n '/Last State/,/Restart Count/p;/^Events/,$p'

echo; echo "### 2. 서버 로그 (현재 / 직전 컨테이너)"
$K logs deploy/mlflow --tail=40
echo "--- previous ---"
$K logs deploy/mlflow --previous --tail=40 2>&1 | tail -40

echo; echo "### 3. 파드 자기 자신(127.0.0.1)으로 요청 → 네트워크와 무관하게 서버가 응답하는지"
$K exec deploy/mlflow -- python -c '
import time, urllib.request
for path in ["/health", "/api/2.0/mlflow/experiments/search?max_results=1"]:
    t = time.time()
    try:
        r = urllib.request.urlopen("http://127.0.0.1:5000" + path, timeout=10)
        print("OK  ", r.status, path, f"{time.time()-t:.2f}s")
    except Exception as e:
        print("FAIL", path, type(e).__name__, e, f"{time.time()-t:.2f}s")'

pod_ip=$($K get pod -l app=mlflow -o jsonpath='{.items[0].status.podIP}')
svc_ip=$($K get svc mlflow -o jsonpath='{.spec.clusterIP}')
dns_pod_ip=$(k3s kubectl -n kube-system get pod -l k8s-app=kube-dns -o jsonpath='{.items[0].status.podIP}')
echo; echo "### 4. 호스트 → mlflow (pod=$pod_ip svc=$svc_ip)"
for u in "$pod_ip:5000" "$svc_ip:5000"; do
  printf '%-22s ' "$u"; curl -sS -m5 -o /dev/null -w '%{http_code}\n' "http://$u/health" 2>&1
done

echo; echo "### 5. 다른 파드 → 각 대상 (TCP 연결 5초)"
# 스크립트를 stdin으로 넘긴다: python이 stdin을 다 읽을 때까지 기다리므로 kubectl이 출력을 놓치지 않는다
$K run "netdiag-$(date +%s)" --rm -i --quiet --restart=Never \
  --image=localhost:5000/mlflow:3.18.0 --image-pull-policy=IfNotPresent --command -- \
  python - "$pod_ip:5000" "$svc_ip:5000" mlflow.mlflow.svc.cluster.local:5000 \
  "$dns_pod_ip:53" 10.43.0.10:53 postgres.infra.svc.cluster.local:5432 s3.infra.svc.cluster.local:8333 <<'PY'
import socket, sys
for t in sys.argv[1:]:
    h, p = t.rsplit(":", 1)
    try:
        socket.create_connection((h, int(p)), timeout=5).close(); print("OK  ", t)
    except Exception as e:
        print("FAIL", t, type(e).__name__)
PY

echo; echo "### 6. iptables 백엔드 (nft / legacy 에 각각 규칙이 몇 개 있는지)"
for t in filter nat; do
  echo "$t: nft=$(iptables -t $t -S 2>/dev/null | wc -l) legacy=$(iptables-legacy -t $t -S 2>/dev/null | wc -l)"
done
echo "legacy FORWARD:"; iptables-legacy -S FORWARD 2>&1 | head -15
echo "legacy nat KUBE 규칙 수: $(iptables-legacy -t nat -S 2>/dev/null | grep -c KUBE)"
echo "nft    nat KUBE 규칙 수: $(iptables -t nat -S 2>/dev/null | grep -c KUBE)"
