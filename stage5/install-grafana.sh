#!/usr/bin/env bash
# 5단계 Grafana: kube-prometheus-stack(네임스페이스 monitoring, 릴리스 kps)을 설치하고, windfc DB(읽기 role windfc_ro)를
# 데이터 소스로, stage5/grafana/*.json을 대시보드로 넣는다. Prometheus·Alertmanager는 7단계에서 쓴다 (계획서 5장).
# 호스트에서 root로 실행 (install-db.sh 다음). 다시 실행해도 된다 (비밀번호 유지, 매번 rollout restart).
set -euo pipefail
. "$(dirname "$0")/common.sh"

MON_NS=monitoring
RELEASE=kps
# 차트 버전: 첫 설치(2026-12-07) 때 저장소 최신으로 정해 고정 (operator v0.95.2). 비우면 최신으로 설치하고 번호를 출력한다
KPS_CHART_VERSION=${KPS_CHART_VERSION-94.5.0}
GRAFANA_ENV=/etc/mlops/grafana.env
export KUBECONFIG=/etc/rancher/k3s/k3s.yaml   # helm이 k3s 클러스터를 보게 한다
command -v helm >/dev/null || die "helm이 없습니다 (stage4/install.sh가 설치한다)"
systemctl is-active --quiet k3s || die "k3s 서비스가 실행 중이 아닙니다 (1단계 확인)"
[[ -r $WINDFC_ENV ]] || die "$WINDFC_ENV 이 없습니다 (stage5/install-db.sh)"
. "$WINDFC_ENV"

# 1. 관리자 비밀번호 (처음에만 생성)
if [[ ! -s $GRAFANA_ENV ]]; then
  ( umask 077; printf 'GRAFANA_ADMIN_PASSWORD=%s\n' "$(openssl rand -hex 12)" > "$GRAFANA_ENV" )
  log "$GRAFANA_ENV 생성"
fi
. "$GRAFANA_ENV"

# 2. 네임스페이스·Secret: 관리자 계정, 데이터 소스 (읽기 role 비밀번호가 들어 있어 Secret. 사이드카가 라벨로 찾는다)
log "k8s: 네임스페이스 $MON_NS, Secret grafana-admin, windfc-datasource"
kubectl create namespace "$MON_NS" --dry-run=client -o yaml | kubectl apply -f -
kubectl -n "$MON_NS" create secret generic grafana-admin \
  --from-literal=admin-user=admin --from-literal=admin-password="$GRAFANA_ADMIN_PASSWORD" \
  --dry-run=client -o yaml | kubectl apply -f -
ds=$(mktemp); chmod 600 "$ds"
cat > "$ds" <<YAML
apiVersion: 1
datasources:
  - name: windfc
    uid: windfc-pg
    type: grafana-postgresql-datasource
    access: proxy
    url: $PG_HOST:5432
    user: $RO
    jsonData: {database: $DB, sslmode: disable, postgresVersion: 1700}
    secureJsonData: {password: "$WINDFC_RO_PASSWORD"}
    editable: false
YAML
kubectl -n "$MON_NS" create secret generic windfc-datasource --from-file=windfc.yaml="$ds" \
  --dry-run=client -o yaml | kubectl label --local -f - grafana_datasource=1 -o yaml | kubectl apply -f -
rm -f "$ds"

# 3. 대시보드: git의 JSON을 ConfigMap으로 (사이드카가 라벨로 찾아 넣는다. 파일을 고치고 다시 실행하면 갱신)
log "대시보드: $HERE/grafana/*.json → ConfigMap windfc-dashboards"
kubectl -n "$MON_NS" create configmap windfc-dashboards --from-file="$HERE/grafana/" \
  --dry-run=client -o yaml | kubectl label --local -f - grafana_dashboard=1 -o yaml | kubectl apply -f -

# 4. Helm 차트
helm repo add prometheus-community https://prometheus-community.github.io/helm-charts --force-update >/dev/null
helm repo update prometheus-community >/dev/null
if [[ -z $KPS_CHART_VERSION ]]; then
  KPS_CHART_VERSION=$(helm search repo prometheus-community/kube-prometheus-stack -o json | python3 -c 'import json,sys; print(json.load(sys.stdin)[0]["version"])')
  log "차트 버전을 정하지 않아 최신 $KPS_CHART_VERSION 으로 설치 (다음부터 KPS_CHART_VERSION=$KPS_CHART_VERSION 으로 고정하고 계획서에 기록)"
fi
log "Helm: prometheus-community/kube-prometheus-stack $KPS_CHART_VERSION"
helm upgrade --install "$RELEASE" prometheus-community/kube-prometheus-stack --version "$KPS_CHART_VERSION" \
  --namespace "$MON_NS" -f "$HERE/kps-values.yaml" --timeout 20m

# 5. Secret만 바뀌면 파드가 재시작되지 않는다 (데이터 소스 비밀번호, 관리자 비밀번호). Grafana만 재시작
log "rollout"
kubectl -n "$MON_NS" rollout restart deploy/$RELEASE-grafana
for r in $(kubectl -n "$MON_NS" get deploy,sts -o name); do
  kubectl -n "$MON_NS" rollout status "$r" --timeout=600s
done
helm -n "$MON_NS" list -f "^$RELEASE\$"

log "완료. 확인: stage5/verify.sh (재생 결과 확인 뒤 Grafana를 확인한다)"
log "UI: kubectl -n $MON_NS port-forward svc/$RELEASE-grafana 13000:80 → http://localhost:13000 (admin / $GRAFANA_ENV 의 GRAFANA_ADMIN_PASSWORD), 대시보드 'windfc 발전량 예측 (5단계)'"
