#!/usr/bin/env bash
# 7단계 설치: 드리프트 서비스(windfc-monitor), 알림 규칙(ServiceMonitor·PrometheusRule). 호스트에서 root로 실행.
# 순서 (계획서 6장 7단계): stage3/build.sh(windfc 0.7.0) → stage7/build-monitor.sh → stage5/install-db.sh(스키마: 리포트·판단 테이블)
#   → stage5/install-grafana.sh(Alertmanager 웹훅·대시보드) → stage5/install-api.sh(0.7.0, DB·Airflow 접속) → 이 스크립트
# 다시 실행해도 된다 (매번 rollout restart).
set -euo pipefail
S7="$(cd "$(dirname "$0")" && pwd)"
. "$S7/../stage5/common.sh"            # kubectl, log, die
MONITOR_IMAGE=${MONITOR_IMAGE:-localhost:5000/windfc-monitor:0.1.1}
API_NS=windfc

systemctl is-active --quiet k3s || die "k3s 서비스가 실행 중이 아닙니다 (1단계 확인)"
podman image exists "$MONITOR_IMAGE" || die "$MONITOR_IMAGE 이미지가 없습니다 (stage7/build-monitor.sh)"
kubectl -n "$API_NS" get deploy windfc-api >/dev/null || die "windfc-api가 없습니다 (stage5/install-api.sh)"
kubectl get crd prometheusrules.monitoring.coreos.com servicemonitors.monitoring.coreos.com >/dev/null \
  || die "Prometheus operator CRD가 없습니다 (stage5/install-grafana.sh)"
kubectl -n "$API_NS" get secret windfc-api-env -o jsonpath='{.data.AIRFLOW_URL}' | grep -q . \
  || die "Secret windfc-api-env에 Airflow 접속 정보가 없습니다 (0.7.0 stage5/install-api.sh 다시 실행)"
KUBECONFIG=/etc/rancher/k3s/k3s.yaml helm -n monitoring get values kps | grep -q windfc-decision \
  || die "Alertmanager 설정에 windfc-decision 웹훅이 없습니다 (stage5/install-grafana.sh 다시 실행)"

log "드리프트 서비스 windfc-monitor ($MONITOR_IMAGE)"
sed "s|@IMAGE@|$MONITOR_IMAGE|g" "$S7/k8s/monitor.yaml" | kubectl apply -f -
kubectl -n "$API_NS" rollout restart deploy/windfc-monitor
kubectl -n "$API_NS" rollout status deploy/windfc-monitor --timeout=300s

log "알림: ServiceMonitor windfc-api, PrometheusRule windfc"
kubectl apply -f "$S7/k8s/alert.yaml"

log "대시보드: $S7/grafana/*.json → ConfigMap windfc-report-dashboards (monitoring, 사이드카가 라벨로 찾는다)"
kubectl -n monitoring create configmap windfc-report-dashboards --from-file="$S7/grafana/" \
  --dry-run=client -o yaml | kubectl label --local -f - grafana_dashboard=1 -o yaml | kubectl apply -f -

log "완료. 확인: stage7/verify.sh"
