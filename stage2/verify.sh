#!/usr/bin/env bash
# 2단계 완료 확인: 클러스터 안에서 MLflow로 run·모델을 기록하고, run은 Postgres에, 모델은 SeaweedFS에 있는지 직접 확인한다.
# 호스트에서 root로 실행. 실행할 때마다 실험 stage2-smoke에 run 1개, 모델 버전 1개가 늘어난다.
set -euo pipefail
. "$(dirname "$0")/common.sh"

ok() { echo "PASS: $*"; }

# 1. 서버 상태
kubectl -n "$NS" rollout status deploy/mlflow --timeout=60s >/dev/null
ok "deploy/mlflow Ready"

# 2. 클러스터 안 클라이언트 (S3 자격증명 없음, tracking URI만)
log "smoke 파드 실행"
out="$(kubectl -n "$NS" run "mlflow-smoke-$(date +%s)" --rm -i --quiet --restart=Never \
  --image="$IMAGE" --image-pull-policy=IfNotPresent \
  --env=MLFLOW_TRACKING_URI=http://mlflow.mlflow.svc.cluster.local:5000 \
  --command -- python - < "$HERE/smoke.py")" || { echo "$out"; die "smoke 실패"; }
line="$(grep '^SMOKE ' <<<"$out")" || { echo "$out"; die "smoke 결과 줄 없음"; }
echo "$line"
for kv in ${line#SMOKE }; do declare "${kv%%=*}=${kv#*=}"; done
ok "파드 안에서 run 기록, 모델 등록, champion alias로 로드·예측"
[[ $artifact_uri == mlflow-artifacts:* ]] || die "artifact_uri가 프록시 경로가 아님: $artifact_uri"
ok "아티팩트는 서버 프록시 경유 ($artifact_uri)"

# 3. Postgres에 run·alias가 있는지
psql_q() { podman exec "$PG_CONTAINER" psql -U "$PG_SU" -d "$DB" -tAc "$1"; }
status="$(psql_q "SELECT status FROM runs WHERE run_uuid = '$run_id'")"
[[ $status == FINISHED ]] || die "Postgres runs에 run $run_id 없음/상태 이상: '$status'"
ok "Postgres runs: $run_id ($status)"
alias_ver="$(psql_q "SELECT version FROM registered_model_aliases WHERE name = 'stage2-smoke' AND alias = 'champion'")"
[[ $alias_ver == "$version" ]] || die "champion alias가 $version 이 아님: '$alias_ver'"
ok "Postgres registered_model_aliases: champion → v$version"

# 4. SeaweedFS에 run 아티팩트·모델 파일이 있는지
s3tool find "$BUCKET" "artifacts/$exp_id/" "*/$run_id/artifacts/smoke.txt" "*/$model_id/*MLmodel" \
  || die "SeaweedFS에서 아티팩트를 찾지 못함"
ok "SeaweedFS s3://$BUCKET/artifacts/$exp_id/ 에 run 아티팩트와 모델(MLmodel)"

echo "2단계 검증 통과"
