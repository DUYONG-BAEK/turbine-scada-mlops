#!/usr/bin/env bash
# 5단계 DB 확인. 호스트에서 root로 실행 (install-db.sh 다음).
#  1) 테이블 4개(forecast, actual, trial, trial_day)가 있고 소유자가 windfc
#  2) windfc role(비밀번호 접속): 시간대 UTC, upsert(같은 키를 다시 쓰면 덮어씀) — 트랜잭션을 되돌려 데이터는 남기지 않음
#  3) windfc_ro role: 읽기 가능, 쓰기 거부
#  4) 클러스터 안 파드에서 Secret windfc-db로 접속 (파이프라인 파드가 쓰는 경로)
set -euo pipefail
. "$(dirname "$0")/common.sh"
. "$WINDFC_ENV"

ok() { echo "PASS: $*"; }
TABLES="actual forecast trial trial_day"

# 1. 테이블·소유자
got=$(psql_as "$DB" "$WINDFC_DB_PASSWORD" <<< \
  "SELECT string_agg(tablename || ':' || tableowner, ' ' ORDER BY tablename) FROM pg_tables WHERE schemaname = 'public'")
want=$(for t in $TABLES; do printf '%s:%s ' "$t" "$DB"; done)
[[ "$got " == "$want" ]] || die "테이블·소유자: '$got' (기대: '$want')"
ok "테이블 $TABLES (소유자 $DB)"

# 2. 쓰기 role: 시간대, upsert. 같은 키로 두 번 쓰고 두 번째 값이 남는지 확인한 뒤 ROLLBACK
tz=$(psql_as "$DB" "$WINDFC_DB_PASSWORD" <<< "SHOW timezone")
[[ $tz == UTC ]] || die "DB 시간대 $tz (UTC여야 함)"
out=$(psql_as "$DB" "$WINDFC_DB_PASSWORD" <<SQL
BEGIN;
INSERT INTO forecast VALUES ('2018-04-01 00:00+00', 'champion', 1, 100, 90, '2018-03-31 12:00+00', '2018-03-31');
INSERT INTO forecast VALUES ('2018-04-01 00:00+00', 'champion', 1, 200, 95, '2018-03-31 12:00+00', '2018-03-31')
  ON CONFLICT (target_time, role) DO UPDATE SET pred_kw = EXCLUDED.pred_kw, base_kw = EXCLUDED.base_kw;
SELECT count(*) || ',' || max(pred_kw) || ',' || max(target_time)::text FROM forecast WHERE tick = '2018-03-31';
ROLLBACK;
SQL
)
[[ $out == "1,200,2018-04-01 00:00:00+00" ]] || die "upsert 결과 '$out' (기대: 1행, 200, UTC 시각)"
ok "$DB: 시간대 UTC, upsert로 같은 키 덮어쓰기 (확인 후 되돌림)"

# 3. 읽기 role
psql_as "$RO" "$WINDFC_RO_PASSWORD" <<< "SELECT count(*) FROM forecast" >/dev/null || die "$RO 가 forecast를 읽지 못함"
if err=$(psql_as "$RO" "$WINDFC_RO_PASSWORD" <<< "INSERT INTO actual VALUES ('2018-04-01 00:00+00', 1, 18, true, false)" 2>&1); then
  die "$RO 가 쓰기에 성공함 (읽기 전용이어야 함)"
fi
[[ $err == *"permission denied"* ]] || die "$RO 쓰기 실패 이유가 권한이 아님: $err"
ok "$RO: 읽기 가능, 쓰기 거부"

# 4. 클러스터 안에서 (이미지는 1단계 verify.sh가 레지스트리에 올린 postgres:17)
POD=windfc-db-check
kubectl -n "$PIPE_NS" delete pod "$POD" --ignore-not-found --wait >/dev/null
kubectl apply -f - >/dev/null <<YAML
apiVersion: v1
kind: Pod
metadata: {name: $POD, namespace: $PIPE_NS}
spec:
  restartPolicy: Never
  containers:
    - name: psql
      image: localhost:5000/smoke/postgres:17
      # \$(변수)는 쿠버네티스가 컨테이너 환경변수(Secret 포함)로 바꿔 넣는다 (셸 없이)
      command: ["psql", "\$(WINDFC_DB_URL)", "-v", "ON_ERROR_STOP=1", "-tAc", "SELECT current_user, count(*) FROM forecast"]
      envFrom: [{secretRef: {name: $DB_SECRET}}]
YAML
if kubectl -n "$PIPE_NS" wait --for=jsonpath='{.status.phase}'=Succeeded "pod/$POD" --timeout=120s >/dev/null; then
  res=$(kubectl -n "$PIPE_NS" logs "$POD")
  kubectl -n "$PIPE_NS" delete pod "$POD" --wait=false >/dev/null
  [[ $res == "$DB|"* ]] || die "파드 결과 '$res' (기대: $DB|<행 수>)"
  ok "파드($PIPE_NS)에서 Secret $DB_SECRET 로 접속: $res"
else
  kubectl -n "$PIPE_NS" describe pod "$POD" | tail -15
  kubectl -n "$PIPE_NS" logs "$POD" 2>/dev/null || true
  die "파드에서 접속 실패 (이미지가 없으면 stage1/verify.sh를 먼저 실행)"
fi

echo "5단계 DB 확인 통과"
