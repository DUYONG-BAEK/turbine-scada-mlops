#!/usr/bin/env bash
# 5단계 DB: Postgres에 windfc DB·role(쓰기), windfc_ro(읽기, Grafana), 스키마(schema.sql), 파이프라인용 Secret.
# 호스트에서 root로 실행. 다시 실행해도 된다 (비밀번호 유지, 테이블·데이터 유지).
set -euo pipefail
. "$(dirname "$0")/common.sh"

for u in postgres k3s; do
  systemctl is-active --quiet "$u" || die "$u 서비스가 실행 중이 아닙니다 (1단계 확인)"
done

# 1. 비밀번호 (처음에만 생성)
if [[ ! -s $WINDFC_ENV ]]; then
  ( umask 077
    {
      printf 'WINDFC_DB_PASSWORD=%s\n' "$(openssl rand -hex 24)"
      printf 'WINDFC_RO_PASSWORD=%s\n' "$(openssl rand -hex 24)"
    } > "$WINDFC_ENV" )
  log "$WINDFC_ENV 생성"
fi
. "$WINDFC_ENV"

# 2. role·DB (2·4단계와 같은 방식. 비밀번호는 stdin으로). DB 기본 시간대 UTC (계획서 7장 "운영 원칙")
log "Postgres: role $DB, $RO / DB $DB"
psql_su postgres <<SQL
\set pw '$WINDFC_DB_PASSWORD'
\set ro_pw '$WINDFC_RO_PASSWORD'
SELECT format('CREATE ROLE %I LOGIN', '$DB') WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '$DB')\gexec
SELECT format('CREATE ROLE %I LOGIN', '$RO') WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '$RO')\gexec
ALTER ROLE $DB WITH LOGIN PASSWORD :'pw';
ALTER ROLE $RO WITH LOGIN PASSWORD :'ro_pw';
SELECT format('CREATE DATABASE %I OWNER %I', '$DB', '$DB') WHERE NOT EXISTS (SELECT 1 FROM pg_database WHERE datname = '$DB')\gexec
ALTER DATABASE $DB SET timezone TO 'UTC';
SQL

# 3. 스키마: windfc role로 만들어 소유자를 windfc로. 읽기 role에는 지금 테이블과 앞으로 만들 테이블의 SELECT만
log "스키마: $HERE/schema.sql"
{ echo "SET ROLE $DB;"; cat "$HERE/schema.sql"; cat <<SQL
GRANT SELECT ON ALL TABLES IN SCHEMA public TO $RO;
ALTER DEFAULT PRIVILEGES FOR ROLE $DB IN SCHEMA public GRANT SELECT ON TABLES TO $RO;
SQL
} | psql_su "$DB"

# 4. 파이프라인 파드용 Secret (airflow 네임스페이스. 4단계 windfc-env와 따로 두어 4단계 install.sh가 덮어쓰지 않게)
log "k8s Secret $PIPE_NS/$DB_SECRET"
kubectl -n "$PIPE_NS" create secret generic "$DB_SECRET" \
  --from-literal=WINDFC_DB_URL="postgresql://$DB:$WINDFC_DB_PASSWORD@$PG_HOST:5432/$DB" \
  --dry-run=client -o yaml | kubectl apply -f -

log "완료. 확인: $HERE/verify-db.sh"
