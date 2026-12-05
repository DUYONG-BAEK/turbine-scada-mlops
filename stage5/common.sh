# 5단계 설치·확인 스크립트 공용. 직접 실행하지 않는다.
DB=windfc                          # 예측·실측·대결 결과 DB. 같은 이름의 role이 소유하고 파이프라인이 쓴다
RO=windfc_ro                       # 읽기 전용 role (Grafana)
PIPE_NS=airflow                    # 파이프라인 파드(KubernetesPodOperator)가 뜨는 네임스페이스
DB_SECRET=windfc-db                # 파이프라인 파드에 붙일 DB 접속 Secret
PG_HOST=postgres.infra.svc.cluster.local   # 1단계: 클러스터 안에서 호스트 Postgres로 가는 서비스
WINDFC_ENV=/etc/mlops/windfc.env
HERE="$(cd "$(dirname "$0")" && pwd)"

export PATH="/usr/local/bin:$PATH"   # sudo secure_path에는 k3s 설치 위치(/usr/local/bin)가 없다
kubectl() { k3s kubectl "$@"; }
log() { echo "==> $*"; }
die() { echo "ERROR: $*" >&2; exit 1; }

[[ $EUID -eq 0 ]] || die "root로 실행하세요"

# Postgres 컨테이너 이름 (2·4단계 common.sh와 같은 방식)
if [[ -z ${PG_CONTAINER:-} ]]; then
  for c in postgres systemd-postgres; do
    podman container exists "$c" && { PG_CONTAINER=$c; break; }
  done
fi
[[ -n ${PG_CONTAINER:-} ]] || die "Postgres 컨테이너를 찾지 못했습니다. PG_CONTAINER=<이름> 으로 지정하세요"
PG_SU="$(podman exec "$PG_CONTAINER" printenv POSTGRES_USER || echo postgres)"

# 슈퍼유저로 windfc DB에 (stdin SQL)
psql_su() { podman exec -i "$PG_CONTAINER" psql -q -v ON_ERROR_STOP=1 -U "$PG_SU" -d "${1:-$DB}"; }
# 지정한 role로 비밀번호 접속 (TCP. 파이프라인·Grafana가 실제로 쓰는 인증 경로). 사용: psql_as <role> <비밀번호> <<< "SQL"
# SQL을 stdin으로 받는다 (-c는 여러 문장 중 마지막 결과만 출력함)
psql_as() { podman exec -i -e PGPASSWORD="$2" "$PG_CONTAINER" psql -h 127.0.0.1 -U "$1" -d "$DB" -v ON_ERROR_STOP=1 -qtA; }
