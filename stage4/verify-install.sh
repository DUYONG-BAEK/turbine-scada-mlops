#!/usr/bin/env bash
# 4단계 Airflow 설치 확인. 호스트에서 root로 실행 (install.sh 다음, dags/를 GitHub에 푸시한 뒤).
#  1) Airflow 구성 요소가 모두 준비됨, 이미지에 필요한 provider(amazon, cncf.kubernetes)가 있음,
#     executor에 LocalExecutor, 스케줄러에 DAG 폴더 (2026-12-05)
#  2) git-sync로 받은 windfc_smoke DAG가 메타DB에 등록됨 (import 오류 없음)
#  3) windfc_smoke 실행 성공: 워커 파드 → windfc 파드(KubernetesPodOperator) → S3 쓰기·읽기, MLflow 응답
#  4) 태스크 로그가 s3://airflow-logs 에 올라감 (원격 로깅), 파이프라인 원본이 s3://windfc/source/ 에 있음
# 실행할 때마다 windfc_smoke 실행이 하나 늘어난다.
set -euo pipefail
. "$(dirname "$0")/common.sh"

DAG_ID=windfc_smoke
ok() { echo "PASS: $*"; }
af() { kubectl -n "$NS" exec deploy/$RELEASE-scheduler -c scheduler -- "$@"; }

# 1. 구성 요소·provider
for r in $(kubectl -n "$NS" get deploy,sts -o name); do
  kubectl -n "$NS" rollout status "$r" --timeout=120s >/dev/null || die "$r 준비 안 됨"
done
ok "구성 요소: $(kubectl -n "$NS" get deploy,sts -o name | sed 's|.*/||' | tr '\n' ' ')"
ver=$(af python -c 'import airflow, airflow.providers.amazon, airflow.providers.cncf.kubernetes; print(airflow.__version__)') \
  || die "Airflow 이미지에 amazon·cncf.kubernetes provider가 없습니다"
ok "Airflow $ver, provider amazon·cncf.kubernetes 있음"
exe=$(af airflow config get-value core executor)
[[ $exe == *LocalExecutor* ]] || die "executor에 LocalExecutor가 없습니다 ($exe). values.yaml을 적용했는지 (install.sh)"
dags=$(af airflow config get-value core dags_folder)
af test -f "$dags/windfc_smoke.py" || die "스케줄러 컨테이너에 DAG 폴더($dags)가 없습니다 (LocalExecutor 태스크가 DAG를 읽지 못함)"
ok "executor $exe, 스케줄러에 DAG 폴더 $dags (windfc DAG 태스크는 LocalExecutor)"

# 2. DAG 등록 (git-sync 30초 + DAG 파일 탐색 30초 주기)
log "DAG $DAG_ID 등록 대기"
for i in $(seq 60); do
  [[ $(psql_q "SELECT count(*) FROM dag WHERE dag_id = '$DAG_ID'") == 1 ]] && break
  sleep 10
done
errs=$(psql_q "SELECT filename || ': ' || left(stacktrace, 300) FROM import_error")
[[ -z $errs ]] || { echo "$errs"; die "DAG import 오류"; }
[[ $(psql_q "SELECT count(*) FROM dag WHERE dag_id = '$DAG_ID'") == 1 ]] \
  || die "$DAG_ID 가 10분 안에 등록되지 않음 (dags/를 GitHub main에 푸시했는지, dag-processor 로그 확인)"
ok "DAG $DAG_ID 등록 (git-sync → dag-processor)"

# 3. 실행
af airflow dags unpause "$DAG_ID" >/dev/null
before=$(psql_q "SELECT coalesce(max(id), 0) FROM dag_run WHERE dag_id = '$DAG_ID'")
af airflow dags trigger "$DAG_ID" >/dev/null
log "실행 대기 (워커·windfc 파드 기동)"
state=""
for i in $(seq 90); do
  state=$(psql_q "SELECT state FROM dag_run WHERE dag_id = '$DAG_ID' AND id > $before ORDER BY id DESC LIMIT 1")
  [[ $state == success || $state == failed ]] && break
  sleep 10
done
[[ $state == success ]] || die "$DAG_ID 실행 결과: '${state:-없음}' (UI 또는 kubectl -n $NS get pods 로 확인)"
ok "$DAG_ID 실행 성공: 워커 파드 → windfc 파드, S3 쓰기·읽기, MLflow 응답"

# 4. S3
n_logs=$(s3tool count "$LOG_BUCKET" "logs/dag_id=$DAG_ID/")
(( n_logs > 0 )) || die "s3://$LOG_BUCKET/logs/dag_id=$DAG_ID/ 에 로그가 없음 (원격 로깅)"
ok "태스크 로그 s3://$LOG_BUCKET/logs/dag_id=$DAG_ID/ (${n_logs}개)"
n_src=$(s3tool count "$DATA_BUCKET" source/)
[[ $n_src == 3 ]] || die "s3://$DATA_BUCKET/source/ 객체 ${n_src}개 (3개여야 함)"
ok "파이프라인 원본 s3://$DATA_BUCKET/source/ 3개"

echo "4단계 설치 확인 통과"
