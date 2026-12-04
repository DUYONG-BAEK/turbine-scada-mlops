"""stage4/verify.sh가 windfc 이미지 안에서 실행한다 (MLflow는 port-forward로 연결).

  check REF_PREDS   등록 모델 windfc-lgbm을 정답(0.2.0 lgbm/preds_3h.csv)과 비교
  reset             등록 모델 windfc-lgbm을 지운다 (실험의 run은 남는다)

check 항목
- 학습 기준일(until) 2018-04-01 ~ 2019-01-01의 버전 10개, challenger = 2019-01-01 버전
- 4~12월용 버전 9개: 직전 버전 평가로 기록된 그 달 예측(eval/preds_prev_month.csv) = 정답 expanding의 같은 달 (행마다 문자열 비교).
  달 끝 SCADA 공백으로 누적 테이블에 없는 행은 정답에서 실측 없는(valid=False) 구간일 때만 허용
  기록된 eval_lgbm_nmae_all·eval_gfs_curve_dir_nmae_all = 정답 예측으로 계산한 값 (정답은 소수 둘째 자리로 반올림돼 있어 0.01 이내)
"""
import csv
import sys

from mlflow import MlflowClient
from mlflow.artifacts import download_artifacts

NAME = "windfc-lgbm"
CAP_KW = 3600.0
METHODS = ["persistence", "climatology", "gfs_curve", "gfs_curve_dir", "lgbm"]
UNTILS = [f"2018-{m:02d}-01" for m in range(4, 13)] + ["2019-01-01"]

c = MlflowClient()
cmd = sys.argv[1]
fail = 0


def ok(msg):
    print(f"OK    {msg}")


def bad(msg):
    global fail
    print(f"DIFF  {msg}")
    fail = 1


if cmd == "reset":
    try:
        c.delete_registered_model(NAME)
        print(f"등록 모델 {NAME} 삭제")
    except Exception as e:  # 없으면
        print(f"등록 모델 {NAME} 없음 ({type(e).__name__})")
    sys.exit(0)

ref_rows = list(csv.DictReader(open(sys.argv[2])))
versions = {}
for v in c.search_model_versions(f"name='{NAME}'"):
    u = v.tags.get("until")
    if u not in versions or int(v.version) > int(versions[u].version):
        versions[u] = v  # 같은 달을 다시 학습했으면 최신
missing = [u for u in UNTILS if u not in versions]
if missing:
    bad(f"버전 없음: {missing}")
else:
    ok(f"버전 {len(UNTILS)}개: " + ", ".join(f"{u}=v{versions[u].version}" for u in UNTILS))

ch = c.get_model_version_by_alias(NAME, "challenger")
if ch.tags.get("until") == UNTILS[-1]:
    ok(f"challenger = v{ch.version} (until {UNTILS[-1]})")
else:
    bad(f"challenger = v{ch.version} (until {ch.tags.get('until')}), {UNTILS[-1]}이어야 함")

for u in UNTILS[:-1]:
    if u not in versions:
        continue
    v, month = versions[u], int(u[5:7])
    run = c.get_run(v.run_id)
    m = run.data.metrics
    if run.data.tags.get("eval_month") != u[:7] or "eval_lgbm_nmae_all" not in m:
        bad(f"{month}월 v{v.version}: 직전 버전 평가 기록 없음")
        continue
    path = download_artifacts(run_id=v.run_id, artifact_path="eval/preds_prev_month.csv")
    got = {line.split(",", 1)[0]: line.rstrip("\n") for line in list(open(path))[1:]}
    ref = [r for r in ref_rows if r["scheme"] == "expanding" and int(r["month"]) == month]
    exp = {r["t"]: ",".join([r["t"], *(r[f"p_{k}"] for k in METHODS)]) for r in ref}
    # 달 끝에 SCADA가 없는 날이 있으면 그 시점의 누적 테이블에는 그 날 행이 없다 (병합 격자가 마지막 SCADA 시각에서 끝남).
    # 1년치로 만든 정답 테이블에는 실측 없음(valid=False) 행으로 있다. 빠진 행이 모두 실측 없는 구간이면 평가 표본은 같다
    valid = {r["t"]: r["valid"] == "True" for r in ref}
    missing = [t for t in exp if t not in got]
    extra = [t for t in got if t not in exp]
    changed = [t for t in got if t in exp and got[t] != exp[t]]
    if extra or changed or any(valid[t] for t in missing):
        bad(f"{month}월 v{v.version}: 예측이 정답과 다름 (정답에 없는 행 {len(extra)}, 다른 행 {len(changed)}, "
            f"실측 있는데 빠진 행 {sum(valid[t] for t in missing)})")
        continue
    note = f", 실측 없는 {len(missing)}구간은 누적 테이블에 없음 ({missing[0][:10]} ~ {missing[-1][:10]})" if missing else ""
    # 지표: 모든 방법의 예측이 있는 valid 구간 (evaluate와 같은 표본)
    ev = [r for r in ref if r["valid"] == "True" and all(r[f"p_{k}"] != "" for k in METHODS)]
    diffs = []
    for k in ("lgbm", "gfs_curve_dir"):
        nmae = sum(abs(float(r[f"p_{k}"]) - float(r["target"])) for r in ev) / len(ev) / CAP_KW * 100
        diffs.append((k, m[f"eval_{k}_nmae_all"], nmae))
    if all(abs(a - b) <= 0.01 for _, a, b in diffs) and int(m["eval_n"]) == len(ev):
        ok(f"{month}월 v{v.version}: 예측 {len(got)}구간 = 정답{note}, NMAE LightGBM {diffs[0][1]:.2f} / 기준선 {diffs[1][1]:.2f}")
    else:
        bad(f"{month}월 v{v.version}: 지표 차이 {diffs}, n {m['eval_n']} vs {len(ev)}")

sys.exit(fail)
