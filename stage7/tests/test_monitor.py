"""7단계 드리프트 계산 서비스 로컬 테스트. stage7/monitor/requirements.txt + httpx 가 깔린 Python으로:

  DO_NOT_TRACK=1 python -I stage7/tests/test_monitor.py $PWD/stage7/monitor

확인
 1) /health
 2) 같은 분포는 드리프트 아님, 평균이 0.8배인 분포는 드리프트 (K-S 0.05, Wasserstein 0.4). null은 버리고 센다
    Wasserstein 기본 0.1은 56개 표본에서 같은 분포도 넘는다 (이 시드에서 0.23). 실제 기준값은 stage7/analyze.sh로 정한다
 3) method·threshold를 안 주면 Evidently 기본값 (기준 1000행 이하 K-S p값 0.05, 초과 정규화 Wasserstein 0.1)
 4) 응답 score = scipy로 따로 계산한 값 (K-S p값, Wasserstein ÷ 기준 표준편차)
 5) 값이 5개 미만이면 422
"""
import sys

import numpy as np
from scipy import stats

sys.path.insert(0, sys.argv[1])
from fastapi.testclient import TestClient  # noqa: E402

import monitor  # noqa: E402

c = TestClient(monitor.app)
rng = np.random.default_rng(7)
fails = []


def check(cond, msg):
    print(("OK    " if cond else "FAIL  ") + msg)
    if not cond:
        fails.append(msg)


def post(columns, **kw):
    r = c.post("/drift", json={"columns": columns, **kw})
    return r.status_code, r.json()


check(c.get("/health").json() == {"status": "ok"}, "1) /health")

# 2) 같은 분포 / 0.8배 (풍속처럼 양수, 표본 수는 7일 = 56구간)
ref = rng.weibull(2.0, 800) * 9
same, low = rng.weibull(2.0, 56) * 9, rng.weibull(2.0, 56) * 9 * 0.8
cur_null = [*same.tolist(), None, None]
for method, thr in (("ks", 0.05), ("wasserstein", 0.4)):
    code, r = post({"same": {"reference": ref.tolist(), "current": cur_null},
                    "low": {"reference": ref.tolist(), "current": low.tolist()}}, method=method, threshold=thr)
    check(code == 200 and r["same"]["n_cur"] == 56 and not r["same"]["drift"] and r["low"]["drift"],
          f"2) {method}: 같은 분포 score {r['same']['score']:.3f} 드리프트 아님, 0.8배 {r['low']['score']:.3f} 드리프트")

# 3) 기본값
for n, want in ((800, ("K-S p_value", 0.05)), (1500, ("Wasserstein distance (normed)", 0.1))):
    code, r = post({"x": {"reference": (rng.weibull(2.0, n) * 9).tolist(), "current": same.tolist()}})
    check(code == 200 and (r["x"]["method"], r["x"]["threshold"]) == want, f"3) 기준 {n}행 기본값 {r['x']['method']} {r['x']['threshold']}")

# 4) score = scipy
_, r = post({"x": {"reference": ref.tolist(), "current": low.tolist()}}, method="ks")
check(abs(r["x"]["score"] - stats.ks_2samp(ref, low).pvalue) < 1e-12, f"4) K-S p값 = scipy ({r['x']['score']:.3g})")
_, r = post({"x": {"reference": ref.tolist(), "current": low.tolist()}}, method="wasserstein")
want = stats.wasserstein_distance(ref, low) / np.std(ref)
check(abs(r["x"]["score"] - want) < 1e-9, f"4) Wasserstein = scipy ÷ 기준 표준편차 ({r['x']['score']:.4f} vs {want:.4f})")

# 5) 표본 부족
code, _ = post({"x": {"reference": ref.tolist(), "current": [1.0, 2.0, None, None, 3.0, 4.0]}})
check(code == 422, f"5) 값 4개 → {code}")

print("통과" if not fails else f"실패 {len(fails)}건")
sys.exit(bool(fails))
