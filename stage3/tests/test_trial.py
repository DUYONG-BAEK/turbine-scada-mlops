"""windfc 0.8.0 승격 판단(windfc.trial) 로컬 테스트. numpy만 있으면 된다.

python -I stage3/tests/test_trial.py $PWD/stage3
확인
 1) p값 = 손으로 센 값 (7일 모두 양수 → 1/128, 하나만 음수 → 크기에 따라 순위가 정해짐)
 2) 개선폭·p 두 조건이 모두 맞아야 승격 (개선폭만 크거나 p만 작으면 탈락)
 3) 차이가 모두 0(실력이 같음)이면 p = 1, 탈락. 기존 규칙(4승)으로 승격되던 "4일 조금 이기고 3일 크게 짐"은 탈락
 4) 실력이 같은 두 모델(일별 차이가 0 중심 무작위)에서 승격 비율 ≤ ALPHA
"""
import sys

import numpy as np

sys.path.insert(0, sys.argv[1])
import importlib.util  # noqa: E402

# windfc/__init__ 없이 trial.py만 읽는다 (serving 등은 lightgbm·mlflow가 필요)
spec = importlib.util.spec_from_file_location("trial", f"{sys.argv[1]}/windfc/trial.py")
trial = importlib.util.module_from_spec(spec)
spec.loader.exec_module(trial)

fails = 0


def check(ok: bool, msg: str) -> None:
    global fails
    fails += not ok
    print(("PASS  " if ok else "FAIL  ") + msg)


g, p, prom = trial.decide([1.0, 0.8, 1.2, 0.5, 0.9, 1.1, 0.7])
check(abs(p - 1 / 128) < 1e-12 and prom and abs(g - 6.2 / 7) < 1e-12, f"1) 7일 모두 이김: 개선폭 {g:.3f}%p, p = {p:.4f} (= 1/128), 승격")
# 하나만 음수(-0.3): 합 = 5.7. 관측 합 이상인 부호: 전부 + 인 경우(6.3), 관측 그대로(5.7) → 2/128
g, p, prom = trial.decide([1.0, 0.8, 1.2, 0.5, 0.9, 1.1, -0.3])
check(abs(p - 2 / 128) < 1e-12 and prom, f"1) 하루 작게 짐: p = {p:.4f} (= 2/128), 승격")
# 진 날의 차이가 크면 승리 날 수가 같아도 p가 커진다
g, p, prom = trial.decide([0.4, 0.4, 0.4, 0.4, 0.4, 0.4, -3.0])
check(not prom and p > 0.5, f"1) 하루 크게 짐: 개선폭 {g:.3f}%p, p = {p:.3f}, 탈락")

g, p, prom = trial.decide([0.3, 0.2, 0.4, 0.3, 0.2, 0.3, 0.1])
check(p < trial.ALPHA and g < trial.MIN_GAIN and not prom, f"2) 매일 조금씩 이김: p = {p:.4f} < α 이지만 개선폭 {g:.2f} < {trial.MIN_GAIN}%p → 탈락")
g, p, prom = trial.decide([6.0, -1.0, 2.0, -1.5, 1.0, -0.5, 0.5])
check(g >= trial.MIN_GAIN and p >= trial.ALPHA and not prom, f"2) 개선폭 {g:.2f}%p ≥ {trial.MIN_GAIN} 이지만 p = {p:.3f} → 탈락")

g, p, prom = trial.decide([0.0] * 7)
check(p == 1.0 and not prom, f"3) 모두 같음: p = {p}, 탈락")
old = [0.1, 0.1, 0.1, 0.1, -2.0, -2.0, -2.0]  # 기존 규칙으로는 4승 → 승격
g, p, prom = trial.decide(old)
check(not prom, f"3) 4일 조금 이기고 3일 크게 짐(기존 규칙 승격): 개선폭 {g:.2f}%p, p = {p:.3f}, 탈락")

rng = np.random.default_rng(0)
rate = np.mean([trial.decide(rng.normal(0, 1, 7))[2] for _ in range(4000)])
check(rate <= trial.ALPHA, f"4) 실력이 같을 때 승격 비율 {rate:.4f} ≤ α {trial.ALPHA}")

sys.exit(1 if fails else 0)
