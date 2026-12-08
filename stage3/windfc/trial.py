"""7일 대결의 승격 판단 (windfc 0.8.0, 계획서 5장 "8단계 설계 결정"). numpy만 쓴다.
serving.score_day, stage5/check_serving.py(규칙 다시 적용), stage7/analyze.py(재학습 시험)가 같은 함수를 쓴다.

입력: 센 날(8구간 모두 실측) 7일의 일별 차이 d = champion NMAE − challenger NMAE (%p, 양수 = challenger가 나음)
- 개선폭 = mean(d). 하루가 모두 8구간이라 7일 전체 NMAE의 차이와 같다
- p = 일별 차이의 부호 뒤집기 순열 검정(단측): 부호 2^7 = 128가지 중 합이 관측 합 이상인 비율.
  모든 경우를 세는 정확 검정이라 분포 가정이 없고 같은 입력이면 같은 값. 하루 8구간을 하루로 묶어 날 안의 상관을 피한다
- 승격 = 개선폭 ≥ MIN_GAIN 그리고 p < ALPHA (흔히 쓰는 값으로 고정, 재생 결과로 조절)
"""
import itertools

import numpy as np

MIN_GAIN = 0.5  # 최소 개선폭 (%p, 설비용량 대비 NMAE)
ALPHA = 0.05    # 유의수준 (단측)
TOL = 1e-9      # 부호만 바꾼 합이 관측 합과 같을 때 끝자리 차이로 갈리지 않게


def decide(diffs) -> tuple[float, float, bool]:
    """일별 차이 → (개선폭 %p, p값, 승격 여부)"""
    d = np.asarray(diffs, dtype=float)
    signs = np.array(list(itertools.product((1.0, -1.0), repeat=len(d))))
    gain = float(d.mean())
    p = float(np.mean(signs @ d >= d.sum() - TOL))
    return gain, p, bool(gain >= MIN_GAIN and p < ALPHA)
