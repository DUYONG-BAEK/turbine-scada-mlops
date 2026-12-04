"""모듈 사이에 공유하는 상수."""

# 설비용량 = 명판 정격 출력. 데이터의 이론 출력 곡선(Theoretical_Power_Curve)이 3,600에서 평평함 (5,454스텝).
# 0단계는 관측 최대를 반올림한 3,619를 썼다 (windfc 0.2.0에서 변경, 계획서 5장).
# 비정상 판정 기준(merge.ABN_*)과는 별개다.
CAP_KW = 3600.0
BLOCK_H = 3      # 예측 구간 길이 (시간)

# 재학습: 학습 데이터가 이 개월 수 이상일 때만. evaluate의 expanding(4~12월 평가 = 1~3월 이후)과 같은 기준
MIN_TRAIN_MONTHS = 3


def enough_history(first_day, until) -> bool:
    """first_day(데이터가 처음 있는 날)가 속한 달부터 until(미포함) 전까지 MIN_TRAIN_MONTHS개월 이상인지"""
    return (until.year * 12 + until.month) - (first_day.year * 12 + first_day.month) >= MIN_TRAIN_MONTHS
