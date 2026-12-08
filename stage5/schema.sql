-- 5단계 DB 스키마: 예측, 실측 3시간 값, 7일 대결 (계획서 5장 "5단계 설계 결정")
-- install-db.sh가 windfc role로 적용한다 (테이블 소유자 = windfc). 다시 적용해도 된다.
-- 시각은 모두 UTC (DB 기본 시간대 UTC). target_time = 3시간 구간의 시작 (00, 03, ..., 21 UTC)
-- 쓰기는 모두 upsert: 같은 날을 다시 처리해도 결과가 같다

-- 예측: 틱 X(X일이 끝난 시점)에 X+1일 8구간. champion은 매일, challenger는 대결 기간에만
CREATE TABLE IF NOT EXISTS forecast (
  target_time   timestamptz NOT NULL,
  role          text NOT NULL CHECK (role IN ('champion', 'challenger')),
  model_version integer NOT NULL,                -- MLflow windfc-lgbm 버전
  pred_kw       double precision NOT NULL,       -- LightGBM 예측 (0 ~ 3,600kW)
  base_kw       double precision,                -- 같은 버전에 딸린 기준선 곡선 예측 (GFS 풍속이 없으면 NULL)
  gfs_init_time timestamptz NOT NULL,            -- 입력 GFS 회차 (대상일 전날 12 UTC)
  tick          date NOT NULL,                   -- 예측한 틱 (대상일 전날). 시점 누수 검사에 쓴다
  PRIMARY KEY (target_time, role)
);

-- 실측 3시간 값: 틱 X에 X일 8구간. SCADA가 없는 구간도 행을 둔다 (n_obs = 0)
CREATE TABLE IF NOT EXISTS actual (
  target_time timestamptz PRIMARY KEY,
  actual_kw   double precision,                  -- 10분 출력 18개 평균. valid일 때만 (아니면 NULL)
  n_obs       smallint NOT NULL,                 -- 구간 안 10분 실측 수 (0 ~ 18)
  valid       boolean NOT NULL,                  -- n_obs = 18
  abnormal    boolean NOT NULL                   -- 정지·저출력 스텝이 하나라도 있음
);

-- 7일 대결: challenger 하나당 한 행. result가 NULL이면 진행 중
CREATE TABLE IF NOT EXISTS trial (
  challenger_version integer PRIMARY KEY,
  champion_version   integer NOT NULL,           -- 대결 상대 (그때의 champion)
  start_day          date NOT NULL,              -- 대결 첫날 = 등록 다음 날
  wins               smallint NOT NULL DEFAULT 0,  -- challenger 승리 일수 (0.8.0부터 판단에 쓰지 않는 기록)
  counted_days       smallint NOT NULL DEFAULT 0,  -- 센 날 수 (7이 되면 판단)
  decided_tick       date,                       -- 판단한 틱
  result             text CHECK (result IN ('promoted', 'rejected', 'superseded'))
  -- promoted: 다음 날부터 champion (0.8.0: 개선폭 ≥ 0.5%p 그리고 p < 0.05, 0.7.0까지: 7일 중 4일 이상 승리)
  -- rejected: 탈락 / superseded: 7일이 차기 전에 다음 달 모델
);

-- 대결의 날짜별 결과. 8구간 모두 실측이 있는 날만 센다 (counted)
CREATE TABLE IF NOT EXISTS trial_day (
  challenger_version integer NOT NULL REFERENCES trial,
  day                date NOT NULL,
  counted            boolean NOT NULL,
  champion_nmae      double precision,           -- 그날 NMAE % (counted일 때만)
  challenger_nmae    double precision,
  winner             text CHECK (winner IN ('champion', 'challenger')),  -- 오차가 같으면 champion
  PRIMARY KEY (challenger_version, day)
);

-- 7단계 (windfc 0.7.0, 계획서 5장 "7단계 설계 결정"). 이미 있는 DB에 다시 적용해도 된다
-- 진단 컬럼: 예측 입력이 아니다 (사후 오차 원인 분해·참고 드리프트용)
ALTER TABLE actual ADD COLUMN IF NOT EXISTS wind_ms double precision;   -- 터빈 실측 풍속 3시간 평균 (m/s)
ALTER TABLE forecast ADD COLUMN IF NOT EXISTS gfs_ws double precision;  -- 입력 GFS 100m 풍속 (구간 시작·끝 평균, m/s)

-- 일별 오차 원인 분해 리포트: 틱 X에 X일. % = 설비용량 3,600kW 대비. 오차 항목은 실측이 있는 구간만
CREATE TABLE IF NOT EXISTS daily_report (
  day           date PRIMARY KEY,
  model_version integer NOT NULL,                -- 그날 champion
  n_valid       smallint NOT NULL,               -- 실측이 있는 구간 수
  n_abn         smallint NOT NULL,               -- 그중 비정상(정지·저출력) 구간 수
  nmae_model    double precision,                -- champion NMAE
  nmae_base     double precision,                -- 기준선 NMAE (리포트 항목. 트리거가 아님)
  wind_part     double precision,                -- 풍속 예측 몫 mean(P − C(w))
  turb_part     double precision,                -- 터빈 몫 mean(C(w) − A). wind_part + turb_part = mean(P − A)
  mae_wind      double precision,                -- mean|P − C(w)|
  mae_turb      double precision,                -- mean|C(w) − A|
  cause         text CHECK (cause IN ('풍속 예측', '터빈')),  -- 절댓값 평균이 큰 쪽
  wind_sum      double precision NOT NULL,       -- 신호 집계용: 그날 Σ(P − C(w)) kW (실측 출력 없이 풍속만 있어도 셈)
  wind_n        smallint NOT NULL,               -- 그 구간 수
  signal        double precision,                -- 재학습 신호: 최근 28일 Σwind_sum / Σwind_n (%). 구간이 절반 미만이면 NULL
  resid_drift   double precision                 -- 참고: Evidently 정규화 Wasserstein, 최근 14일 (터빈 풍속 − GFS 풍속) vs 학습 구간
);

-- 사람 판단: 신호가 기준을 넘은 날 하나당 한 행. pending이면 파이프라인이 새 날을 적재하지 않는다
CREATE TABLE IF NOT EXISTS decision (
  day             date PRIMARY KEY,              -- 신호가 기준을 넘은 날 (그날 리포트 뒤 멈춤)
  signal          double precision NOT NULL,
  resid_drift     double precision,
  status          text NOT NULL CHECK (status IN ('pending', 'retrain', 'none')),
  created_at      timestamptz NOT NULL DEFAULT now(),
  decided_at      timestamptz,
  retrain_version integer                        -- retrain: 학습 기준일 = day + 1로 등록한 버전 (7일 대결)
);

-- 8단계 (windfc 0.8.0, 계획서 5장 "8단계 설계 결정"): 승격 판단 근거. 판단한 대결만 값이 있다 (superseded·0.7.0 이전 판단은 NULL)
ALTER TABLE trial ADD COLUMN IF NOT EXISTS nmae_gain double precision;  -- 7일 개선폭 %p = mean(champion NMAE − challenger NMAE)
ALTER TABLE trial ADD COLUMN IF NOT EXISTS p_value double precision;    -- 일별 차이 부호 뒤집기 순열 검정 (단측)
