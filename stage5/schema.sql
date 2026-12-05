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
  wins               smallint NOT NULL DEFAULT 0,  -- challenger 승리 일수
  counted_days       smallint NOT NULL DEFAULT 0,  -- 센 날 수 (7이 되면 판단)
  decided_tick       date,                       -- 판단한 틱
  result             text CHECK (result IN ('promoted', 'rejected', 'superseded'))
  -- promoted: 7일 중 4일 이상 승리 → 다음 날부터 champion / rejected: 탈락 / superseded: 7일이 차기 전에 다음 달 모델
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
