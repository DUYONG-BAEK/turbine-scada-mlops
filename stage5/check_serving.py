"""stage5/verify.sh가 windfc 이미지 안에서 실행한다. DB(WINDFC_DB_URL), MLflow(MLFLOW_TRACKING_URI), 저장소(WINDFC_STORE).

  check REF_PREDS   운영 시나리오 재생 결과 확인 (REF_PREDS = 정답 0.2.0 lgbm/preds_3h.csv)
  reset             DB의 예측·실측·대결·리포트·판단을 비우고 등록 모델 windfc-lgbm을 지운다

check 항목 (계획서 5장 "5단계 설계 결정" 검증. 판단에 미래 데이터가 쓰이지 않았는지를 본다)
 1) 완전성: 실측 = 적재한 날(2017-12-31 ~ 2018-12-31) × 8구간 (첫 틱 2017-12-31은 SCADA가 없어 n_obs = 0), champion 예측 09-01 ~ 12-31 × 8구간 (SCADA 없는 날 포함), 8월까지 예측 없음
 2) 운영 전 학습 없음: 등록 버전의 학습 기준일이 모두 운영 시작일 이후 (첫 버전 = 1~8월)
    시점 누수: 모든 예측이 대상일 전날 틱에 그날 12 UTC GFS로 만들어졌고, 예측한 모델의 학습 기준일(until) ≤ 대상일
    대결의 센 날 ≤ 판단 틱
 3) 재현: 날짜별 오차·승자·센 날을 DB의 예측·실측으로 다시 계산 = 기록, 승격 규칙(0.8.0: 개선폭·순열 검정)을 다시 적용 = 결과·개선폭·p값,
    결과로 다시 만든 champion 이력 = 매일 champion 예측의 모델 버전, challenger 예측은 대결 기간에만, MLflow alias·태그 = DB
 4) 예측 재계산: 버전마다 MLflow에서 모델·곡선을 받아 GFS 원본으로 다시 예측 = DB (LightGBM, 기준선)
 5) 정답: 9월 champion(1~8월 학습, until 2018-09-01) 예측 = 정답 expanding 9월 (LightGBM, GFS+풍향 곡선)
 6) 실측 = 마지막 학습 테이블(train/2019-01-01/table_3h.csv)의 같은 구간
"""
import csv
import io
import sys
from collections import defaultdict

import numpy as np
import pandas as pd

from windfc import baseline, db, model, registry, serving, table, trial
from windfc.common import CAP_KW
from windfc.store import Store

GO_LIVE, LAST = pd.Timestamp("2018-09-01"), pd.Timestamp("2018-12-31")  # 운영 시작 (계획서 5장)
fail = 0


def ok(msg):
    print(f"OK    {msg}")


def bad(msg):
    global fail
    print(f"DIFF  {msg}")
    fail = 1


def check(cond, msg_ok, msg_bad):
    ok(msg_ok) if cond else bad(msg_bad)


def q(conn, sql):
    cur = conn.execute(sql)
    return pd.DataFrame(cur.fetchall(), columns=[d.name for d in cur.description])


def none(x):
    """DB의 NULL (DataFrame에서 None 또는 NaN) → None"""
    return None if x is None or (isinstance(x, float) and np.isnan(x)) else x


def naive(s):
    return pd.to_datetime(s).dt.tz_convert("UTC").dt.tz_localize(None)


cmd = sys.argv[1]
if cmd == "reset":
    with db.connect() as conn:
        conn.execute("TRUNCATE trial_day, trial, forecast, actual, daily_report, decision")
    print("DB: forecast, actual, trial, trial_day, daily_report, decision 비움")
    from mlflow import MlflowClient
    try:
        MlflowClient().delete_registered_model(registry.NAME)
        print(f"등록 모델 {registry.NAME} 삭제")
    except Exception as e:  # 없으면
        print(f"등록 모델 {registry.NAME} 없음 ({type(e).__name__})")
    sys.exit(0)

from mlflow import MlflowClient  # noqa: E402

client = MlflowClient()
with db.connect() as conn:
    f = q(conn, "SELECT * FROM forecast ORDER BY target_time, role")
    a = q(conn, "SELECT * FROM actual ORDER BY target_time")
    tr = q(conn, "SELECT * FROM trial ORDER BY challenger_version")
    td = q(conn, "SELECT * FROM trial_day ORDER BY challenger_version, day")
f["t"], a["t"] = naive(f.target_time), naive(a.target_time)
f["date"] = f.t.dt.normalize()
versions = {int(v.version): v for v in client.search_model_versions(f"name='{registry.NAME}'")}
until = {k: pd.Timestamp(v.tags["until"]) for k, v in versions.items()}

# ---------- 1) 완전성
days = pd.date_range("2017-12-31", LAST)
first = a[a.t < "2018-01-01"]
check(len(a) == len(days) * 8 and set(a.t.dt.normalize()) == set(days) and (first.n_obs == 0).all(),
      f"실측 {len(a)}행 = 적재한 {len(days)}일 × 8구간 (첫 틱 2017-12-31은 SCADA 없음, SCADA 없는 구간 {int((a.n_obs == 0).sum())}개 포함)",
      f"실측 {len(a)}행, 2017-12-31 n_obs {first.n_obs.tolist()}")
cf = f[f.role == "champion"]
want = pd.date_range(GO_LIVE, LAST)
check(len(cf) == len(want) * 8 and set(cf.date) == set(want) and f.date.min() == GO_LIVE,
      f"champion 예측 {len(cf)}행 = {GO_LIVE:%m-%d} ~ {LAST:%m-%d} {len(want)}일 × 8구간, 운영 시작 전 예측 없음",
      f"champion 예측 {len(cf)}행, 첫 대상일 {f.date.min()}")

# ---------- 2) 운영 전 학습 없음, 시점 누수
first_v = min(until)
check(until[first_v] == GO_LIVE and all(u >= GO_LIVE for u in until.values()),
      f"운영 전 학습 없음: 첫 버전 v{first_v}의 학습 기준일 {until[first_v]:%Y-%m-%d}, 등록 {len(until)}개",
      f"운영 시작 전 기준일로 학습한 버전: {sorted((v, f'{u:%Y-%m-%d}') for v, u in until.items() if u < GO_LIVE)}")
tick_ok = (pd.to_datetime(f.tick) == f.date - pd.Timedelta(days=1)).all()
gfs_ok = (naive(f.gfs_init_time) == pd.to_datetime(f.tick) + pd.Timedelta(hours=12)).all()
check(tick_ok and gfs_ok, "모든 예측: 대상일 전날 틱, 그날 12 UTC GFS 회차", f"틱 {tick_ok}, GFS 회차 {gfs_ok}")
late = f[[until[v] > d for v, d in zip(f.model_version, f.date)]]
check(late.empty, "모든 예측: 모델 학습 기준일(until) ≤ 대상일 (대상일 이후 데이터로 학습한 모델 없음)",
      f"대상일보다 늦은 until 모델로 예측 {len(late)}행: {late[['t', 'role', 'model_version']].head().values.tolist()}")
dec = tr.dropna(subset=["decided_tick"]).set_index("challenger_version").decided_tick
late_days = td[[d > dec.get(v, pd.Timestamp.max.date()) for v, d in zip(td.challenger_version, td.day)]]
check(late_days.empty, "대결: 모든 채점일 ≤ 판단 틱", f"판단 틱 뒤 채점 {len(late_days)}건")

# ---------- 3) 재현
act = a.set_index("t")
rec_bad = []
for r in td.itertuples():
    d = pd.Timestamp(r.day)
    blk = act.loc[d:d + pd.Timedelta(hours=21)]
    counted = len(blk) == 8 and bool(blk.valid.all())
    nm = {}
    if counted:
        for role in ("champion", "challenger"):
            x = f[(f.role == role) & (f.date == d)].sort_values("t")
            nm[role] = float(np.mean([abs(p - blk.actual_kw[t]) for t, p in zip(x.t, x.pred_kw)]) / CAP_KW * 100)
    winner = None if not counted else ("challenger" if nm["challenger"] < nm["champion"] else "champion")
    same = (counted == r.counted and winner == none(r.winner)
            and all(abs(nm[k] - getattr(r, f"{k}_nmae")) < 1e-9 for k in nm))
    if not same:
        rec_bad.append((r.challenger_version, str(r.day)))
check(not rec_bad, f"대결 날짜별 {len(td)}건: DB의 예측·실측으로 다시 계산한 센 날·오차·승자 = 기록",
      f"다시 계산과 다른 날: {rec_bad[:5]}")

# 대결 결과·champion 이력을 규칙으로 다시 만든다
champ_from = {GO_LIVE: registry.version_by_until(f"{GO_LIVE:%Y-%m-%d}")}  # 운영 시작: 사람이 지정한 1~8월 모델 (v1)
rule_bad, starts = [], {}
for r in tr.itertuples():
    v = r.challenger_version
    rows = td[td.challenger_version == v]
    cnt = rows[rows.counted]
    n, wins = len(cnt), int((cnt.winner == "challenger").sum())
    starts[v] = pd.Timestamp(r.start_day)
    if (n, wins) != (r.counted_days, r.wins):
        rule_bad.append(f"v{v} 집계 {n}일 {wins}승 ≠ 기록 {r.counted_days}일 {r.wins}승")
    if n >= serving.TRIAL_DAYS:
        k = cnt.iloc[:serving.TRIAL_DAYS]
        gain, p, promoted = trial.decide(k.champion_nmae - k.challenger_nmae)
        exp = "promoted" if promoted else "rejected"
        exp_tick = cnt.day.iloc[serving.TRIAL_DAYS - 1]
        g0, p0 = none(r.nmae_gain), none(r.p_value)
        if g0 is None or p0 is None or not (abs(gain - g0) < 1e-9 and abs(p - p0) < 1e-12):
            rule_bad.append(f"v{v} 개선폭·p {r.nmae_gain}·{r.p_value} ≠ 다시 계산 {gain}·{p}")
    else:
        nxt = tr[tr.challenger_version > v].start_day
        exp = "superseded" if len(nxt) else None
        exp_tick = (pd.Timestamp(nxt.iloc[0]) - pd.Timedelta(days=1)).date() if len(nxt) else None
    got_tick = none(r.decided_tick)
    if none(r.result) != exp or got_tick != exp_tick:
        rule_bad.append(f"v{v} 결과 {r.result}@{got_tick} ≠ 규칙 {exp}@{exp_tick}")
    if exp == "promoted":
        champ_from[pd.Timestamp(exp_tick) + pd.Timedelta(days=1)] = v
    tags = versions[v].tags
    if exp is not None and tags.get("trial_result") != exp:
        rule_bad.append(f"v{v} MLflow 태그 trial_result={tags.get('trial_result')} ≠ {exp}")
summary = ", ".join(f"v{r.challenger_version}:{none(r.result) or '진행 중'}({r.wins}/{r.counted_days}"
                    + ("" if none(r.nmae_gain) is None else f", {r.nmae_gain:+.2f}%p p={r.p_value:.3f}") + ")" for r in tr.itertuples())
check(not rule_bad, f"대결 {len(tr)}개 결과 = 규칙(개선폭 ≥ {trial.MIN_GAIN}%p, p < {trial.ALPHA}) 재적용: {summary}",
      "; ".join(rule_bad))
reg_after_live = sorted(v for v, u in until.items() if u > GO_LIVE)
check(sorted(tr.challenger_version) == reg_after_live, f"운영 중 등록된 버전마다 대결 시작 ({len(reg_after_live)}개)",
      f"대결 {sorted(tr.challenger_version)} ≠ 운영 중 등록 {reg_after_live}")

# champion 이력: 대상일마다 기대 버전
keys = sorted(champ_from)
exp_v = cf.date.map(lambda d: champ_from[max(k for k in keys if k <= d)])
wrong = cf[exp_v.values != cf.model_version.values]
hist = " → ".join(f"v{champ_from[k]}({k:%m-%d}~)" for k in keys)
check(wrong.empty, f"champion 이력 = 대결 결과로 다시 만든 이력: {hist}", f"다른 날 {sorted(set(wrong.date.dt.strftime('%m-%d')))[:5]}")
alias = registry.champion_version()
check(alias == champ_from[keys[-1]], f"MLflow champion alias = v{alias}", f"alias v{alias} ≠ v{champ_from[keys[-1]]}")

# challenger 예측은 대결 기간에만
chf = f[f.role == "challenger"]
ch_bad = []
last_target = f.date.max()
for r in tr.itertuples():
    end = pd.Timestamp(r.decided_tick) if none(r.result) else last_target
    want_days = set(pd.date_range(r.start_day, end)) & set(want)
    got = chf[chf.model_version == r.challenger_version]
    if set(got.date) != want_days or len(got) != 8 * len(want_days):
        ch_bad.append(f"v{r.challenger_version}: {len(got)}행")
others = chf[~chf.model_version.isin(tr.challenger_version)]
check(not ch_bad and others.empty, f"challenger 예측 {len(chf)}행: 각 대결의 첫날 ~ 판단 틱에만", f"{ch_bad} 대결 밖 {len(others)}행")

# ---------- 4) 예측 재계산 (버전별 모델·곡선, GFS 원본)
st = Store()
rows = baseline.add_wind(table.from_gfs(io.BytesIO(st.get("source/gfs_0p25_2018_dayahead.csv")))).set_index("t", drop=False)
re_bad = 0
for v, g in f.groupby("model_version"):
    booster, curve = serving.load_version(int(v))
    x = rows.loc[g.t]
    pred = model.predict_kw(booster, x).round(2)
    base = baseline.predict(curve, x).round(2)
    base_db = g.base_kw.to_numpy(dtype=float)
    re_bad += int((pred != g.pred_kw.to_numpy()).sum()) + int((~((base == base_db) | (np.isnan(base) & np.isnan(base_db)))).sum())
check(re_bad == 0, f"예측 {len(f)}행: 버전별 모델·곡선으로 GFS 원본에서 다시 예측 = DB (LightGBM, 기준선)",
      f"다른 값 {re_bad}개")

# ---------- 5) 정답 9월 (첫 champion = 정답 expanding의 9월 모델)
ref = pd.DataFrame(list(csv.DictReader(open(sys.argv[2]))))
ref = ref[(ref.scheme == "expanding") & (ref.month == str(GO_LIVE.month))]
ref["t"] = pd.to_datetime(ref.t)
m1 = cf[cf.date.dt.month == GO_LIVE.month].merge(ref, on="t")
fl = lambda s: pd.to_numeric(s.replace("", np.nan))  # noqa: E731
same_l = (m1.pred_kw.to_numpy() == fl(m1.p_lgbm).to_numpy()).all()
b1, b2 = m1.base_kw.to_numpy(dtype=float), fl(m1.p_gfs_curve_dir).to_numpy()
same_b = ((b1 == b2) | (np.isnan(b1) & np.isnan(b2))).all()
check(len(m1) == 240 and same_l and same_b, f"9월 champion 예측 {len(m1)}구간 = 정답 expanding 9월 (LightGBM, GFS+풍향 곡선)",
      f"{len(m1)}구간, LightGBM 같음 {same_l}, 기준선 같음 {same_b}")

# ---------- 6) 실측 = 마지막 학습 테이블
t = table.read(io.BytesIO(st.get("train/2019-01-01/table_3h.csv")))
exp_a = t[["t", "target", "n_obs", "valid", "abnormal"]].rename(columns={"target": "actual_kw"}).reset_index(drop=True)
got_a = a[a.t >= "2018-01-01"][["t", "actual_kw", "n_obs", "valid", "abnormal"]].reset_index(drop=True)
check(exp_a.to_csv(index=False) == got_a.to_csv(index=False), f"2018년 실측 {len(got_a)}행 = 마지막 학습 테이블",
      "실측이 학습 테이블과 다름")

# ---------- 참고: 운영 성적 (합격 기준 아님)
d = cf.merge(a[a.valid][["t", "actual_kw"]], on="t")
for name, col in [("champion LightGBM", "pred_kw"), ("champion 기준선", "base_kw")]:
    e = ((d[col] - d.actual_kw) / CAP_KW).abs()
    print(f"참고  9~12월 {name} NMAE {e.mean() * 100:.2f}% ({e.notna().sum()}구간)")
print(f"참고  정답 expanding(매월 무조건 교체) LightGBM: 계획서 7장 (실제 데이터 16.36%)")
sys.exit(fail)
