"""7단계 규칙 기준값을 정하기 위한 분석. stage7/analyze.sh가 windfc 이미지 안에서 실행한다 (5단계 재생이 끝난 뒤).
저장소(WINDFC_STORE: source/ 원본), MLflow(등록 버전), DB(날짜별 champion 버전), 드리프트 서비스(MONITOR_URL).

  python - OUT_DIR

시나리오 (대상일 2018-09-01 ~ 12-31, champion은 5단계 재생과 같은 날짜별 버전. 드리프트에 대응한 재학습은 없다고 둔다)
  natural  원본 그대로 (오탐 측정)
  wind08   대상일 11/01부터 GFS 풍속 3개(100m·10m 풍속, 10m 돌풍)를 0.8배 (= GFS 회차 10/31 12 UTC부터. 공급기 주입 후보)
  stop     natural + 10/20~10/22 터빈 정지 (실측 0kW, 비정상 표시. 풍속은 그대로)

날짜별 값 (실측이 있는 구간만, % = 설비용량 3,600kW 대비)
  nmae_model·nmae_base: champion LightGBM·기준선 NMAE. gap7 = 최근 7일 (model − base)
  오차 분해: P−A = (P−C(w)) + (C(w)−A). P 예측, A 실측, w 터빈 실측 풍속, C = champion 학습 정상 구간의 w→출력 0.5 m/s 중앙값 곡선
    wind_part = mean(P−C(w)) 풍속 예보 몫, turb_part = mean(C(w)−A) 터빈 몫 (부호 있음, 합 = bias), mae_wind·mae_turb = 절댓값 평균
  드리프트 (드리프트 서비스, 기준 = champion 학습 구간, 비교 = 최근 7·14일 중 학습 기준일 이후 구간)
    ws = GFS 100m 풍속(모델 주 입력), resid = w − ws (예보 편향). 방법 ks(p값, 작을수록 드리프트)·wasserstein(정규화, 클수록)
확인: natural의 다시 계산한 예측·기준선·실측 = DB (모델·곡선·테이블 경로가 운영과 같음)
추가 (1차 결과를 보고, 2026-12-07)
  풍속 몫 이동 평균: 최근 7·14·21·28일 구간의 mean(P − C(w)). 실측 A를 쓰지 않아 터빈 정지에 흔들리지 않는다
  재학습 시험: 11/08·15·22·29에 그 시나리오 데이터로 재학습한 challenger vs 그날 champion
    plain = 월 학습과 같은 방법, recent = 최근 28일 행에 가중치 4. 7일 대결 규칙(8구간 다 있는 날, 4승 이상 승격)과 14일 NMAE
    (0.8.0, 8단계) 새 승격 규칙(windfc.trial: 개선폭 ≥ 0.5%p 그리고 순열 검정 p < 0.05)의 판단도 함께 출력
출력: OUT_DIR/daily.csv, 요약은 표준 출력
"""
import json
import os
import sys
import tempfile
import urllib.request
from pathlib import Path

import lightgbm as lgb
import numpy as np
import pandas as pd
from mlflow import MlflowClient

from windfc import baseline, db, merge, model, registry, serving, table
from windfc import trial as promotion  # 0.8.0 승격 규칙. 아래 trial() 함수와 이름이 겹치지 않게
from windfc.common import CAP_KW
from windfc.feed import SOURCES
from windfc.store import Store

OUT = Path(sys.argv[1])
MONITOR = os.environ["MONITOR_URL"].rstrip("/")
START, END = pd.Timestamp("2018-09-01"), pd.Timestamp("2019-01-01")
INJECT = pd.Timestamp("2018-11-01")
WIND_COLS = [f"gfs_{p}_{v}" for p in ("s", "e") for v in ("wind_speed_100m", "wind_speed_10m", "wind_gusts_10m")]
STOP = (pd.Timestamp("2018-10-20"), pd.Timestamp("2018-10-23"))
WINDOWS = (7, 14)
METHODS = ("ks", "wasserstein")
pct = lambda x: x / CAP_KW * 100  # noqa: E731


def full_table() -> pd.DataFrame:
    """source/ 원본 전체 → merge → table (prepare와 같은 경로, until 없이 전체)"""
    st, d = Store(), Path(tempfile.mkdtemp())
    paths = {}
    for name, (key, local) in SOURCES.items():
        paths[name] = d / local
        paths[name].parent.mkdir(parents=True, exist_ok=True)
        paths[name].write_bytes(st.get(key))
    merged, out = d / "archive/merged.csv", d / "archive/table_3h.csv"
    merge.main(paths["scada"], paths["era5"], paths["gfs"], merged)
    table.main(merged, paths["gfs"], out)
    return baseline.add_wind(table.read(out))


def db_frames():
    with db.connect() as conn:
        f = pd.DataFrame(conn.execute("SELECT target_time, model_version, pred_kw, base_kw FROM forecast "
                                      "WHERE role = 'champion' ORDER BY target_time").fetchall(),
                         columns=["t", "version", "db_pred", "db_base"])
        a = pd.DataFrame(conn.execute("SELECT target_time, actual_kw FROM actual").fetchall(), columns=["t", "db_actual"])
    for x in (f, a):
        x["t"] = x.t.dt.tz_convert("UTC").dt.tz_localize(None)
    return f, a


def turbine_curve(t: pd.DataFrame, until: pd.Timestamp):
    tr = t[model.trainable(t) & (t.date < until) & t.diag_wind.notna()]
    return baseline.curve_points(tr.diag_wind.to_numpy(), tr.target.to_numpy())


def predict(t: pd.DataFrame, sched: pd.DataFrame, versions: dict) -> pd.DataFrame:
    """대상 구간에 그날 champion의 P, B, C(w), 그 버전의 학습 기준일"""
    rows = t[(t.t >= START) & (t.t < END)].merge(sched[["t", "version"]], on="t", how="left")
    assert rows.version.notna().all(), "champion 예측이 없는 구간이 있습니다 (5단계 재생이 끝났는지 확인)"
    parts = []
    for v, g in rows.groupby("version"):
        booster, curve, until, tc = versions[int(v)]
        g = g.assign(P=model.predict_kw(booster, g).round(2), B=baseline.predict(curve, g).round(2),
                     C=np.interp(g.diag_wind, *tc), until=until)
        parts.append(g)
    return pd.concat(parts).sort_values("t").reset_index(drop=True)


def call_drift(ref: pd.DataFrame, cur: pd.DataFrame, method: str) -> dict:
    body = {"method": method, "columns": {c: {"reference": ref[c].tolist(), "current": cur[c].tolist()}
                                          for c in ("ws", "resid")}}
    req = urllib.request.Request(f"{MONITOR}/drift", data=json.dumps(body).encode(),
                                 headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=120) as r:
        return json.loads(r.read())


def daily(p: pd.DataFrame, refs: dict, drift: bool) -> pd.DataFrame:
    p = p.assign(day=p.t.dt.normalize(), resid=p.diag_wind - p.ws)
    v = p[p.valid]
    d = v.groupby("day").apply(lambda g: pd.Series({
        "version": int(g.version.iloc[0]), "n_valid": len(g), "n_abn": int(g.abnormal.sum()),
        "nmae_model": pct((g.P - g.target).abs().mean()), "nmae_base": pct((g.B - g.target).abs().mean()),
        "bias": pct((g.P - g.target).mean()), "wind_part": pct((g.P - g.C).mean()), "turb_part": pct((g.C - g.target).mean()),
        "mae_wind": pct((g.P - g.C).abs().mean()), "mae_turb": pct((g.C - g.target).abs().mean()),
        "ws": g.ws.mean(), "w": g.diag_wind.mean()}), include_groups=False)
    days = pd.date_range(START, END - pd.Timedelta(days=1))
    d = d.reindex(days)
    d.index.name = "day"
    err = v.assign(em=(v.P - v.target).abs(), eb=(v.B - v.target).abs()).set_index("t")[["em", "eb"]]
    for day in days:
        e = err[(err.index >= day - pd.Timedelta(days=6)) & (err.index < day + pd.Timedelta(days=1))]
        d.loc[day, "gap7"] = pct(e.em.mean() - e.eb.mean())
    # 드리프트: 그날까지 k일 중 champion 학습 기준일 이후 구간 (기준과 겹치지 않게). 절반 미만이면 계산 안 함
    obs = p[p.ws.notna() & p.diag_wind.notna()]
    for day in days if drift else []:
        version = int(p.loc[p.day == day, "version"].iloc[0])
        until, ref = refs[version]
        for k in WINDOWS:
            lo = max(day - pd.Timedelta(days=k - 1), until)
            cur = obs[(obs.t >= lo) & (obs.t < day + pd.Timedelta(days=1))]
            if len(cur) < k * 8 / 2:
                continue
            for m in METHODS:
                r = call_drift(ref, cur, m)
                for c in ("ws", "resid"):
                    d.loc[day, f"{m}_{c}_{k}"] = r[c]["score"]
    return d


# 1. 데이터, 모델
t = full_table()
sched, act = db_frames()
client = MlflowClient()
versions, refs = {}, {}
for v in sorted(sched.version.unique()):
    until = pd.Timestamp(client.get_model_version(registry.NAME, str(v)).tags["until"])
    booster, curve = serving.load_version(int(v))
    versions[int(v)] = (booster, curve, until, turbine_curve(t, until))
    tr = t[model.trainable(t) & (t.date < until) & t.ws.notna() & t.diag_wind.notna()]
    refs[int(v)] = (until, tr.assign(resid=tr.diag_wind - tr.ws)[["ws", "resid"]])
    print(f"v{v}: until {until:%Y-%m-%d}, 기준(학습 정상 구간) {len(tr)}행")

# 2. natural 재계산 = DB
nat = predict(t, sched, versions)
chk = nat.merge(sched, on="t").merge(act, on="t", how="left")
dp = (chk.P - chk.db_pred).abs().max()
db_ = (chk.B - chk.db_base).abs().max()
da = (chk.target - chk.db_actual).abs().max()
ok = dp < 1e-6 and db_ < 1e-6 and da < 1e-6 and chk.target.isna().eq(chk.db_actual.isna()).all()
print(f"{'OK' if ok else 'DIFF'}  natural 재계산 = DB: 예측 최대 차 {dp:.3g}, 기준선 {db_:.3g}, 실측 {da:.3g} ({len(chk)}구간)")
if not ok:
    sys.exit(1)

# 3. 시나리오
wind = t.copy()
m = wind.date >= INJECT
wind.loc[m, WIND_COLS] = (wind.loc[m, WIND_COLS] * 0.8).round(4)
wind = baseline.add_wind(wind.drop(columns=["ws", "sector"]))
stop = t.copy()
m = (stop.t >= STOP[0]) & (stop.t < STOP[1])
stop.loc[m & stop.valid, "target"] = 0.0
stop.loc[m, "abnormal"] = True

frames, preds = [], {}
for name, tt in (("natural", t), ("wind08", wind), ("stop", stop)):
    p = nat if name == "natural" else predict(tt, sched, versions)
    preds[name] = (tt, p)
    d = daily(p, refs, drift=name != "stop").assign(scenario=name)  # stop은 풍속이 natural과 같아 드리프트 값도 같다
    frames.append(d.reset_index())
    print(f"{name}: {len(d)}일 계산")
out = pd.concat(frames, ignore_index=True)
OUT.mkdir(parents=True, exist_ok=True)
out.to_csv(OUT / "daily.csv", index=False, float_format="%.4f")
print(f"저장 → {OUT / 'daily.csv'}")

# 4. 요약
pd.set_option("display.width", 250, "display.max_columns", 40)
cols = ["nmae_model", "nmae_base", "bias", "wind_part", "turb_part", "mae_wind", "mae_turb", "n_abn"]
print("\n== 월별 평균 (n_abn은 합) ==")
mon = out.assign(month=pd.to_datetime(out.day).dt.month)
print(mon.groupby(["scenario", "month"]).agg({**{c: "mean" for c in cols[:-1]}, "n_abn": "sum"}).round(2).to_string())

print("\n== 비정상 구간이 있는 날 (natural, stop) ==")
ab = out[(out.scenario != "wind08") & (out.n_abn > 0)]
print(ab[["scenario", "day", "n_valid", "n_abn", "nmae_model", "nmae_base", "wind_part", "turb_part"]]
      .to_string(index=False, float_format="%.2f"))

print("\n== 지표별 분리도: natural 전 기간 최악값 vs wind08 11/01 이후 그 값을 처음 넘는 날 ==")
nat_d, w_d = out[out.scenario == "natural"].set_index("day"), out[out.scenario == "wind08"].set_index("day")
after = w_d[pd.to_datetime(w_d.index) >= INJECT]
sig = ["gap7"] + [f"{m}_{c}_{k}" for m in METHODS for c in ("ws", "resid") for k in WINDOWS]
for s in sig:
    low = s.startswith("ks")  # p값: 작을수록 드리프트
    worst = nat_d[s].min() if low else nat_d[s].max()
    beyond = after[s] < worst if low else after[s] > worst
    first = after.index[beyond.fillna(False)].min() if beyond.any() else "없음"
    wday = nat_d[s].idxmin() if low else nat_d[s].idxmax()
    print(f"{s:16s} natural 최악 {worst:.4g} ({wday:%m-%d})  wind08 11/01 이후 범위 {after[s].min():.4g}~{after[s].max():.4g}  "
          f"처음 넘는 날 {first if isinstance(first, str) else f'{first:%m-%d}'}  넘는 날 {int(beyond.sum())}/{len(after)}")

print("\n== 주별 (일요일 기준 7일 평균) natural / wind08 ==")
wk = out[out.scenario != "stop"].assign(week=pd.to_datetime(out.day).dt.to_period("W"))
show = ["nmae_model", "nmae_base", "gap7", "wind_part", "turb_part", "ks_ws_7", "ks_resid_7", "wasserstein_ws_7", "wasserstein_resid_7"]
print(wk.groupby(["week", "scenario"])[show].mean().round(3).unstack("scenario").to_string())

# 5. 풍속 몫 이동 평균 (1차 결과: 7일 창은 자연 변동과 구분되지 않음 → 긴 창)
print("\n== 풍속 몫 이동 평균 |mean(P − C(w))| %: natural 최악 vs wind08 11/01 이후 처음 넘는 날 ==")
days = pd.date_range(START, END - pd.Timedelta(days=1))


def roll_bias(p: pd.DataFrame, k: int) -> pd.Series:
    b = p[p.P.notna() & p.C.notna()]
    g = (b.P - b.C).groupby(b.t.dt.normalize())
    s_, n_ = g.sum().reindex(days, fill_value=0), g.count().reindex(days, fill_value=0)
    rs, rn = s_.rolling(k, min_periods=1).sum(), n_.rolling(k, min_periods=1).sum()
    return pct(rs / rn).where(rn >= k * 8 / 2)


roll = {}
for k in (7, 14, 21, 28):
    nb, wb = roll_bias(preds["natural"][1], k), roll_bias(preds["wind08"][1], k)
    roll[k] = (nb, wb)
    worst, wday = nb.abs().max(), nb.abs().idxmax()
    aft = wb[wb.index >= INJECT].abs()
    beyond = aft > worst
    first = f"{aft.index[beyond].min():%m-%d}" if beyond.any() else "없음"
    print(f"{k:2d}일 natural 최악 {worst:.2f} ({wday:%m-%d}, 부호 {np.sign(nb[wday]):+.0f})  wind08 11/01 이후 {aft.min():.2f}~{aft.max():.2f}  "
          f"처음 넘는 날 {first}  넘는 날 {int(beyond.sum())}/{len(aft)}")
print("\n날짜별 (금요일마다) 풍속 몫 이동 평균 %")
snap = pd.DataFrame({f"{s}_{k}": roll[k][i] for k in roll for i, s in enumerate(("nat", "w08"))})
print(snap[snap.index.day_of_week == 4].round(2).to_string())

# 6. 재학습 시험
print("\n== 재학습 시험: 그날 재학습한 challenger vs champion (7일 대결 규칙, 14일 NMAE %) ==")


def train(tt: pd.DataFrame, until: pd.Timestamp, recent: bool) -> lgb.Booster:
    tr = tt[model.trainable(tt) & (tt.date < until)]
    w = np.where(tr.date >= until - pd.Timedelta(days=28), 4.0, 1.0) if recent else None
    ds = lgb.Dataset(tr[model.feature_cols(tt)], label=tr.target / CAP_KW, weight=w)
    return lgb.train(model.PARAMS, ds, num_boost_round=model.N_ROUNDS)


def trial(p: pd.DataFrame, chal: np.ndarray, start: pd.Timestamp) -> str:
    x = p.assign(Q=chal, day=p.t.dt.normalize())
    x = x[x.day >= start]
    wins = counted = 0
    diffs = []  # 일별 champion NMAE − challenger NMAE (%p)
    for day, g in x.groupby("day"):
        if counted == 7:
            break
        if g.valid.sum() < 8:
            continue
        counted += 1
        wins += (g.Q - g.target).abs().mean() < (g.P - g.target).abs().mean()
        diffs.append(pct((g.P - g.target).abs().mean()) - pct((g.Q - g.target).abs().mean()))
    v = x[(x.day < start + pd.Timedelta(days=14)) & x.valid]
    res = "승격" if counted == 7 and wins >= 4 else ("탈락" if counted == 7 else f"{counted}일만 셈")
    new = "-"
    if counted == 7:
        gain, p, prom = promotion.decide(diffs)
        new = f"{gain:+5.2f}%p p={p:.3f} {'승격' if prom else '탈락'}"
    return (f"{wins}/{counted}승 {res:6s}  새 규칙 {new}  14일 NMAE champion {pct((v.P - v.target).abs().mean()):5.2f} "
            f"challenger {pct((v.Q - v.target).abs().mean()):5.2f}")


for name in ("natural", "wind08"):
    tt, p = preds[name]
    for r in ("2018-11-08", "2018-11-15", "2018-11-22", "2018-11-29"):
        R = pd.Timestamp(r)
        for recent in (False, True):
            b = train(tt, R, recent)
            print(f"{name:8s} {r} {'recent' if recent else 'plain ':6s} {trial(p, model.predict_kw(b, p).round(2), R)}")
