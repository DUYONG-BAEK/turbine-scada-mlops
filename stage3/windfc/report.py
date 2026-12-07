"""7단계: 일별 오차 원인 분해 리포트, 재학습 신호, 사람 판단 대기 (계획서 5장 "7단계 설계 결정").

틱 X에 X일 실측을 적재하고 대결을 채점한 뒤(serving.daily) X일 리포트를 만든다. X일 champion 예측이 없으면(운영 전) 만들지 않는다.
- 기호: P = champion 예측, A = 실측, C(w) = champion 학습 정상 구간의 "터빈 풍속 → 출력" 0.5 m/s 중앙값 곡선, w = 터빈 실측 풍속
- 오차 분해 (실측이 있는 구간): P − A = (P − C(w)) 풍속 예측 몫 + (C(w) − A) 터빈 몫. 절댓값 평균이 큰 쪽이 그날의 원인
- 재학습 신호: 최근 28일 구간의 풍속 몫 평균 mean(P − C(w)) (설비용량 대비 %). 실측 출력을 쓰지 않아 터빈 정지에 흔들리지 않는다
  절댓값이 12%p 이상이면 판단 대기를 기록한다. 판단한 날로부터 28일 안에는 다시 기록하지 않는다
  기준값은 2018년 실제 데이터 분석으로 정했다 (stage7/analyze.sh: 자연 재생 최악 10.15%p, GFS ×0.8 주입은 11/08 무렵 넘음)
- 참고 정보: 드리프트 서비스(MONITOR_URL, Evidently)의 최근 14일 resid(= w − GFS 풍속) 정규화 Wasserstein. 트리거가 아니다.
  서비스에 닿지 않으면 비워 두고 계속한다
- 판단 대기 중에는 tick이 새 날을 적재하지 않는다 (serving.tick). 사람이 windfc_decision DAG에서 고르면 decide가 기록한다
"""
import json
import os
import urllib.request

import numpy as np
import pandas as pd

from . import baseline, model, registry, table
from .common import CAP_KW
from .store import Store

SIGNAL_DAYS = 28       # 재학습 신호 창 (일)
SIGNAL_PCT = 12.0      # 재학습 신호 기준 (%p, 절댓값)
SUPPRESS_DAYS = 28     # 판단한 날부터 이 기간 안에는 다시 판단 대기를 만들지 않음
MIN_BLOCKS = SIGNAL_DAYS * 8 // 2  # 창 안 풍속 몫 구간이 이보다 적으면 신호 없음
DRIFT_DAYS = 14        # 참고 드리프트 창 (일)

_until: dict[int, pd.Timestamp] = {}
_train: dict[pd.Timestamp, pd.DataFrame] = {}


def until_of(version: int) -> pd.Timestamp:
    if version not in _until:
        from mlflow import MlflowClient
        _until[version] = pd.Timestamp(MlflowClient().get_model_version(registry.NAME, str(version)).tags["until"])
    return _until[version]


def train_rows(until: pd.Timestamp) -> pd.DataFrame:
    """그 버전의 학습 정상 구간 (train/<until>/table_3h.csv, 학습과 같은 행), 터빈 풍속이 있는 행"""
    if until not in _train:
        import io
        t = table.read(io.BytesIO(Store().get(f"train/{until:%Y-%m-%d}/table_3h.csv")))
        t = baseline.add_wind(t)
        _train[until] = t[model.trainable(t) & (t.date < until) & t.diag_wind.notna()]
    return _train[until]


def turbine_curve(until: pd.Timestamp):
    tr = train_rows(until)
    return baseline.curve_points(tr.diag_wind.to_numpy(), tr.target.to_numpy())


def _q(conn, sql, args=()):
    cur = conn.execute(sql, args)
    return pd.DataFrame(cur.fetchall(), columns=[d.name for d in cur.description])


def _utc(day: pd.Timestamp):
    return day.tz_localize("UTC")


def resid_drift(conn, day: pd.Timestamp, until: pd.Timestamp) -> float | None:
    """참고: 최근 14일(학습 기준일 이후) resid 분포 vs 학습 정상 구간. 서비스가 없거나 표본이 부족하면 None"""
    url = os.environ.get("MONITOR_URL")
    if not url:
        return None
    lo = max(day - pd.Timedelta(days=DRIFT_DAYS - 1), until)
    cur = _q(conn, "SELECT a.wind_ms - f.gfs_ws AS resid FROM actual a JOIN forecast f USING (target_time) "
                   "WHERE f.role = 'champion' AND a.target_time >= %s AND a.target_time < %s "
                   "AND a.wind_ms IS NOT NULL AND f.gfs_ws IS NOT NULL",
             (_utc(lo), _utc(day + pd.Timedelta(days=1))))
    if len(cur) < DRIFT_DAYS * 8 / 2:
        return None
    tr = train_rows(until)
    ref = (tr.diag_wind - tr.ws).dropna()
    body = {"method": "wasserstein", "columns": {"resid": {"reference": ref.tolist(), "current": cur.resid.astype(float).tolist()}}}
    try:
        req = urllib.request.Request(f"{url.rstrip('/')}/drift", data=json.dumps(body).encode(),
                                     headers={"Content-Type": "application/json"})
        with urllib.request.urlopen(req, timeout=60) as r:
            return float(json.loads(r.read())["resid"]["score"])
    except Exception as e:  # 참고 정보: 파이프라인을 멈추지 않는다
        print(f"참고 드리프트 계산 안 함 ({type(e).__name__}: {e})")
        return None


def day_report(conn, day: pd.Timestamp) -> dict | None:
    """X일 리포트를 계산해 daily_report에 쓴다. champion 예측이 없으면 None"""
    lo, hi = _utc(day), _utc(day + pd.Timedelta(days=1))
    f = _q(conn, "SELECT target_time, model_version, pred_kw, base_kw FROM forecast "
                 "WHERE role = 'champion' AND target_time >= %s AND target_time < %s ORDER BY target_time", (lo, hi))
    if f.empty:
        return None
    a = _q(conn, "SELECT target_time, actual_kw, valid, abnormal, wind_ms FROM actual "
                 "WHERE target_time >= %s AND target_time < %s", (lo, hi))
    x = f.merge(a, on="target_time", how="left")
    version = int(x.model_version.iloc[0])
    until = until_of(version)
    for c in ("pred_kw", "base_kw", "actual_kw", "wind_ms"):
        x[c] = pd.to_numeric(x[c], errors="coerce").astype(float)
    x["C"] = np.interp(x.wind_ms, *turbine_curve(until))  # 풍속이 없으면 NaN
    x.loc[x.wind_ms.isna(), "C"] = np.nan
    v = x[x.valid.eq(True)]
    pct = lambda s: None if s.isna().all() else float(s.mean() / CAP_KW * 100)  # noqa: E731
    wp, tp = v.pred_kw - v.C, v.C - v.actual_kw
    r = {"day": day.date(), "model_version": version, "n_valid": len(v), "n_abn": int(v.abnormal.eq(True).sum()),
         "nmae_model": pct((v.pred_kw - v.actual_kw).abs()), "nmae_base": pct((v.base_kw - v.actual_kw).abs()),
         "wind_part": pct(wp), "turb_part": pct(tp), "mae_wind": pct(wp.abs()), "mae_turb": pct(tp.abs())}
    r["cause"] = None if r["mae_wind"] is None or r["mae_turb"] is None else (
        "터빈" if r["mae_turb"] > r["mae_wind"] else "풍속 예측")
    w = (x.pred_kw - x.C).dropna()  # 신호: 실측 출력이 없어도 풍속이 있으면 센다
    r["wind_sum"], r["wind_n"] = float(w.sum()), len(w)
    s, n = conn.execute("SELECT coalesce(sum(wind_sum), 0), coalesce(sum(wind_n), 0) FROM daily_report "
                        "WHERE day > %s AND day < %s",
                        ((day - pd.Timedelta(days=SIGNAL_DAYS)).date(), day.date())).fetchone()
    s, n = float(s) + r["wind_sum"], int(n) + r["wind_n"]
    r["signal"] = s / n / CAP_KW * 100 if n >= MIN_BLOCKS else None
    r["resid_drift"] = resid_drift(conn, day, until)
    cols = list(r)
    conn.execute(f"INSERT INTO daily_report ({', '.join(cols)}) VALUES ({', '.join(['%s'] * len(cols))}) "
                 f"ON CONFLICT (day) DO UPDATE SET " + ", ".join(f"{c} = EXCLUDED.{c}" for c in cols if c != "day"),
                 [r[c] for c in cols])
    fmt = lambda v: "-" if v is None else f"{v:.2f}"  # noqa: E731
    print(f"리포트 {day:%Y-%m-%d} v{version}: NMAE {fmt(r['nmae_model'])}% (기준선 {fmt(r['nmae_base'])}), "
          f"풍속 몫 {fmt(r['wind_part'])} / 터빈 몫 {fmt(r['turb_part'])} → {r['cause'] or '-'} (비정상 {r['n_abn']}구간) | "
          f"28일 신호 {fmt(r['signal'])}%p, 참고 resid 드리프트 {fmt(r['resid_drift'])}")
    return r


def check_rule(conn, day: pd.Timestamp, r: dict | None) -> bool:
    """신호가 기준을 넘고 최근 판단이 없으면 판단 대기를 기록한다. 기록했으면 True"""
    if r is None or r["signal"] is None or abs(r["signal"]) < SIGNAL_PCT:
        return False
    last = conn.execute("SELECT max(day) FROM decision").fetchone()[0]
    if last is not None and (day.date() - last).days < SUPPRESS_DAYS:
        print(f"신호 {r['signal']:.2f}%p ≥ {SIGNAL_PCT:g}이지만 {last} 판단 뒤 {SUPPRESS_DAYS}일 안이라 다시 묻지 않음")
        return False
    conn.execute("INSERT INTO decision (day, signal, resid_drift, status) VALUES (%s, %s, %s, 'pending')",
                 (day.date(), r["signal"], r["resid_drift"]))
    print(f"판단 대기 {day:%Y-%m-%d}: 28일 풍속 몫 {r['signal']:.2f}%p (기준 {SIGNAL_PCT:g}) → 다음 날을 적재하지 않고 멈춤")
    return True


def pending(conn) -> tuple | None:
    """(day, signal, resid_drift) 판단 대기. 없으면 None"""
    return conn.execute("SELECT day, signal, resid_drift FROM decision WHERE status = 'pending'").fetchone()


def pending_now() -> tuple | None:
    from . import db
    with db.connect() as conn:
        return pending(conn)


def status(result) -> None:
    """판단 대기를 JSON으로 (windfc_decision DAG의 XCom). 없으면 실패"""
    from . import db
    with db.connect() as conn:
        p = pending(conn)
    if p is None:
        raise RuntimeError("판단 대기가 없습니다")
    day = pd.Timestamp(p[0])
    out = {"day": f"{day:%Y-%m-%d}", "until": f"{day + pd.Timedelta(days=1):%Y-%m-%d}", "signal": p[1], "resid_drift": p[2]}
    print(f"판단 대기: {out}")
    result.parent.mkdir(parents=True, exist_ok=True)
    result.write_text(json.dumps(out))


def decide(choice: str) -> None:
    """사람의 선택을 기록하고 판단 대기를 끝낸다. retrain이면 재학습(학습 기준일 = 대기일 다음 날)이 이미 등록돼 있어야 한다"""
    from . import db
    with db.connect() as conn:
        p = pending(conn)
        if p is None:
            raise RuntimeError("판단 대기가 없습니다")
        day = pd.Timestamp(p[0])
        version = registry.version_by_until(f"{day + pd.Timedelta(days=1):%Y-%m-%d}") if choice == "retrain" else None
        conn.execute("UPDATE decision SET status = %s, decided_at = now(), retrain_version = %s WHERE day = %s",
                     (choice, version, day.date()))
    print(f"판단 {day:%Y-%m-%d}: {choice}" + (f" (재학습 v{version}, 7일 대결)" if version else "") + " → 파이프라인 재개")
