"""5단계 운영: 실측 적재, 7일 대결 채점·승격, 다음 날 예측 (계획서 5장 "5단계 설계 결정").

틱 X(X일이 끝난 시점)의 파이프라인 순서
  ingest(X) → daily(X: 실측, 대결 채점·승격) → 월말이면 학습·등록(open_trial) → forecast(X+1)
- 채점이 학습보다 먼저: 월말 X일은 지난 대결에 속한다. 진행 중 대결이 7일을 못 채우고 다음 달 모델이 나오면 superseded
- 예측이 마지막: 7일째 틱에 승격하면 바로 다음 날 예측부터 새 champion
- 판단은 그 틱까지 DB에 들어온 값으로만 한다. 채점은 DB에 저장된 예측·실측을 읽어 계산하므로 기록으로 다시 계산할 수 있다

7일 대결
- 새 challenger는 등록 다음 날(= 학습 기준일)부터 champion과 함께 매일 예측한다
- 하루가 끝나면 그날 NMAE(8구간, 비정상 포함)를 양쪽 기록한다. 작은 쪽이 그날 승자(같으면 champion, 기록용)
- 8구간 모두 실측이 있는 날만 센다. 센 날이 7일이 되면 판단한다
- (0.8.0) 승격 = 7일 개선폭(champion − challenger NMAE 평균) ≥ 0.5%p 그리고 일별 차이 순열 검정 p < 0.05 (windfc.trial).
  0.7.0까지는 7일 중 4승 이상이었다 (계획서 5장 "8단계 설계 결정")
- 진 challenger는 그 달 비교 예측을 멈춘다. 다음 달 모델이 그때의 champion과 다시 붙는다
"""
import io
import json
import tempfile
import time
from pathlib import Path

import numpy as np
import pandas as pd

from . import baseline, db, ingest, merge, model, registry, table, trial
from .common import CAP_KW
from .ingest import SCADA_STEPS, STATE
from .store import Store

TRIAL_DAYS = 7  # 센 날 수
BLOCKS = 8


def csv_roundtrip(df: pd.DataFrame, **read_kw) -> pd.DataFrame:
    buf = io.StringIO()
    df.to_csv(buf)
    buf.seek(0)
    return pd.read_csv(buf, **read_kw)


def actual_blocks(scada: bytes | None, day: pd.Timestamp) -> pd.DataFrame:
    """그날 SCADA 하루치(없으면 None) → 8구간 실측 (target_time, actual_kw, n_obs, valid, abnormal).

    학습 테이블과 같은 값이 되도록 같은 경로를 밟는다: merge처럼 10분 격자·비정상 판정·소수 넷째 자리 CSV →
    table.scada_blocks → 테이블처럼 소수 넷째 자리 CSV. 대결 채점이 학습·평가와 같은 실측을 쓰게 한다

    격자에 다음 날 00:00 빈 칸을 하나 붙였다가 그 구간을 버린다. pandas groupby mean은 열에 NaN이 하나라도 있으면
    다른 계산 경로를 타고, 두 경로는 끝자리가 다를 수 있다(소수 넷째 자리 반올림이 갈림). 학습 테이블의 입력(누적 병합)에는
    SCADA 공백이 있어 항상 NaN 경로다. 하루치가 빠짐없이 온 날도 같은 경로를 타게 한다
    """
    idx = pd.date_range(day, periods=SCADA_STEPS + 1, freq=merge.FREQ, name="ts_utc")  # +1: 다음 날 00:00 (빈 칸)
    m = pd.DataFrame(index=idx, columns=["power", "wind", "abnormal"], dtype=float)
    if scada:
        df = merge.load_scada(io.BytesIO(scada))
        df["abnormal"] = merge.abnormal_flag(df)
        g = df.drop_duplicates("ts").set_index("ts")
        g.index = g.index - pd.Timedelta(hours=merge.SCADA_UTC_OFFSET_H)
        m = g[["power", "wind", "abnormal"]].reindex(idx)
    m["abnormal"] = m["abnormal"].astype("boolean")  # 빠진 시점은 <NA> (병합 CSV와 같음)
    m["era5_wind_speed_100m"] = np.nan                # scada_blocks가 읽는 진단 컬럼. 실측 테이블에는 쓰지 않음
    m = table.round_floats(m)
    buf = io.StringIO()
    m.to_csv(buf)
    buf.seek(0)
    b = table.scada_blocks(buf)
    b = table.round_floats(b[b.index < day + pd.Timedelta(days=1)])  # 붙인 빈 칸의 구간을 버림
    b = csv_roundtrip(b, parse_dates=["t"])
    return pd.DataFrame({"target_time": b.t, "actual_kw": b.target, "n_obs": b.n_obs,
                         "valid": b.valid, "abnormal": b.abnormal, "wind_ms": b.diag_wind})  # wind_ms: 7단계 진단 (0.7.0)


def write_actual(conn, a: pd.DataFrame) -> None:
    num = lambda v: None if pd.isna(v) else float(v)  # noqa: E731
    rows = [(r.target_time.tz_localize("UTC"), num(r.actual_kw), int(r.n_obs), bool(r.valid), bool(r.abnormal), num(r.wind_ms))
            for r in a.itertuples()]
    conn.cursor().executemany(
        """INSERT INTO actual (target_time, actual_kw, n_obs, valid, abnormal, wind_ms) VALUES (%s, %s, %s, %s, %s, %s)
           ON CONFLICT (target_time) DO UPDATE SET actual_kw = EXCLUDED.actual_kw, n_obs = EXCLUDED.n_obs,
             valid = EXCLUDED.valid, abnormal = EXCLUDED.abnormal, wind_ms = EXCLUDED.wind_ms""", rows)


def open_trial_row(conn) -> tuple | None:
    """진행 중인 대결 (challenger_version, champion_version, start_day)"""
    return conn.execute("SELECT challenger_version, champion_version, start_day FROM trial WHERE result IS NULL").fetchone()


def tag_trial(version: int, **tags) -> None:
    from mlflow import MlflowClient
    client = MlflowClient()
    for k, v in tags.items():
        client.set_model_version_tag(registry.NAME, str(version), f"trial_{k}", str(v))


def score_day(conn, day: pd.Timestamp) -> None:
    """진행 중인 대결이 있으면 day를 채점하고, 센 날이 7일이 되면 승격·탈락을 정한다"""
    tr = open_trial_row(conn)
    if tr is None or day.date() < tr[2]:
        return
    ch_v, cp_v, _ = tr  # cp_v: 대결을 시작할 때의 champion
    lo, hi = day.tz_localize("UTC"), (day + pd.Timedelta(days=1)).tz_localize("UTC")
    act = conn.execute("SELECT target_time, actual_kw FROM actual WHERE target_time >= %s AND target_time < %s AND valid",
                       (lo, hi)).fetchall()
    counted = len(act) == BLOCKS
    nmae = {}
    if counted:
        a = dict(act)
        for role, v in [("champion", cp_v), ("challenger", ch_v)]:
            f = conn.execute("SELECT target_time, pred_kw, model_version FROM forecast "
                             "WHERE role = %s AND target_time >= %s AND target_time < %s ORDER BY target_time",
                             (role, lo, hi)).fetchall()  # 순서 고정: 합의 끝자리가 순서에 따라 달라질 수 있음
            # champion 버전은 확인하지 않는다: 대결 중에 사람이 롤백할 수 있다 (그날의 champion 예측과 비교)
            if len(f) != BLOCKS or (role == "challenger" and {r[2] for r in f} != {v}):
                raise RuntimeError(f"{day:%Y-%m-%d} {role} 예측이 8구간이 아니거나 v{v}가 아닙니다: {[(str(r[0]), r[2]) for r in f]}")
            nmae[role] = float(np.mean([abs(p - a[t]) for t, p, _ in f]) / CAP_KW * 100)
    winner = None if not counted else ("challenger" if nmae["challenger"] < nmae["champion"] else "champion")
    conn.execute("""INSERT INTO trial_day VALUES (%s, %s, %s, %s, %s, %s)
                    ON CONFLICT (challenger_version, day) DO UPDATE SET counted = EXCLUDED.counted,
                      champion_nmae = EXCLUDED.champion_nmae, challenger_nmae = EXCLUDED.challenger_nmae,
                      winner = EXCLUDED.winner""",
                 (ch_v, day.date(), counted, nmae.get("champion"), nmae.get("challenger"), winner))
    n, wins = conn.execute("SELECT count(*) FILTER (WHERE counted), count(*) FILTER (WHERE winner = 'challenger') "
                           "FROM trial_day WHERE challenger_version = %s", (ch_v,)).fetchone()
    conn.execute("UPDATE trial SET counted_days = %s, wins = %s WHERE challenger_version = %s", (n, wins, ch_v))
    msg = f"채점 {day:%Y-%m-%d} v{ch_v} vs v{cp_v}: " + (
        f"NMAE challenger {nmae['challenger']:.2f} / champion {nmae['champion']:.2f} → {winner}" if counted
        else f"세지 않음 (실측 있는 구간 {len(act)}/8)") + f" | {wins}승 / {n}일"
    print(msg)
    if n < TRIAL_DAYS:
        return
    rows = conn.execute("SELECT day, champion_nmae, challenger_nmae FROM trial_day WHERE challenger_version = %s AND counted "
                        "ORDER BY day", (ch_v,)).fetchall()
    days = [r[0] for r in rows]
    gain, p, promoted = trial.decide([cp - ch for _, cp, ch in rows])  # 일별 차이 (양수 = challenger가 나음)
    result = "promoted" if promoted else "rejected"
    conn.execute("UPDATE trial SET result = %s, decided_tick = %s, nmae_gain = %s, p_value = %s WHERE challenger_version = %s",
                 (result, day.date(), gain, p, ch_v))
    # MLflow도 같은 트랜잭션 안에서: 여기서 실패하면 DB가 되돌려지고, 다시 실행하면 같은 판단을 다시 한다
    tag_trial(ch_v, result=result, wins=wins, nmae_gain=f"{gain:.4f}", p_value=f"{p:.4f}",
              days=",".join(f"{d}" for d in days), decided_tick=f"{day:%Y-%m-%d}", champion_version=cp_v)
    rule = f"개선 {gain:+.2f}%p (≥ {trial.MIN_GAIN}), p {p:.4f} (< {trial.ALPHA}), {wins}승/{TRIAL_DAYS}일"
    if result == "promoted":
        registry.set_champion(ch_v, f"7일 대결 {rule}, 판단 틱 {day:%Y-%m-%d}")
    print(f"대결 결과 v{ch_v}: {result} ({rule}, 센 날 {days[0]} ~ {days[-1]})")


def daily(days: list[str]) -> bool:
    """적재한 날마다(날짜 순서) 실측 8구간을 쓰고 대결을 채점한 뒤 일별 리포트·재학습 신호를 본다 (0.7.0).
    판단 대기를 기록했으면 True (그 뒤 날은 처리하지 않는다. 운영 중에는 하루씩 오므로 남는 날이 없다)"""
    from . import report
    st = Store()
    for d in days:
        day = pd.Timestamp(d)
        with db.connect() as conn:
            a = actual_blocks(st.get(f"raw/scada/{d}.csv"), day)
            write_actual(conn, a)
            print(f"실측 {d}: valid {int(a.valid.sum())}/8구간")
            score_day(conn, day)
            if report.check_rule(conn, day, report.day_report(conn, day)):
                return True
    return False


def open_trial(version: int, until: str) -> None:
    """새 challenger 등록 직후: champion이 있으면 대결을 시작한다. 7일을 못 채운 대결은 superseded"""
    champ = registry.champion_version()
    if champ is None or champ == version:
        print(f"대결 없음: champion {champ}")
        return
    u = pd.Timestamp(until)
    with db.connect() as conn:
        old = open_trial_row(conn)
        if old is not None:
            conn.execute("UPDATE trial SET result = 'superseded', decided_tick = %s WHERE challenger_version = %s",
                         ((u - pd.Timedelta(days=1)).date(), old[0]))
            tag_trial(old[0], result="superseded", decided_tick=f"{u - pd.Timedelta(days=1):%Y-%m-%d}")
            print(f"대결 v{old[0]}: superseded (7일을 채우기 전에 v{version} 등록)")
        conn.execute("INSERT INTO trial (challenger_version, champion_version, start_day) VALUES (%s, %s, %s) "
                     "ON CONFLICT (challenger_version) DO NOTHING", (version, champ, u.date()))
    print(f"대결 시작: v{version}(challenger) vs v{champ}(champion), 첫날 {until}")


def load_version(version: int):
    """(LightGBM Booster, 기준선 곡선 또는 None). 곡선은 같은 run의 baseline/ 아티팩트"""
    import mlflow.lightgbm
    from mlflow import MlflowClient
    from mlflow.artifacts import download_artifacts

    booster = mlflow.lightgbm.load_model(f"models:/{registry.NAME}/{version}")
    run_id = MlflowClient().get_model_version(registry.NAME, str(version)).run_id
    with tempfile.TemporaryDirectory() as tmp:
        try:
            d = Path(download_artifacts(run_id=run_id, artifact_path=registry.CURVE_DIR, dst_path=tmp))
        except Exception:  # 0.4.0 이전에 등록한 버전에는 곡선이 없다
            return booster, None
        files = sorted(d.glob("*.json"))
        return booster, (baseline.load(files[0]) if files else None)


def day_rows(gfs: bytes, target: pd.Timestamp) -> pd.DataFrame:
    """GFS 회차 CSV(하루치) → 대상일 8구간 예측 입력 (배치 forecast와 API가 같이 쓴다, 0.6.0)"""
    rows = table.from_gfs(io.BytesIO(gfs))
    return baseline.add_wind(rows[rows.date == target])


def predict_day(rows: pd.DataFrame, booster, curve) -> tuple:
    """(LightGBM 예측, 기준선 예측) kW, 소수 둘째 자리. 곡선이 없으면 기준선은 None"""
    pred = model.predict_kw(booster, rows).round(2)
    base = baseline.predict(curve, rows).round(2) if curve else [None] * len(rows)
    return pred, base


def forecast() -> None:
    """마지막 적재일 X의 GFS 회차로 X+1일 8구간을 예측해 DB에 쓴다. champion이 없으면(운영 전) 하지 않는다"""
    st = Store()
    last = json.loads(st.get(STATE) or b"{}").get("last_date")
    champ = registry.champion_version()
    if last is None or champ is None:
        print(f"예측 안 함: 마지막 적재일 {last}, champion {champ}")
        return
    tick = pd.Timestamp(last)
    target = tick + pd.Timedelta(days=1)
    gfs = st.get(f"raw/gfs/{last}.csv")
    if gfs is None:
        print(f"예측 안 함: 틱 {last}의 GFS 회차가 없습니다 (데이터 끝)")
        return
    rows = day_rows(gfs, target)
    ws = [None if pd.isna(w) else float(w) for w in rows.ws]  # 입력 GFS 100m 풍속 (7단계 참고 드리프트, 0.7.0)
    with db.connect() as conn:
        roles = [("champion", champ)]
        tr = open_trial_row(conn)
        if tr is not None and tr[2] <= target.date():
            roles.append(("challenger", tr[0]))
        for role, v in roles:
            pred, base = predict_day(rows, *load_version(v))
            conn.cursor().executemany(
                """INSERT INTO forecast (target_time, role, model_version, pred_kw, base_kw, gfs_init_time, tick, gfs_ws)
                   VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                   ON CONFLICT (target_time, role) DO UPDATE SET model_version = EXCLUDED.model_version,
                     pred_kw = EXCLUDED.pred_kw, base_kw = EXCLUDED.base_kw, gfs_init_time = EXCLUDED.gfs_init_time,
                     tick = EXCLUDED.tick, gfs_ws = EXCLUDED.gfs_ws""",
                [(t.tz_localize("UTC"), role, v, float(p), None if b is None or pd.isna(b) else float(b),
                  g.tz_localize("UTC"), tick.date(), w)
                 for t, p, b, g, w in zip(rows.t, pred, base, rows.gfs_init_time, ws)])
            print(f"예측 {target:%Y-%m-%d} {role} v{v}: {len(rows)}구간 (GFS {rows.gfs_init_time.iloc[0]:%Y-%m-%d %H} UTC)")


def wait_landing(st: Store, last: str, wait: float) -> bool:
    """last 다음 날의 manifest가 landing/에 올 때까지 최대 wait초 기다린다 (공급기는 manifest를 마지막에 쓴다)"""
    key = f"landing/{pd.Timestamp(last) + pd.Timedelta(days=1):%Y-%m-%d}/manifest.json"
    end = time.monotonic() + wait
    while st.get(key) is None:
        if time.monotonic() >= end:
            return False
        time.sleep(1)
    return True


def tick(stop_at_month_end: bool, result: Path, max_days: int | None, first_train: str | None, wait: float) -> None:
    """파드 하나로: ingest → daily → 학습할 달이 아니면 forecast (0.5.2).
    운영 중(max_days = 1, 0.5.3)에는 이것을 하루씩 반복한다: 이미 도착한 날을 이어서 처리하고, 남은 날이 없으면
    다음 날을 wait초까지 기다린다. 학습할 월말이나 기다림이 끝나면 멈춘다. 하루 단위 순서(채점·승격 → 다음 날 예측)는 같다.
    파드·Airflow 실행을 띄우는 비용을 여러 날이 나눠 낸다 (계획서 5장 "재생 속도")
    0.7.0: 사람 판단 대기가 있으면 아무것도 하지 않는다. X일 리포트에서 판단 대기가 생기면 X+1일 예측까지 하고 멈춘다
    (공급기가 보낸 날은 landing/에 쌓이고, 판단 뒤 windfc_decision DAG가 파이프라인을 다시 실행하면 이어서 처리한다)"""
    from . import report
    st = Store()
    p = report.pending_now()
    if p is not None:
        print(f"판단 대기 중 ({p[0]}, 28일 풍속 몫 {p[1]:.2f}%p): 적재하지 않음. windfc_decision DAG에서 사람이 고르면 이어간다")
        out = {"processed": [], "last_date": None, "month_end": None, "train_until": None, "pending_left": 0,
               "paused": f"{p[0]}"}
        result.parent.mkdir(parents=True, exist_ok=True)
        result.write_text(json.dumps(out))
        return
    done, paused = [], None
    while True:
        t0 = time.monotonic()
        r = ingest.main(stop_at_month_end, None, max_days, first_train)
        done += r["processed"]
        if daily(r["processed"]):
            paused = r["processed"][-1]
        if r["train_until"]:
            print("학습할 달: 예측은 학습·등록 뒤 forecast 태스크가 한다")
            break
        forecast()
        if r["processed"]:
            print(f"TICK {r['processed'][-1]}: {time.monotonic() - t0:.1f}초")
        if paused:
            break
        if max_days != 1 or r["last_date"] is None:  # 운영 전(묶음 적재)은 한 번만
            break
        if not r["pending_left"] and not wait_landing(st, r["last_date"], wait):
            print(f"{wait:g}초 동안 다음 날이 오지 않아 멈춤 (마지막 적재 {r['last_date']})")
            break
    r["processed"], r["paused"] = done, paused
    result.parent.mkdir(parents=True, exist_ok=True)
    result.write_text(json.dumps(r))
