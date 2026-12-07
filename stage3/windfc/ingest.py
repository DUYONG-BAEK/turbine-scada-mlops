"""적재: landing/의 하루치를 날짜 순서대로 검증해 raw/에 넣는다.

- 아직 처리하지 않은 날짜를 모두, 날짜 순서대로 처리한다. 날짜가 이어지지 않으면(manifest 누락) 멈춘다
- 구조 오류는 실패: 그 날짜에서 멈추고 state를 넘기지 않는다. 고친 뒤 다시 실행하면 그 날짜부터 이어간다
- 결측·NaN은 기록만 하고 통과. 검증은 데이터를 고치지 않는다 (계획서 5장 "검증 실패 시 동작")
- --stop-at-month-end: 학습할 월말(학습 데이터가 충분한 달)을 처리하면 거기서 멈춘다. 한 번 실행에 학습이 한 번만 생기게 한다
- --max-days N (0.4.0): 한 번 실행에 최대 N일만 적재한다. 운영 중(9/1~)에는 1 → 하루씩 (0.5.3부터 tick이 반복, 계획서 5장 "5단계 설계 결정")
- --first-train YYYY-MM-DD (0.5.1): 학습 기준일이 이 날짜 전인 월말은 학습하지 않는다 (운영 전에는 첫 champion용 학습 하나만)
"""
import io
import json
from pathlib import Path

import pandas as pd

from . import merge, table
from .common import enough_history
from .feed import SOURCES, manifest_dates
from .store import Store

STATE = "state/ingest.json"
TRAIN_STATE = "state/train.json"  # 등록까지 끝난 마지막 학습 기준일 (registry.register가 씀)
SCADA_STEPS = 144
# 구조 오류로 보는 값 범위. EDA 관측: 출력 -2.5 ~ 3,618.7kW. 물리적으로 불가능한 값만 잡도록 여유를 둔다
SCADA_RANGE = {"power": (-100.0, 4000.0), "wind": (0.0, 50.0), "theo": (0.0, 4000.0), "wdir": (0.0, 360.0)}
GFS_LEADS = list(range(12, 37, 3))  # 회차당 9스텝
GFS_COLS = ["init_time", "valid_time", "lead_h", *table.GFS_VARS, *table.GFS_DIRS]
ERA5_COLS = ["time", "wind_speed_100m", "wind_direction_100m"]


class ValidationError(Exception):
    pass


def nan_counts(df: pd.DataFrame) -> dict:
    n = df.isna().sum()
    return {k: int(v) for k, v in n[n > 0].items()}


def check_scada(df: pd.DataFrame, day: pd.Timestamp, err: list) -> dict:
    ts = df.ts - pd.Timedelta(hours=merge.SCADA_UTC_OFFSET_H)
    if not (ts.dt.normalize() == day).all():
        err.append("scada: 다른 날짜의 행이 있음")
    if not ((ts.dt.minute % 10 == 0) & (ts.dt.second == 0)).all():
        err.append("scada: 10분 격자가 아닌 시각이 있음")
    if ts.duplicated().any():
        err.append(f"scada: 중복 시각 {int(ts.duplicated().sum())}개")
    for c, (lo, hi) in SCADA_RANGE.items():
        v = df[c].dropna()
        bad = (v < lo) | (v > hi)
        if bad.any():
            err.append(f"scada: {c} 범위({lo}~{hi}) 밖 {int(bad.sum())}개 (예: {v[bad].iloc[0]})")
    return {"missing_steps": SCADA_STEPS - len(df), "nan": nan_counts(df)}


def check_gfs(df: pd.DataFrame, day: pd.Timestamp, err: list) -> dict:
    miss = [c for c in GFS_COLS if c not in df.columns]
    if miss:
        err.append(f"gfs: 컬럼 없음 {miss}")
        return {}
    if not (df.init_time == day + pd.Timedelta(hours=12)).all():
        err.append("gfs: 그날 12 UTC가 아닌 회차가 있음")
    if sorted(df.lead_h.tolist()) != GFS_LEADS:
        err.append(f"gfs: lead_h가 {GFS_LEADS}가 아님: {sorted(df.lead_h.tolist())}")
    if not (df.valid_time == df.init_time + pd.to_timedelta(df.lead_h, unit="h")).all():
        err.append("gfs: valid_time ≠ init_time + lead_h")
    return {"nan": nan_counts(df)}


def check_era5(df: pd.DataFrame, day: pd.Timestamp, err: list) -> dict:
    miss = [c for c in ERA5_COLS if c not in df.columns]
    if miss:
        err.append(f"era5: 컬럼 없음 {miss}")
        return {}
    if not (df.time.dt.normalize() == day).all():
        err.append("era5: 다른 날짜의 행이 있음")
    if not ((df.time.dt.minute == 0) & (df.time.dt.second == 0)).all():
        err.append("era5: 정시가 아닌 시각이 있음")
    if df.time.duplicated().any():
        err.append("era5: 중복 시각")
    return {"nan": nan_counts(df)}


def read(name: str, data: bytes) -> pd.DataFrame:
    buf = io.BytesIO(data)
    if name == "scada":
        return merge.load_scada(buf)  # 컬럼 수(5)와 시각 형식은 여기서 확인됨
    return pd.read_csv(buf, parse_dates=["init_time", "valid_time"] if name == "gfs" else ["time"])


def validate(st: Store, day: pd.Timestamp, man: dict) -> tuple[dict, dict[str, bytes]]:
    """(검증 기록, {원천: 파일 내용}). 구조 오류가 있으면 기록에 ok=False"""
    d = f"{day:%Y-%m-%d}"
    err, detail, files = [], {}, {}
    checks = {"scada": check_scada, "gfs": check_gfs, "era5": check_era5}
    for name in SOURCES:
        n = man["rows"].get(name)
        data = st.get(f"landing/{d}/{name}.csv")
        if n is None:
            err.append(f"{name}: manifest에 없음")
            continue
        if n == 0:
            if data is not None:
                err.append(f"{name}: manifest는 0행인데 파일이 있음")
            detail[name] = {"missing_steps": SCADA_STEPS} if name == "scada" else {}
            continue
        if data is None:
            err.append(f"{name}: manifest는 {n}행인데 파일이 없음")
            continue
        try:
            df = read(name, data)
        except Exception as e:  # 형식 오류 (컬럼 수, 시각 형식 등)
            err.append(f"{name}: 읽기 실패 ({type(e).__name__}: {e})")
            continue
        if len(df) != n:
            err.append(f"{name}: manifest {n}행 ≠ 파일 {len(df)}행")
        detail[name] = checks[name](df, day, err)
        files[name] = data
    rec = {"date": d, "ok": not err, "errors": err, "rows": man["rows"], "detail": detail}
    return rec, files


def due_until(st: Store, day: pd.Timestamp | None, first_train: str | None = None) -> str | None:
    """day가 월말이고 학습 데이터가 충분하며 그 달 학습이 아직 끝나지 않았으면 학습 기준일(until).
    first_train이 있으면 until이 그 날짜 전인 달은 학습하지 않는다"""
    if day is None or (day + pd.Timedelta(days=1)).day != 1:
        return None
    until = day + pd.Timedelta(days=1)
    if first_train and until < pd.Timestamp(first_train):
        return None
    scada_days = [pd.Timestamp(k.split("/")[2].removesuffix(".csv")) for k in st.list("raw/scada/")]
    if not scada_days or not enough_history(min(scada_days), until):
        return None
    done = json.loads(st.get(TRAIN_STATE) or b"{}").get("last_until")
    if done and pd.Timestamp(done) >= until:
        return None
    return f"{until:%Y-%m-%d}"


def main(stop_at_month_end: bool, result: Path | None, max_days: int | None = None,
         first_train: str | None = None) -> dict:
    st = Store()
    state = json.loads(st.get(STATE) or b"{}")
    last = pd.Timestamp(state["last_date"]) if state.get("last_date") else None
    ticks = manifest_dates(st)
    pending = [d for d in ticks if last is None or d > last]
    expected = (last + pd.Timedelta(days=1)) if last is not None else (ticks[0] if ticks else None)

    processed, month_end = [], None
    # 지난 실행이 월말에서 멈췄는데 학습이 끝나지 않았으면(실패 등) 더 적재하지 않고 학습부터 다시 한다
    if stop_at_month_end and due_until(st, last, first_train):
        pending_train, pending_ingest = due_until(st, last, first_train), []
        print(f"{last:%Y-%m-%d} 월말 학습이 아직 끝나지 않아 적재하지 않습니다")
    else:
        pending_train, pending_ingest = None, pending
    for day in pending_ingest:
        if day != expected:
            raise ValidationError(f"날짜가 이어지지 않습니다: {expected:%Y-%m-%d} 다음에 {day:%Y-%m-%d} (manifest 누락)")
        d = f"{day:%Y-%m-%d}"
        man = json.loads(st.get(f"landing/{d}/manifest.json"))
        rec, files = validate(st, day, man)
        st.put(f"validation/{d}.json", json.dumps(rec, ensure_ascii=False).encode())
        if not rec["ok"]:
            raise ValidationError(f"{d} 검증 실패: " + "; ".join(rec["errors"]))
        for name, data in files.items():
            st.put(f"raw/{name}/{d}.csv", data)
        st.put(STATE, json.dumps({"last_date": d}).encode())
        processed.append(d)
        notes = [f"{k} {v}" for k, v in rec["detail"].get("scada", {}).items() if v]
        print(f"적재 {d}: " + ", ".join(f"{k}={v}" for k, v in man["rows"].items()) + (f" | {notes}" if notes else ""))
        expected = day + pd.Timedelta(days=1)
        if stop_at_month_end and due_until(st, day, first_train):  # 학습할 월말에서만 멈춤
            month_end = day
            break
        if max_days is not None and len(processed) >= max_days:
            break

    train_until = pending_train or (due_until(st, month_end, first_train) if month_end is not None else None)
    out = {
        "processed": processed,
        "last_date": processed[-1] if processed else (f"{last:%Y-%m-%d}" if last is not None else None),
        "month_end": f"{month_end:%Y-%m-%d}" if month_end is not None else None,
        "train_until": train_until,
        "pending_left": len(pending) - len(processed),
    }
    span = f"{processed[0]} ~ {processed[-1]} ({len(processed)}일)" if processed else "없음"
    print(f"INGEST 적재 {span} | 학습 기준일 {train_until} | 남은 날짜 {out['pending_left']}")
    if result:
        result.parent.mkdir(parents=True, exist_ok=True)
        result.write_text(json.dumps(out))
    return out
