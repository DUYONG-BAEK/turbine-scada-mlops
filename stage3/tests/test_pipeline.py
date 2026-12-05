"""windfc 0.3.0~0.4.0 공급·적재·조립·예측 입력 로컬 테스트 (가짜 데이터, file:// 저장소). lightgbm·boto3·mlflow 없이 실행된다.

python -I stage3/tests/test_pipeline.py stage3   (저장소 루트에서. 개발 컨테이너처럼 pandas가 있는 곳)
"""
import json
import os
import shutil
import sys
import tempfile
from pathlib import Path

import numpy as np
import pandas as pd

sys.path.insert(0, sys.argv[1])
from windfc import feed, ingest, merge, prepare, table  # noqa: E402
from windfc.store import Store  # noqa: E402

rng = np.random.default_rng(0)
ROOT = Path(tempfile.mkdtemp(prefix="windfc-test-"))
SRC = ROOT / "src"
SRC.mkdir()


def make_sources(last_day="2018-04-03"):
    # SCADA: 10분, 1/27·1/31 하루 전체 누락, 1/26 오후·2/2 오전 일부 누락, 1월 말~ 장기 공백 흉내
    ts = pd.date_range("2018-01-01", f"{last_day} 23:50", freq="10min")
    drop = ((ts.normalize() == "2018-01-27") | (ts.normalize() == "2018-01-31")
            | ((ts >= "2018-01-26 13:00") & (ts < "2018-01-27"))
            | ((ts >= "2018-02-02 00:00") & (ts < "2018-02-02 07:30")))
    ts = ts[~drop]
    wind = rng.uniform(0, 20, len(ts))
    theo = np.clip((wind - 3) * 400, 0, 3600)
    power = np.clip(theo * rng.uniform(0.8, 1.05, len(ts)), -2.5, 3618.7)
    power[rng.random(len(ts)) < 0.02] = 0  # 정지 흉내
    t1 = pd.DataFrame({"Date/Time": ts.strftime("%d %m %Y %H:%M"), "LV ActivePower (kW)": power.round(6),
                       "Wind Speed (m/s)": wind.round(6), "Theoretical_Power_Curve (KWh)": theo.round(6),
                       "Wind Direction (°)": rng.uniform(0, 360, len(ts)).round(6)})
    t1.to_csv(SRC / "T1.csv", index=False)

    rows = []
    for init in pd.date_range("2017-12-31 12:00", f"{pd.Timestamp(last_day) - pd.Timedelta(days=1):%Y-%m-%d} 12:00", freq="D"):
        for lead in range(12, 37, 3):
            rows.append({"init_time": init, "valid_time": init + pd.Timedelta(hours=lead), "lead_h": lead,
                         "wind_speed_100m": rng.uniform(0, 15), "wind_speed_10m": rng.uniform(0, 10),
                         "wind_gusts_10m": rng.uniform(0, 20), "temperature_2m": rng.uniform(-5, 15),
                         "surface_pressure": rng.uniform(840, 860), "wind_direction_100m": rng.uniform(0, 360),
                         "wind_direction_10m": rng.uniform(0, 360)})
    gfs = pd.DataFrame(rows)
    gfs.loc[100, ["wind_speed_100m", "wind_direction_100m"]] = np.nan  # 실제 데이터의 NaN 행 흉내
    gfs.to_csv(SRC / "gfs.csv", index=False)

    tt = pd.date_range("2018-01-01", f"{last_day} 23:00", freq="h")
    era5 = pd.DataFrame({"time": tt, "wind_speed_100m": rng.uniform(0, 15, len(tt)),
                         "wind_speed_10m": rng.uniform(0, 10, len(tt)),
                         "wind_direction_100m": rng.uniform(0, 360, len(tt)),
                         "wind_gusts_10m": rng.uniform(0, 20, len(tt)), "temperature_2m": rng.uniform(-5, 15, len(tt)),
                         "surface_pressure": rng.uniform(900, 930, len(tt)),
                         "relative_humidity_2m": rng.uniform(30, 100, len(tt))})
    era5.to_csv(SRC / "era5.csv", index=False, date_format="%Y-%m-%dT%H:%M")


def new_store(name):
    d = ROOT / name
    st = Store(f"file://{d}")
    for src, key in [("T1.csv", "source/T1.csv"), ("gfs.csv", "source/gfs_0p25_2018_dayahead.csv"),
                     ("era5.csv", "source/weather_2018_era5.csv")]:
        st.put(key, (SRC / src).read_bytes())
    os.environ["WINDFC_STORE"] = st.url
    return st


def ingest_run(stop=True, max_days=None, first_train=None):
    out = ROOT / "result.json"
    ingest.main(stop, out, max_days, first_train)
    return json.loads(out.read_text())


def check(cond, msg):
    print(("PASS  " if cond else "FAIL  ") + msg)
    if not cond:
        raise SystemExit(1)


def truncate(path: Path, name: str, upto: pd.Timestamp) -> bytes:
    """원본에서 틱 날짜 upto까지의 줄만 (원본 순서)"""
    data = path.read_bytes()
    header, days = feed.split(name, data)
    return header + b"".join(l for d in sorted(days) if d <= upto for l in days[d])


make_sources()

# ---------- 1) 공급: 누락 날짜, manifest
st = new_store("main")
feed.main(10)
ticks = feed.manifest_dates(st)
check([f"{d:%m-%d}" for d in ticks[:2]] == ["12-31", "01-01"] and len(ticks) == 10, "첫 틱 2017-12-31(GFS만), 10틱")
m = json.loads(st.get("landing/2017-12-31/manifest.json"))
check(m["rows"] == {"scada": 0, "gfs": 9, "era5": 0}, f"2017-12-31 manifest {m['rows']}")
feed.main(1000)
ticks = feed.manifest_dates(st)
check(f"{ticks[-1]:%Y-%m-%d}" == "2018-04-03" and len(ticks) == 94, f"마지막 틱 {ticks[-1]:%Y-%m-%d}, 총 {len(ticks)}틱")
m27 = json.loads(st.get("landing/2018-01-27/manifest.json"))
check(m27["rows"]["scada"] == 0 and st.get("landing/2018-01-27/scada.csv") is None and m27["rows"]["gfs"] == 9,
      "1/27 SCADA 없음 → 파일 없이 manifest만 (GFS는 들어감)")
m28 = json.loads(st.get("landing/2018-01-28/manifest.json"))
first28 = st.get("landing/2018-01-28/scada.csv").splitlines()[1]
check(m28["rows"]["scada"] == 144 and first28.startswith(b"28 01 2018 00:00"), "1/28 틱에는 1/28 데이터 (당겨 넣지 않음)")
check(json.loads(st.get("landing/2018-01-26/manifest.json"))["rows"]["scada"] == 78, "1/26 일부만 (78행)")

# ---------- 2) 적재: 월말 멈춤, 학습 판정, 학습 미완료 시 적재 보류
r = ingest_run()
check(r["month_end"] == "2018-03-31" and r["train_until"] == "2018-04-01" and r["processed"][0] == "2017-12-31"
      and r["pending_left"] == 3, f"1차: 12-31~3/31 적재, 학습할 월말(3월)에서 멈춤 {r['month_end']} {r['train_until']}")
check("2018-01-31" in r["processed"] and "2018-02-28" in r["processed"], "1·2월 말은 학습 데이터 부족 → 멈추지 않음")
v27 = json.loads(st.get("validation/2018-01-27.json"))
check(v27["ok"] and v27["detail"]["scada"]["missing_steps"] == 144, "1/27 검증: 통과, 누락 144스텝 기록")
vg = [json.loads(st.get(k)) for k in st.list("validation/")]
check(any(v["detail"].get("gfs", {}).get("nan") for v in vg), "GFS NaN은 기록만 하고 통과")
r = ingest_run()
check(r["processed"] == [] and r["train_until"] == "2018-04-01", "학습이 끝나지 않으면 적재하지 않고 같은 학습을 다시 요청")
st.put(ingest.TRAIN_STATE, json.dumps({"last_until": "2018-04-01"}).encode())  # register가 하는 일
r = ingest_run()
check(r["processed"] == ["2018-04-01", "2018-04-02", "2018-04-03"] and r["month_end"] is None and r["pending_left"] == 0,
      "학습 완료 후 나머지 적재")
check(ingest_run()["processed"] == [], "더 적재할 것이 없으면 아무것도 안 함")

# ---------- 3) 조립·병합·테이블: 원본으로 직접 만든 결과와 바이트 비교
work = ROOT / "work"
work.mkdir()
os.chdir(work)
prepare.main("2018-04-01")
upto = pd.Timestamp("2018-03-31")
for name, src in [("scada", "T1.csv"), ("gfs", "gfs.csv"), ("era5", "era5.csv")]:
    got = Path(feed.SOURCES[name][1]).read_bytes()
    check(got == truncate(SRC / src, name, upto), f"조립 {name} (~3/31) = 원본의 같은 기간")
ref = ROOT / "ref"
(ref / "a").mkdir(parents=True)
for name, src in [("scada", "T1.csv"), ("gfs", "gfs.csv"), ("era5", "era5.csv")]:
    (ref / "a" / src).write_bytes(truncate(SRC / src, name, upto))
merge.main(ref / "a/T1.csv", ref / "a/era5.csv", ref / "a/gfs.csv", ref / "merged.csv")
table.main(ref / "merged.csv", ref / "a/gfs.csv", ref / "table.csv")
check(st.get("train/2018-04-01/table_3h.csv") == (ref / "table.csv").read_bytes(), "테이블 (~3/31) = 원본으로 만든 테이블")
check(st.get("train/2018-04-01/merged_2018_10min.csv") == (ref / "merged.csv").read_bytes(), "병합 CSV (~3/31) = 원본으로 만든 병합")

# ---------- 3b) 0.4.0 예측 입력: GFS 회차 하나만으로 (SCADA 없이) = 학습 테이블의 같은 날 피처
(work / "one").mkdir()
for tick, target in [("2018-01-27", "2018-01-28"), ("2018-01-26", "2018-01-27")]:
    st.download(f"raw/gfs/{tick}.csv", work / "one/gfs.csv")
    x = table.from_gfs(work / "one/gfs.csv")
    tb = table.read(ref / "table.csv")
    tb = tb[tb.date == target][x.columns].reset_index(drop=True)
    check(len(x) == 8 and (x.date == target).all() and x.to_csv(index=False) == tb.to_csv(index=False),
          f"틱 {tick}의 GFS 회차 → {target} 8구간, 피처 = 테이블의 같은 행")
check(table.read(ref / "table.csv").query("date == '2018-01-27'").valid.sum() == 0,
      "(위 1/27은 SCADA가 없는 날: 테이블 타깃은 없지만 예측 입력은 만들어짐)")

# 전체 기간: 원본과 완전히 같아야 함 (원본 정렬이 날짜순일 때)
shutil.rmtree(work / "archive")
prepare.main("2018-04-04")
for name, src in [("scada", "T1.csv"), ("gfs", "gfs.csv"), ("era5", "era5.csv")]:
    check(Path(feed.SOURCES[name][1]).read_bytes() == (SRC / src).read_bytes(), f"조립 {name} 전체 = 원본 파일 그대로")
merge.main(SRC / "T1.csv", SRC / "era5.csv", SRC / "gfs.csv", ref / "merged_full.csv")
check(Path("archive/merged_2018_10min.csv").read_bytes() == (ref / "merged_full.csv").read_bytes(), "병합 CSV 전체 = 원본으로 만든 병합")

# ---------- 3c) 0.4.0 --max-days: 운영 중에는 실행 1번 = 1일
st3 = new_store("daily")
feed.main(5)
r = ingest_run(max_days=1)
check(r["processed"] == ["2017-12-31"] and r["pending_left"] == 4, f"max_days=1 → 1일만 적재 {r['processed']}")
r = ingest_run(max_days=1)
check(r["processed"] == ["2018-01-01"] and r["pending_left"] == 3, "다음 실행은 다음 날")
r = ingest_run(max_days=10)
check(r["processed"] == ["2018-01-02", "2018-01-03", "2018-01-04"] and r["pending_left"] == 0, "남은 날보다 크면 남은 날만")

# ---------- 3d) 0.5.1 --first-train: 운영 시작 전 월말은 학습하지 않음
new_store("first-train")
feed.main(1000)
r = ingest_run(first_train="2018-05-01")
check(r["processed"][-1] == "2018-04-03" and r["month_end"] is None and r["train_until"] is None and r["pending_left"] == 0,
      "first_train 5/1 → 3/31에서 멈추지 않고 학습 없이 끝까지 적재")
new_store("first-train-2")
feed.main(1000)
r = ingest_run(first_train="2018-04-01")
check(r["month_end"] == "2018-03-31" and r["train_until"] == "2018-04-01", "first_train 4/1 → 3/31에서 학습 (기준일 = first_train)")

# ---------- 4) 검증 실패: 범위 밖 값 → 그 날짜에서 멈춤, 고치면 이어감
st2 = new_store("bad")
feed.main(8)
key = "landing/2018-01-05/scada.csv"
good = st2.get(key)
lines = good.splitlines(keepends=True)
cells = lines[3].split(b",")
cells[1] = b"99999"
lines[3] = b",".join(cells)
st2.put(key, b"".join(lines))
try:
    ingest_run()
    check(False, "범위 밖 값이 통과됨")
except ingest.ValidationError as e:
    check("power" in str(e), f"범위 밖 출력 → 실패: {e}")
check(json.loads(st2.get(ingest.STATE))["last_date"] == "2018-01-04", "state는 실패 전날(1/4)에 머묾")
check(json.loads(st2.get("validation/2018-01-05.json"))["ok"] is False, "검증 기록 ok=false")
check(st2.get("raw/scada/2018-01-05.csv") is None, "실패한 날은 raw에 적재되지 않음")
st2.put(key, good)
r = ingest_run()
check(r["processed"][0] == "2018-01-05" and r["last_date"] == "2018-01-07", "고친 뒤 1/5부터 이어감")

# manifest 누락 → 날짜 불연속으로 실패
feed.main(3)  # 1/8~1/10
(ROOT / "bad/landing/2018-01-09/manifest.json").unlink()
try:
    ingest_run()
    check(False, "manifest 누락이 통과됨")
except ingest.ValidationError as e:
    check("이어지지" in str(e), f"manifest 누락 → 실패: {e}")

# ---------- 5) s3run 래퍼: 받기 → windfc 실행 → 올리기, 실패하면 올리지 않음
import subprocess  # noqa: E402

os.environ["WINDFC_STORE"] = st.url
os.environ["PYTHONPATH"] = f"/tmp/stub:{sys.argv[1]}"  # lightgbm 대신 빈 모듈 (table 명령은 lightgbm을 쓰지 않음)
st.upload(work / "archive/gfs_0p25_2018_dayahead.csv", "test/gfs.csv")
w2 = ROOT / "work2"
w2.mkdir()
run = lambda *a: subprocess.run([sys.executable, "-m", "windfc.s3run", *a], cwd=w2).returncode  # noqa: E731
rc = run("--get", "train/2018-04-01/merged_2018_10min.csv=archive/merged_2018_10min.csv",
         "--get", "test/gfs.csv=archive/gfs_0p25_2018_dayahead.csv",
         "--put", "archive/t.csv=test/table.csv", "--", "table", "--out", "archive/t.csv")
check(rc == 0 and st.get("test/table.csv") == st.get("train/2018-04-01/table_3h.csv"), "s3run: 받기 → table → 올리기")
rc = run("--put", "archive/none.csv=test/none.csv", "--", "table", "--merged", "archive/없음.csv")
check(rc != 0 and st.get("test/none.csv") is None, "s3run: 명령이 실패하면 올리지 않고 실패 코드")

shutil.rmtree(ROOT)
print("모든 테스트 통과")
