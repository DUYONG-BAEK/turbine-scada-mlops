"""windfc 0.7.0 공급기 주입 로컬 테스트 (가짜 원본, file:// 저장소). pandas만 있으면 된다.

python -I stage3/tests/test_feed_inject.py stage3   (저장소 루트에서)
- 주입 없음: landing 파일 = 원본 줄 그대로
- wind08: 회차 10/31부터 풍속 3개만 × 0.8, 그 전 회차·다른 컬럼은 바이트 그대로
- stop: SCADA 틱 10/20~22 출력 0, 다른 날·다른 컬럼은 그대로. manifest에는 주입 흔적이 없다
"""
import io
import json
import os
import shutil
import sys
import tempfile
from pathlib import Path

import numpy as np
import pandas as pd

sys.path.insert(0, sys.argv[1])
from windfc import feed, merge  # noqa: E402
from windfc.store import Store  # noqa: E402

rng = np.random.default_rng(0)
ROOT = Path(tempfile.mkdtemp(prefix="windfc-inject-"))
FIRST, LAST = "2018-10-18", "2018-11-02"


def check(cond, msg):
    print(("PASS  " if cond else "FAIL  ") + msg)
    if not cond:
        raise SystemExit(1)


ts = pd.date_range(FIRST, f"{LAST} 23:50", freq="10min")
sc = pd.DataFrame({"Date/Time": ts.strftime("%d %m %Y %H:%M"), "LV ActivePower (kW)": rng.uniform(0, 3600, len(ts)).round(6),
                   "Wind Speed (m/s)": rng.uniform(0, 20, len(ts)).round(6),
                   "Theoretical_Power_Curve (KWh)": rng.uniform(0, 3600, len(ts)).round(6),
                   "Wind Direction (°)": rng.uniform(0, 360, len(ts)).round(6)})
rows = []
for init in pd.date_range(f"{FIRST} 12:00", f"{LAST} 12:00", freq="D"):
    for lead in range(12, 37, 3):
        rows.append({"init_time": init, "valid_time": init + pd.Timedelta(hours=lead), "lead_h": lead,
                     "wind_speed_100m": rng.uniform(0, 15), "wind_speed_10m": rng.uniform(0, 10),
                     "wind_gusts_10m": rng.uniform(0, 20), "temperature_2m": rng.uniform(-5, 15),
                     "surface_pressure": rng.uniform(840, 860), "wind_direction_100m": rng.uniform(0, 360)})
gfs = pd.DataFrame(rows)
gfs.loc[len(gfs) - 3, "wind_speed_10m"] = np.nan  # 빈 값은 빈 값으로
tt = pd.date_range(FIRST, f"{LAST} 23:00", freq="h")
era5 = pd.DataFrame({"time": tt, "wind_speed_100m": rng.uniform(0, 15, len(tt)), "wind_direction_100m": rng.uniform(0, 360, len(tt))})


def run(name, inject):
    st = Store(f"file://{ROOT / name}")
    for src, df in [("scada", sc), ("gfs", gfs), ("era5", era5)]:
        st.put(feed.SOURCES[src][0], df.to_csv(index=False).encode())
    os.environ["WINDFC_STORE"] = st.url
    feed.main(100, 0, inject)
    return st


def landed(st, name):
    keys = sorted(k for k in st.list("landing/") if k.endswith(f"/{name}.csv"))
    return pd.concat([pd.read_csv(io.BytesIO(st.get(k))) for k in keys], ignore_index=True), keys


plain = run("plain", set())
inj = run("inj", {"wind08", "stop"})

# 주입 없음: 하루치 파일 = 헤더 + 원본 줄 그대로
for name in feed.SOURCES:
    header, days = feed.split(name, plain.get(feed.SOURCES[name][0]))
    ok = all(plain.get(f"landing/{d:%Y-%m-%d}/{name}.csv") == header + b"".join(lines) for d, lines in days.items())
    check(ok, f"주입 없음: {name} 원본 그대로")

# manifest는 주입과 무관하게 같다 (파이프라인은 주입 여부를 모른다)
ms = [k for k in plain.list("landing/") if k.endswith("manifest.json")]
check(all(plain.get(k) == inj.get(k) for k in ms) and "inject" not in inj.get(ms[0]).decode(), "manifest 같음")
check(all(plain.get(k) == inj.get(k) for k in plain.list("landing/") if k.endswith("era5.csv")), "ERA5 바이트 그대로")

# wind08
g0, _ = landed(plain, "gfs")
g1, _ = landed(inj, "gfs")
after = pd.to_datetime(g0.init_time) >= "2018-10-31 12:00"
check(after.sum() == 3 * 9 and (~after).sum() > 0, f"회차 10/31·11/01·11/02 주입 대상 ({after.sum()}행)")
for c in feed.WIND08_COLS:
    check(np.allclose(g1.loc[after, c], g0.loc[after, c] * 0.8, atol=1e-6, equal_nan=True)
          and g1.loc[after, c].isna().equals(g0.loc[after, c].isna()), f"wind08: {c} × 0.8 (빈 값 유지)")
    check(g1.loc[~after, c].equals(g0.loc[~after, c]), f"wind08: 10/31 이전 회차 {c} 그대로")
for c in ["init_time", "valid_time", "lead_h", "temperature_2m", "surface_pressure", "wind_direction_100m"]:
    check(g1[c].equals(g0[c]), f"wind08: {c} 그대로")
before = [k for k in plain.list("landing/") if k.endswith("gfs.csv") and k.split("/")[1] < "2018-10-31"]
check(all(plain.get(k) == inj.get(k) for k in before), "wind08: 10/31 이전 회차 파일 바이트 그대로")

# stop: 틱 날짜 = SCADA 시각 - merge.SCADA_UTC_OFFSET_H (공급기와 같은 규칙)
s0, _ = landed(plain, "scada")
s1, _ = landed(inj, "scada")
t = pd.to_datetime(s0["Date/Time"], format="%d %m %Y %H:%M") - pd.Timedelta(hours=merge.SCADA_UTC_OFFSET_H)
hit = t.dt.normalize().isin(feed.STOP_DAYS)
check(hit.sum() == 3 * 144, f"stop: 3일 × 144행 ({hit.sum()})")
check((s1.loc[hit, "LV ActivePower (kW)"] == 0).all(), "stop: 출력 0")
check(s1.loc[~hit, "LV ActivePower (kW)"].equals(s0.loc[~hit, "LV ActivePower (kW)"]), "stop: 다른 날 출력 그대로")
check(s1.drop(columns="LV ActivePower (kW)").equals(s0.drop(columns="LV ActivePower (kW)")), "stop: 다른 컬럼 그대로")

try:
    feed.main(1, 0, {"wind09"})
    check(False, "모르는 주입이 통과됨")
except ValueError as e:
    check("wind09" in str(e), f"모르는 주입 → 실패: {e}")

shutil.rmtree(ROOT)
print("모든 테스트 통과")
