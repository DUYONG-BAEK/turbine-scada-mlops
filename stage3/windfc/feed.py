"""공급기: 바깥 세상 역할. 원본(source/)을 날짜(틱)별로 잘라 landing/<날짜>/에 떨어뜨린다.

- 틱 X에 보내는 것: SCADA X일(UTC), GFS X일 12 UTC 회차(X+1일 예보), ERA5 X일
  (ERA5는 해당 시각이 지나면 바로 공개된다고 가정. 계획서 5장 "재생 규칙")
- 그날 데이터가 없는 원천은 파일을 만들지 않는다. 다음 날짜 데이터를 당겨 넣지 않는다
- 틱마다 manifest.json을 반드시 쓴다 (데이터가 하나도 없어도). 파일을 다 쓴 뒤 마지막에 쓴다
- 원본 줄을 그대로 옮긴다 (바이트 보존). 하루치 파일 = 원본 헤더 줄 + 그날 줄들
- interval초 > 0 (0.5.3): 한 파드에서 틱을 interval초 간격으로 보낸다 (k번째 틱 = 시작 + k × interval).
  시나리오의 하루를 일정한 간격으로 흘려보낸다 (계획서 5장 "재생 속도")
- inject (0.7.0, 7단계 검증용): 바깥 세상이 바뀐 상황을 공급기가 만든다. 파이프라인은 주입 여부를 모른다
  (계획서 5장 "7단계 설계 결정"). 주입한 줄만 다시 쓰고 나머지 줄은 바이트 그대로
    wind08  GFS 회차 2018-10-31 12 UTC부터(= 대상일 11/01부터) 풍속 3개(100m·10m 풍속, 10m 돌풍) × 0.8
    stop    SCADA 2018-10-20 ~ 10-22 출력 0 (터빈 정지. 풍속 등은 그대로)
"""
import io
import json
import time

import pandas as pd

from . import merge
from .store import Store

# 원천: (원본 키, 조립할 때 파일 이름(merge 기본 경로와 같음))
SOURCES = {
    "scada": ("source/T1.csv", "archive/T1.csv"),
    "gfs": ("source/gfs_0p25_2018_dayahead.csv", "archive/gfs_0p25_2018_dayahead.csv"),
    "era5": ("source/weather_2018_era5.csv", "archive/weather_2018_era5.csv"),
}


def tick_dates(name: str, data: bytes) -> pd.Series:
    """원본의 행마다 틱 날짜"""
    buf = io.BytesIO(data)
    if name == "scada":
        ts = merge.load_scada(buf).ts - pd.Timedelta(hours=merge.SCADA_UTC_OFFSET_H)
    elif name == "gfs":
        ts = pd.read_csv(buf, parse_dates=["init_time"]).init_time
    else:
        ts = pd.read_csv(buf, parse_dates=["time"]).time
    return ts.dt.normalize()


def split(name: str, data: bytes) -> tuple[bytes, dict[pd.Timestamp, list[bytes]]]:
    """원본을 (헤더 줄, {틱 날짜: 그날 줄들})로 나눈다. 줄 순서는 원본 그대로"""
    lines = data.splitlines(keepends=True)
    header, body = lines[0], lines[1:]
    dates = tick_dates(name, data)
    assert len(body) == len(dates), f"{name}: 줄 수({len(body)})와 행 수({len(dates)})가 다릅니다 (빈 줄이나 여러 줄 값)"
    days: dict[pd.Timestamp, list[bytes]] = {}
    for d, line in zip(dates, body):
        days.setdefault(d, []).append(line)
    return header, days


WIND08_FROM = pd.Timestamp("2018-10-31")  # 틱(회차 날짜). 그날 12 UTC 회차 = 11/01 예보
WIND08_COLS = ["wind_speed_100m", "wind_speed_10m", "wind_gusts_10m"]
STOP_DAYS = pd.date_range("2018-10-20", "2018-10-22")
INJECTIONS = ("wind08", "stop")


def inject_lines(name: str, header: bytes, day: pd.Timestamp, lines: list[bytes], inject: set[str]) -> list[bytes]:
    """주입 대상인 날의 줄을 바꾼다 (CSV 값에 쉼표·따옴표가 없는 원본). 대상이 아니면 그대로"""
    if name == "gfs" and "wind08" in inject and day >= WIND08_FROM:
        cols = header.decode().strip().split(",")
        idx = [cols.index(c) for c in WIND08_COLS]
        scale = lambda v: v if v == "" else repr(round(float(v) * 0.8, 6))  # noqa: E731
    elif name == "scada" and "stop" in inject and day in STOP_DAYS:
        idx = [1]  # LV ActivePower (kW)
        scale = lambda v: v if v == "" else "0"  # noqa: E731
    else:
        return lines
    out = []
    for line in lines:
        end = line[len(line.rstrip(b"\r\n")):]
        f = line.rstrip(b"\r\n").decode().split(",")
        for i in idx:
            f[i] = scale(f[i])
        out.append(",".join(f).encode() + end)
    return out


def manifest_dates(st: Store) -> list[pd.Timestamp]:
    return [pd.Timestamp(k.split("/")[1]) for k in st.list("landing/") if k.endswith("/manifest.json")]


def main(days: int, interval: float = 0, inject: set[str] = frozenset()) -> None:
    bad = set(inject) - set(INJECTIONS)
    if bad:
        raise ValueError(f"모르는 주입 {sorted(bad)} (가능: {INJECTIONS})")
    st = Store()
    parts = {}
    for name, (key, _) in SOURCES.items():
        data = st.get(key)
        if data is None:
            raise FileNotFoundError(f"원본이 없습니다: {st.url}/{key}")
        parts[name] = split(name, data)
    all_days = sorted(set().union(*(d for _, d in parts.values())))
    first, last = all_days[0], all_days[-1]

    sent = manifest_dates(st)
    tick = max(sent) + pd.Timedelta(days=1) if sent else first
    t0 = time.monotonic()
    for i in range(days):
        if interval and i:
            time.sleep(max(0.0, t0 + i * interval - time.monotonic()))
        if tick > last:
            print(f"원본 끝 ({last:%Y-%m-%d}). 더 보낼 데이터가 없습니다")
            break
        day = f"{tick:%Y-%m-%d}"
        rows = {}
        for name, (header, by_day) in parts.items():
            lines = inject_lines(name, header, tick, by_day.get(tick, []), inject)
            rows[name] = len(lines)
            if lines:
                st.put(f"landing/{day}/{name}.csv", header + b"".join(lines))
        st.put(f"landing/{day}/manifest.json", json.dumps({"date": day, "rows": rows}).encode())
        hit = [i for i in sorted(inject) if (i == "wind08" and tick >= WIND08_FROM) or (i == "stop" and tick in STOP_DAYS)]
        print(f"틱 {day}: " + ", ".join(f"{k}={v}" for k, v in rows.items()) + (f" | 주입 {hit}" if hit else ""))
        tick += pd.Timedelta(days=1)
