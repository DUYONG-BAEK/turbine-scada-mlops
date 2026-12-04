"""풍력발전 SCADA EDA + 날씨(ERA5 재분석·GFS 하루 전 예보) EDA + 10분 격자 CSV 병합.

-  1~7 : 터빈 SCADA EDA (기존 스크립트 내용 그대로) — 결측, 품질, 정지·저출력, 월별, 예측 가능성, 풍속→출력
-  8~19: 날씨 데이터 EDA, 날씨와 터빈 비교, 병합 CSV 저장
- 병합 시각은 모두 UTC로 맞춤. SCADA 시각은 UTC로 확정(CERRA·IFS 3시간 변화량 상관, 계획서 7장).
  10번 섹션은 진단으로 상관만 출력하고, 보정에는 고정값 SCADA_UTC_OFFSET_H를 씀.
- ERA5는 사후에 관측을 모아 재구성한 '실제 날씨'라 예측 시점에는 존재하지 않음.
  하루 전 출력 예측 모델의 입력으로는 gfs_* 컬럼만 써야 공정함 (era5_*는 분석·상한 비교용).
- 13~14번 진단용으로 Open-Meteo에서 주변 격자·다른 재분석 풍속을 처음 한 번 받아 archive/에 캐시함.
"""
import time
from pathlib import Path

import matplotlib

matplotlib.use("Agg")  # 서버(GUI 없음)에서 파일로만 저장
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
import requests

SCADA_CSV = Path("archive/T1.csv")
ERA5_CSV = Path("archive/weather_2018_era5.csv")
GFS_CSV = Path("archive/gfs_0p25_2018_dayahead.csv")
OUT_CSV = Path("archive/merged_2018_10min.csv")
OUT_DIR = Path("reports/eda")  # 터빈·날씨 그래프와 CSV를 모두 여기에 저장

FREQ = "10min"
HORIZONS = [1, 3, 6, 18, 36, 72, 144]  # 10분 단위 스텝: 10분, 30분, 1h, 3h, 6h, 12h, 24h
SCADA_UTC_OFFSET_H = 0  # SCADA 시각 - UTC (시간). UTC로 확정. None이면 10번 섹션에서 추정한 값을 씀(진단용)
SHARED = ["wind_speed_100m", "wind_speed_10m", "wind_gusts_10m", "temperature_2m", "surface_pressure"]

# 진단용 추가 다운로드 (캐시 파일을 지우면 다시 받음)
LAT, LON = 40.5855, 28.9903  # 날씨 데이터를 받은 터빈 좌표
ARCHIVE_API = "https://archive-api.open-meteo.com/v1/archive"
NEIGHBOR_CSV = Path("archive/era5_neighbors_2018.csv")   # 주변 ERA5 격자 풍속
MODELS_CSV = Path("archive/reanalysis_models_2018.csv")  # 같은 좌표의 재분석 모델별 풍속
SCAN = [-0.5, -0.25, 0.0, 0.25, 0.5]  # 터빈 좌표 기준 위도·경도 오프셋 (ERA5 격자 간격 0.25°)
MODELS = ["ecmwf_ifs", "cerra"]  # 9km, 5km(유럽 영역만, 2021년 6월까지). ERA5(25km)는 기존 파일로 11번에서 비교


# ==================== 1~7. 터빈 SCADA EDA ====================

def load(path: Path) -> pd.DataFrame:
    df = pd.read_csv(path)
    assert df.shape[1] == 5, f"컬럼 수가 예상(5)과 다릅니다: {list(df.columns)}"
    # 컬럼명에 특수문자(°)가 있어 위치 기준으로 짧은 이름으로 바꿈
    df.columns = ["ts", "power", "wind", "theo", "wdir"]
    df["ts"] = pd.to_datetime(df["ts"], format="%d %m %Y %H:%M")
    return df


def section(title: str) -> None:
    print(f"\n{'=' * 10} {title} {'=' * 10}")


def basic_info(df: pd.DataFrame) -> pd.DataFrame:
    section("1. 기본 정보")
    print(f"행 수: {len(df):,}")
    print(f"기간: {df.ts.min()} ~ {df.ts.max()}")
    print(f"측정 간격(최빈값): {df.ts.diff().mode()[0]}")
    print(f"중복 타임스탬프: {df.ts.duplicated().sum()}")
    print(f"결측값(컬럼별): {df.isna().sum().to_dict()}")

    # 10분 격자로 재정렬 → 빠진 시점이 NaN으로 드러남 (이후 shift 계산도 정확해짐)
    grid = df.drop_duplicates("ts").set_index("ts").asfreq(FREQ)
    missing = grid["power"].isna()
    runs = missing.groupby((~missing).cumsum()).sum()
    print(f"10분 격자 기준 빠진 시점: {missing.sum():,} / {len(grid):,} ({missing.mean():.1%})")
    print(f"가장 긴 연속 공백: {runs.max()}스텝 ({runs.max() * 10 / 60:.1f}시간)")
    return grid


def quality(df: pd.DataFrame) -> tuple[float, pd.Series]:
    section("3. 데이터 품질")
    cap = df.power.max()
    print(f"최대 출력(설비용량 추정): {cap:,.0f} kW")
    print(f"음수 출력: {(df.power < 0).sum():,}건 (최소 {df.power.min():.1f} kW)")

    cut_in = df.loc[df.power > 10, "wind"].quantile(0.01)
    print(f"cut-in 풍속 추정(출력>10kW인 풍속의 하위 1%): {cut_in:.2f} m/s")

    stop = (df.wind >= cut_in + 1) & (df.power <= 0)
    print(f"정지/출력제한 의심(바람 충분한데 출력≤0): {stop.sum():,}건 ({stop.mean():.1%})")

    under = (df.theo >= 0.1 * cap) & (df.power < 0.5 * df.theo)
    print(f"저출력 의심(이론값의 50% 미만): {under.sum():,}건 ({under.mean():.1%})")
    abn = stop | under
    print(f"정지 또는 저출력(합집합, 이후 '비정상'): {abn.sum():,}건 ({abn.mean():.1%})")
    return cap, abn


def abnormal_events(df: pd.DataFrame, grid: pd.DataFrame, abn: pd.Series, out: Path) -> None:
    section("4. 정지·저출력 구간 상세")
    a = pd.Series(abn.to_numpy(), index=df.ts).reindex(grid.index, fill_value=False)
    zero = pd.Series((df.power <= 0).to_numpy(), index=df.ts).reindex(grid.index, fill_value=False)
    gid = (a != a.shift()).cumsum()  # 연속된 비정상 스텝을 하나의 이벤트로 묶음 (결측 시점에서는 끊김)
    d = pd.DataFrame({"ts": grid.index, "zero": zero, "wind": grid.wind})[a]
    ev = d.groupby(gid[a]).agg(
        start=("ts", "first"), end=("ts", "last"), steps=("ts", "size"),
        zero_ratio=("zero", "mean"), wind_mean=("wind", "mean"),
    ).reset_index(drop=True)
    ev["hours"] = (ev.steps * 10 / 60).round(1)
    # 이벤트 앞뒤 1시간 안에 결측이 있으면 같은 사건(정비·장애)의 일부일 가능성
    near = grid.power.isna().astype(int).rolling(13, center=True, min_periods=1).max().astype(bool)
    ev["near_gap"] = near.reindex(ev.start).to_numpy() | near.reindex(ev.end).to_numpy()
    ev.round({"zero_ratio": 2, "wind_mean": 2}).to_csv(out / "abnormal_events.csv", index=False)

    print(f"비정상 이벤트 수: {len(ev):,}개 (전체 목록: abnormal_events.csv)")
    bucket = pd.cut(ev.steps, [0, 3, 18, 144, np.inf], labels=["<=30m", "30m-3h", "3h-24h", ">24h"])
    print(ev.groupby(bucket, observed=False).steps.agg(n_events="count", steps="sum").to_string())
    print(f"결측 앞뒤 1시간 안에 붙은 이벤트: {ev.near_gap.sum()}개 / {len(ev)}개")

    long = ev[ev.steps >= 18]
    print(f"\n3시간 이상 이벤트 (날짜순, zero_ratio=출력≤0 비율: 1에 가까우면 완전 정지, 0이면 출력 저하):")
    for r in long.itertuples():
        gap = "  ← 결측 인접" if r.near_gap else ""
        print(f"  {r.start:%m-%d %H:%M} ~ {r.end:%m-%d %H:%M}  {r.hours:>5.1f}h  "
              f"zero {r.zero_ratio:.2f}  풍속 {r.wind_mean:4.1f}m/s{gap}")


def monthly(grid: pd.DataFrame, cap: float, out: Path) -> None:
    section("5. 월별 요약")
    m = grid.resample("MS").agg(
        power_mean=("power", "mean"),
        wind_mean=("wind", "mean"),
        coverage=("power", lambda s: s.notna().mean()),
    )
    m["cap_factor"] = m.power_mean / cap
    print(m.round(3).to_string())

    fig, ax1 = plt.subplots(figsize=(10, 4))
    ax1.bar(m.index.strftime("%m"), m.cap_factor, color="tab:blue", label="capacity factor")
    ax2 = ax1.twinx()
    ax2.plot(m.index.strftime("%m"), m.wind_mean, color="tab:orange", marker="o", label="mean wind")
    ax1.set(xlabel="month", ylabel="capacity factor")
    ax2.set_ylabel("wind (m/s)")
    fig.legend(loc="upper right")
    fig.tight_layout()
    fig.savefig(out / "monthly.png", dpi=120)
    plt.close(fig)


def predictability(grid: pd.DataFrame, cap: float, out: Path) -> None:
    section("6. 예측 가능성 (horizon별 단순 기준선)")
    y = grid["power"]
    # 기후값 기준선: 같은 '월 x 시각' 평균. 전체 데이터로 계산하므로 미래 정보가 섞임(EDA 참고용).
    clim = y.groupby([y.index.month, y.index.hour]).transform("mean")

    rows = []
    for h in HORIZONS:
        target = y.shift(-h)  # h스텝 뒤 실제값
        valid = target.notna() & y.notna()
        persist = (target - y)[valid].abs().mean() / cap
        climo = (target - clim.shift(-h))[valid].abs().mean() / cap
        rows.append({
            "horizon": f"{h * 10 // 60}h{h * 10 % 60:02d}m",
            "steps": h,
            "persistence_NMAE%": round(persist * 100, 2),
            "climatology_NMAE%": round(climo * 100, 2),
            "autocorr": round(y.autocorr(lag=h), 3),
        })
    r = pd.DataFrame(rows)
    print(r.to_string(index=False))
    print("※ persistence: '지금 값이 그대로 유지된다'는 예측. ML 모델은 이 값을 이겨야 의미가 있음.")

    fig, ax = plt.subplots(figsize=(8, 4))
    ax.plot(r.steps * 10 / 60, r["persistence_NMAE%"], marker="o", label="persistence")
    ax.plot(r.steps * 10 / 60, r["climatology_NMAE%"], marker="s", label="climatology")
    ax.set(xscale="log", xlabel="horizon (hours, log)", ylabel="NMAE (% of capacity)")
    ax.legend()
    ax.grid(alpha=0.3)
    fig.tight_layout()
    fig.savefig(out / "horizon_baselines.png", dpi=120)
    plt.close(fig)


def plots(df: pd.DataFrame, grid: pd.DataFrame, out: Path) -> None:
    fig, ax = plt.subplots(figsize=(8, 5))
    ax.scatter(df.wind, df.power, s=1, alpha=0.2, label="actual")
    curve = df.sort_values("wind")
    ax.plot(curve.wind, curve.theo, color="red", lw=1, label="theoretical")
    ax.set(xlabel="wind speed (m/s)", ylabel="power (kW)", title="Power curve")
    ax.legend()
    fig.tight_layout()
    fig.savefig(out / "power_curve.png", dpi=120)
    plt.close(fig)

    week = grid.iloc[: 6 * 24 * 7]  # 첫 7일
    fig, ax1 = plt.subplots(figsize=(12, 4))
    ax1.plot(week.index, week.power, lw=0.8, label="power")
    ax2 = ax1.twinx()
    ax2.plot(week.index, week.wind, lw=0.8, color="tab:orange", label="wind")
    ax1.set_ylabel("power (kW)")
    ax2.set_ylabel("wind (m/s)")
    fig.legend(loc="upper right")
    fig.tight_layout()
    fig.savefig(out / "sample_week.png", dpi=120)
    plt.close(fig)


def gaps(grid: pd.DataFrame, out: Path) -> None:
    section("2. 결측 구간 상세")
    step = pd.Timedelta(FREQ)
    m = grid["power"].isna()
    gid = (m != m.shift()).cumsum()  # 결측/정상 상태가 바뀔 때마다 새 구간 번호
    gp = m[m].groupby(gid[m]).agg(
        start=lambda s: s.index[0],
        end=lambda s: s.index[-1],
        steps="size",
    ).reset_index(drop=True)
    gp["hours"] = (gp.steps * 10 / 60).round(1)
    # 공백 직전/직후 출력: 직전부터 0이면 계획 정지(정비 등), 정상 출력 중 끊겼으면 통신/기록 장애 쪽을 의심
    gp["power_before"] = grid.power.reindex(gp.start - step).round(0).to_numpy()
    gp["power_after"] = grid.power.reindex(gp.end + step).round(0).to_numpy()
    gp.to_csv(out / "gaps.csv", index=False)

    print(f"결측 구간 수: {len(gp):,}개 (전체 목록: gaps.csv)")
    bucket = pd.cut(gp.steps, [0, 3, 18, 144, np.inf], labels=["<=30m", "30m-3h", "3h-24h", ">24h"])
    print(gp.groupby(bucket, observed=False).steps.agg(n_gaps="count", missing_steps="sum").to_string())

    daily = m.resample("D").sum()
    print(f"\n결측이 있는 날: {(daily > 0).sum()}일 (하루 전체가 빈 날: {(daily == 144).sum()}일)")
    # 날짜별로 빈 시간대 나열. 여러 날에 걸친 공백은 날짜마다 잘라서 표시 (시각은 빠진 첫/마지막 타임스탬프)
    miss = pd.DataFrame({"day": m.index[m].date, "gid": gid[m].to_numpy(), "ts": m.index[m]})
    segs = miss.groupby(["day", "gid"]).ts.agg(["first", "last", "size"])
    segs["range"] = segs["first"].dt.strftime("%H:%M") + "~" + segs["last"].dt.strftime("%H:%M")
    days = segs.groupby(level="day").agg(steps=("size", "sum"), ranges=("range", ", ".join))
    for d, r in days.iterrows():
        print(f"  {d}  {r.steps:>3}스텝 ({r.steps * 10 / 60:>4.1f}h)  {r.ranges}")

    print("\n공백 시작 시각(시) 분포 — 특정 시각에 몰리면 정기 작업/배치 장애 의심:")
    hours = gp.start.dt.hour.value_counts().reindex(range(24), fill_value=0)
    print(hours.to_frame("n").T.to_string(index=False))

    fig, ax = plt.subplots(figsize=(12, 3))
    ax.bar(daily.index, daily / 144 * 100, width=1, color="tab:red")
    ax.set(ylabel="missing (% of day)", title="Daily missing rate")
    fig.tight_layout()
    fig.savefig(out / "missing_daily.png", dpi=120)
    plt.close(fig)


def wind_to_power(df: pd.DataFrame, abn: pd.Series, cap: float) -> None:
    section("7. 풍속→출력 변환 오차 (실제 풍속을 안다고 할 때의 상한)")
    ok = ~abn
    b = (df.wind / 0.5).round()  # 0.5 m/s 구간
    # 정상 구간으로 만든 경험 곡선. 파라미터가 구간 수(~50개)뿐이라 같은 데이터로 평가해도 과적합은 미미함
    emp = b.map(df[ok].groupby(b[ok]).power.median())
    rows = []
    for name, pred in [("theoretical", df.theo), ("empirical", emp)]:
        err = (df.power - pred) / cap
        rows.append({
            "curve": name,
            "NMAE%_all": round(err.abs().mean() * 100, 2),
            "NMAE%_normal": round(err[ok].abs().mean() * 100, 2),
            "bias%_normal": round(err[ok].mean() * 100, 2),  # +면 실제가 곡선보다 높음
        })
    print(pd.DataFrame(rows).to_string(index=False))
    print("※ 풍속이 완벽해도 남는 오차. 이 값이 작으면 '풍속을 얼마나 잘 예측하느냐'가 승부처.")
    print("※ all과 normal의 차이 = 정지·저출력이 만드는 오차(날씨로는 예측 불가).")


# ==================== 8~19. 날씨 데이터 EDA·병합 ====================

def describe(df: pd.DataFrame) -> None:
    print(df.describe().T[["mean", "std", "min", "max"]].round(2).to_string())


def check_weather(era5: pd.DataFrame, gfs: pd.DataFrame) -> None:
    section("8. ERA5 재분석 (1시간)")
    hours = pd.date_range(era5.index.min(), era5.index.max(), freq="h")
    print(f"행 수 {len(era5):,} | 기간 {era5.index.min()} ~ {era5.index.max()}")
    print(f"중복 시각 {era5.index.duplicated().sum()} | 빠진 시각 {len(hours.difference(era5.index))} "
          f"| 결측값 {int(era5.isna().sum().sum())}")
    describe(era5)

    section("9. GFS 하루 전 예보 (3시간)")
    per_run = gfs.groupby("init_time").size()
    print(f"발표 회차 {len(per_run)}개 | 회차당 스텝 수 {per_run.value_counts().to_dict()} "
          f"| lead_h {sorted(gfs.lead_h.unique().tolist())}")
    print(f"valid_time {gfs.valid_time.min()} ~ {gfs.valid_time.max()}")
    print(f"valid_time 중복 {gfs.valid_time.duplicated().sum()}개 "
          "(회차의 36h = 다음 회차의 12h, 즉 다음 대상일 00 UTC. 보간 끝점으로만 씀)")
    bad = gfs[gfs.isna().any(axis=1)]
    print(f"결측 있는 행 {len(bad)}개 (보간할 때 같은 회차의 앞뒤 스텝으로 채움)")
    if len(bad):
        print(bad.to_string(index=False))
    describe(gfs.drop(columns=["init_time", "lead_h", "valid_time"]))


def detect_offset(grid: pd.DataFrame, era5: pd.DataFrame, out: Path) -> int:
    section("10. SCADA 시각대 확인 (터빈 풍속 vs ERA5 100m 풍속, 시차별 상관)")
    w, e = grid["wind"], era5["wind_speed_100m"]
    lags = range(-12, 13)
    # k: 'SCADA 시각 = UTC + k'라고 보고 SCADA를 UTC로 옮겼을 때의 상관 (정시끼리만 맞물림)
    r = pd.Series([w.set_axis(w.index - pd.Timedelta(hours=k)).corr(e) for k in lags], index=lags)
    best = int(r.idxmax())
    print(r.round(3).to_frame("corr").T.to_string())
    print(f"상관 최대: k={best:+d}h (corr {r.max():.3f}) → SCADA 시각 = UTC{best:+d}")
    if best not in (0, 3):
        print("※ UTC(0)도 터키 현지시각(+3, 2016년부터 고정)도 아님. 좌표·연도가 맞는지 확인 필요")
    if r.max() < 0.7:
        print("※ 최대 상관이 낮음. 좌표·연도가 맞는지 확인 필요")
    offset = best if SCADA_UTC_OFFSET_H is None else SCADA_UTC_OFFSET_H
    print(f"적용: UTC = SCADA 시각 - {offset}h" + ("" if SCADA_UTC_OFFSET_H is None else " (수동 지정값)"))

    fig, ax = plt.subplots(figsize=(8, 3.5))
    ax.plot(r.index, r.values, marker="o")
    ax.axvline(best, color="red", ls="--", lw=1)
    ax.set(xlabel="assumed SCADA - UTC (hours)", ylabel="corr", title="SCADA wind vs ERA5 100m wind")
    ax.grid(alpha=0.3)
    fig.tight_layout()
    fig.savefig(out / "scada_tz_lag.png", dpi=120)
    plt.close(fig)
    return offset


def to_10min(df: pd.DataFrame, idx: pd.DatetimeIndex, dir_cols: list[str]) -> pd.DataFrame:
    """정시 값을 10분 격자(idx)로 선형 보간. 범위 밖은 NaN으로 둠(외삽 안 함).
    풍향은 각도를 그대로 보간하면 350°→10° 사이가 180°를 지나므로 sin/cos로 보간."""
    cols = list(df.columns)
    df = df.copy()
    for c in dir_cols:
        rad = np.deg2rad(df.pop(c))
        df[f"{c}__s"], df[f"{c}__c"] = np.sin(rad), np.cos(rad)
    x = df.reindex(df.index.union(idx)).interpolate(method="time", limit_area="inside").reindex(idx)
    for c in dir_cols:
        x[c] = np.degrees(np.arctan2(x.pop(f"{c}__s"), x.pop(f"{c}__c"))) % 360
    return x[cols]


def gfs_to_10min(gfs: pd.DataFrame) -> pd.DataFrame:
    """회차마다 자기 스텝(12~36h)만으로 보간해 대상일 00:00~23:50을 채움 → 발표 시점 이후 정보가 섞이지 않음."""
    parts = []
    for init, g in gfs.groupby("init_time"):
        idx = pd.date_range(g.valid_time.min(), periods=144, freq=FREQ)  # 대상일 00:00~23:50 UTC
        x = to_10min(g.set_index("valid_time").drop(columns=["init_time", "lead_h"]), idx,
                     ["wind_direction_100m", "wind_direction_10m"])
        x["init_time"] = init
        parts.append(x)
    out = pd.concat(parts)
    assert out.index.is_unique, "대상일이 겹치는 회차가 있습니다"
    out["lead_h"] = (out.index.to_series() - out.init_time).dt.total_seconds() / 3600
    return out


def diff_stats(ref: pd.Series, x: pd.Series) -> dict:
    """x - ref 오차 통계 (둘 다 값이 있는 시점만)"""
    j = pd.concat([ref, x], axis=1, join="inner").dropna()
    a, b = j.iloc[:, 0], j.iloc[:, 1]
    return {"n": len(j), "corr": round(a.corr(b), 3), "bias": round((b - a).mean(), 2),
            "MAE": round((b - a).abs().mean(), 2)}


def compare(m: pd.DataFrame) -> None:
    raw = m[(m.index.minute == 0) & (m.index.hour % 3 == 0)]  # 보간값 말고 GFS 원래 시각끼리 비교

    section("11. 풍속 일치도: 터빈 풍속계 vs 날씨 데이터 (3시간 간격 정시)")
    cols = ["era5_wind_speed_100m", "era5_wind_speed_10m", "gfs_wind_speed_100m", "gfs_wind_speed_10m"]
    print(pd.DataFrame([{"source": c, **diff_stats(raw.wind, raw[c])} for c in cols]).to_string(index=False))
    print("※ bias = 날씨 데이터 - 터빈 풍속 (m/s). 0.25° 격자(약 25km) 값이라 지점 풍속과 체계적 차이가 있는 게 보통.")

    section("12. GFS 하루 전 예보 vs ERA5 (예보 오차, 3시간 간격 정시)")
    rows = [{"variable": v, **diff_stats(raw[f"era5_{v}"], raw[f"gfs_{v}"])} for v in SHARED]
    print(pd.DataFrame(rows).to_string(index=False))
    print("※ bias = GFS - ERA5. surface_pressure는 두 모델의 지형 고도가 달라 bias가 커도 이상한 게 아님.")


def fetch_archive(lat: float, lon: float, **extra) -> pd.DataFrame:
    """Open-Meteo 과거 날씨 API에서 2018년 100m 풍속·풍향 한 지점을 받음. 받은 격자 좌표·고도를 컬럼으로 붙임."""
    params = {"latitude": round(lat, 4), "longitude": round(lon, 4),
              "start_date": "2018-01-01", "end_date": "2018-12-31",
              "hourly": "wind_speed_100m,wind_direction_100m",
              "wind_speed_unit": "ms", "timezone": "UTC", **extra}
    for _ in range(5):
        r = requests.get(ARCHIVE_API, params=params, timeout=120)
        if r.status_code == 429:  # 무료 API 분당 호출 한도 초과 → 잠시 대기
            time.sleep(60)
            continue
        r.raise_for_status()
        js = r.json()
        return pd.DataFrame(js["hourly"]).assign(
            time=lambda d: pd.to_datetime(d.time),
            grid_lat=js["latitude"], grid_lon=js["longitude"], elevation=js["elevation"])
    raise RuntimeError("Open-Meteo 호출 한도 초과가 계속됩니다. 잠시 후 다시 실행하세요.")


def load_neighbors(path: Path) -> pd.DataFrame:
    if not path.exists():
        print(f"주변 ERA5 격자 {len(SCAN) ** 2}곳 다운로드 중...")
        frames = [fetch_archive(LAT + dy, LON + dx, models="era5", cell_selection="nearest").assign(dlat=dy, dlon=dx)
                  for dy in SCAN for dx in SCAN]  # nearest: 기본값(land)은 고도가 비슷한 칸을 골라 '가장 가까운 칸'이 아닐 수 있음
        pd.concat(frames).to_csv(path, index=False)
    return pd.read_csv(path, parse_dates=["time"])


def load_models(path: Path) -> pd.DataFrame:
    if not path.exists():
        print(f"재분석 모델 {MODELS} 다운로드 중...")
        frames = []
        for mdl in MODELS:  # 기존 ERA5 파일과 같은 방식(cell_selection 기본값)으로 받음
            try:
                frames.append(fetch_archive(LAT, LON, models=mdl).assign(model=mdl))
            except requests.HTTPError as e:
                print(f"  {mdl} 받기 실패 (캐시 파일을 지우고 다시 실행하면 재시도): {e.response.text[:200]}")
        pd.concat(frames).to_csv(path, index=False)
    return pd.read_csv(path, parse_dates=["time"])


def location_check(m: pd.DataFrame, nb: pd.DataFrame) -> None:
    section("13-1. 위치 검증: 주변 ERA5 격자별 터빈 풍속과의 상관 (±0.5°, 가장 가까운 격자)")
    rows = []
    for (dy, dx), g in nb.groupby(["dlat", "dlon"]):
        e = g.set_index("time")["wind_speed_100m"]
        rows.append({"dlat": dy, "dlon": dx, "corr": m.wind.corr(e), "mean_ws": e.mean(),
                     "elevation": g.elevation.iloc[0], "grid": f"{g.grid_lat.iloc[0]:.2f},{g.grid_lon.iloc[0]:.2f}"})
    r = pd.DataFrame(rows)
    for col, title in [("corr", "상관"), ("mean_ws", "ERA5 평균 풍속 (m/s)"), ("elevation", "요청 좌표의 90m DEM 고도 (m)")]:
        tbl = r.pivot(index="dlat", columns="dlon", values=col).sort_index(ascending=False)  # 북쪽이 위
        print(f"\n{title} — 행: 위도 오프셋(북쪽이 위), 열: 경도 오프셋")
        print(tbl.round(2 if col != "elevation" else 0).to_string())
    best = r.loc[r["corr"].idxmax()]
    print(f"\n터빈 평균 풍속 {m.wind.mean():.2f} m/s")
    print(f"상관 최대 격자: 오프셋 ({best.dlat:+.2f}, {best.dlon:+.2f}) = {best.grid}, corr {best['corr']:.3f} "
          f"(중앙 {r.loc[(r.dlat == 0) & (r.dlon == 0), 'corr'].iloc[0]:.3f})")
    print("※ 중앙이나 바로 옆 칸이 최대면 좌표 문제는 아님. 멀리 떨어진 칸이 뚜렷이 높으면 좌표를 의심.")
    print("※ 단, 바다 격자는 지형에 덜 흐트러져 원래 상관이 높게 나오는 경향이 있음.")

    section("13-2. 위치 검증: 풍향 일치 (터빈 wdir vs 100m 풍향, 터빈 풍속 ≥ 5m/s, 3시간 정시)")
    raw = m[(m.index.minute == 0) & (m.index.hour % 3 == 0) & (m.wind >= 5)]
    rows = []
    for c in ["era5_wind_direction_100m", "gfs_wind_direction_100m"]:
        j = raw[["wdir", c]].dropna()
        d = (j[c] - j.wdir + 180) % 360 - 180  # 각도 차이를 -180~180°로
        rad = np.deg2rad(d)
        off = np.degrees(np.arctan2(np.sin(rad).mean(), np.cos(rad).mean()))  # 원형 평균 = 일정한 어긋남
        adj = (d - off + 180) % 360 - 180
        rows.append({"source": c, "n": len(j), "mean_offset": round(off, 1),
                     "|diff|_median": round(d.abs().median(), 1), "within_45deg%": round((d.abs() <= 45).mean() * 100, 1),
                     "|diff|_median_after_offset": round(adj.abs().median(), 1)})
    print(pd.DataFrame(rows).to_string(index=False))
    print("※ 풍향은 풍속보다 지형 영향을 덜 받음. 어긋남을 빼고도 |diff| 중앙값이 크면(예: 45° 이상) 좌표·데이터를 의심.")
    print("※ mean_offset만 크고 빼고 나서 작아지면 나셀 풍향계 보정 차이일 가능성.")


def model_check(m: pd.DataFrame, md: pd.DataFrame) -> None:
    section("14. 해상도 가설 검증: 고해상도 재분석과 터빈 풍속의 일치 (같은 좌표, 3시간 정시)")
    raw = m[(m.index.minute == 0) & (m.index.hour % 3 == 0)]  # 11번 섹션과 같은 시점
    rows = []
    for mdl, g in md[md.model.isin(MODELS)].groupby("model", sort=False):  # 예전 캐시에 era5가 있어도 제외
        e = g.set_index("time")["wind_speed_100m"]
        grid = f"{g.grid_lat.iloc[0]:.3f},{g.grid_lon.iloc[0]:.3f}"
        if e.isna().all():
            rows.append({"source": mdl, "grid": grid, "n": 0})  # 예: CERRA 영역 밖
            continue
        rows.append({"source": mdl, "grid": grid, **diff_stats(raw.wind, e)})
    print(pd.DataFrame(rows).to_string(index=False))
    print("※ 11번 섹션의 era5_wind_speed_100m(25km)·gfs_wind_speed_100m 행과 같은 시점이라 그대로 비교 가능.")
    print("※ 해상도가 높은 모델(ecmwf_ifs 9km, cerra 5km)에서 corr이 뚜렷이 오르면 → 병목은 해상도(복잡 지형).")
    print("※ 모델과 상관없이 비슷하게 낮으면 → 좌표 또는 터빈 데이터 쪽 문제 가능성.")


def sector_bias(m: pd.DataFrame) -> None:
    section("15-1. GFS 풍향 구간별 터빈/GFS 풍속 비 (GFS 100m 풍속 ≥ 3m/s)")
    j = m[["wind", "gfs_wind_speed_100m", "gfs_wind_direction_100m"]].dropna()
    j = j[j.gfs_wind_speed_100m >= 3]  # 약풍은 비율이 불안정해서 제외
    sec = ((j.gfs_wind_direction_100m + 15) // 30 % 12 * 30).astype(int).rename("sector")  # 0 = 345~15°
    g = j.groupby(sec)
    t = g.agg(n=("wind", "size"), turbine_ws=("wind", "mean"), gfs_ws=("gfs_wind_speed_100m", "mean"))
    t["share%"] = t.n / t.n.sum() * 100
    t["ratio"] = t.turbine_ws / t.gfs_ws
    t["corr"] = g.apply(lambda x: x.wind.corr(x.gfs_wind_speed_100m))
    print(t.round(2).to_string())
    print(f"전체 ratio {j.wind.mean() / j.gfs_wind_speed_100m.mean():.2f}")
    print("※ sector = GFS 풍향(불어오는 방향) 중심각, 30° 폭. ratio가 구간마다 크게 다르면 지형에 따른 가속 효과.")
    print("※ 이런 차이는 예측 모델에 GFS 풍향(sin/cos)을 넣으면 학습으로 줄일 수 있는 오차임.")

    section("15-2. 풍향 구간별 터빈/GFS 풍속 비 — 계절별")
    season = pd.Series(np.array(["DJF", "MAM", "JJA", "SON"])[j.index.month % 12 // 3], index=j.index, name="season")
    s = j.groupby([sec, season]).agg(n=("wind", "size"), turbine_ws=("wind", "mean"), gfs_ws=("gfs_wind_speed_100m", "mean"))
    s["ratio"] = (s.turbine_ws / s.gfs_ws).where(s.n >= 100)  # 표본 100개 미만 칸은 비움
    order = ["DJF", "MAM", "JJA", "SON"]
    print("ratio (행: 풍향 구간, 열: 계절 / 표본 100개 미만은 빈칸)")
    print(s.ratio.unstack().reindex(columns=order).round(2).to_string())
    print("\n표본 수 n")
    print(s.n.unstack().reindex(columns=order).fillna(0).astype(int).to_string())
    print("※ DJF=12~2월, MAM=3~5월, JJA=6~8월, SON=9~11월. 같은 풍향 구간의 ratio가 계절마다 비슷하면 지형 효과가 계절과 무관하게 일정.")


def gfs_error_when(m: pd.DataFrame) -> None:
    j = m[["wind", "gfs_wind_speed_100m", "era5_wind_speed_100m", "gfs_lead_h"]].dropna()
    j = j.rename(columns={"gfs_wind_speed_100m": "gfs", "era5_wind_speed_100m": "era5"})
    j["err"] = j.gfs - j.wind
    j["abs_err"] = j.err.abs()
    j["abs_err_era5"] = (j.gfs - j.era5).abs()

    def table(by: pd.Series | pd.Index) -> pd.DataFrame:
        g = j.groupby(by)
        t = g.agg(n=("wind", "size"), turbine_ws=("wind", "mean"), gfs_ws=("gfs", "mean"),
                  bias=("err", "mean"), MAE=("abs_err", "mean"), MAE_vs_era5=("abs_err_era5", "mean"))
        t["corr"] = g.apply(lambda x: x.wind.corr(x.gfs))
        return t.round(2)

    section("16-1. GFS 100m 풍속 오차: 예보 시간(lead_h)별 = UTC 시각별")
    t = table((j.gfs_lead_h // 3 * 3).astype(int).rename("lead_h"))
    t.insert(0, "utc_hour", [f"{h - 12:02d}-{h - 9:02d}" for h in t.index])
    print(t.to_string())
    print("※ 모든 대상일이 전날 12 UTC 회차라 lead_h = UTC 시각 + 12. 예보 시간 효과와 하루 주기 효과는 이 데이터로 분리 불가.")
    print("※ 현지시각 = UTC+3. bias = GFS - 터빈 (m/s).")
    print("※ MAE = 터빈 대비(예보 오차 + 지점 대표성 차이), MAE_vs_era5 = ERA5 대비(격자 규모의 순수 예보 오차에 가까움).")

    section("16-2. GFS 100m 풍속 오차: 월별")
    print(table(j.index.month.rename("month")).drop(columns="turbine_ws").to_string())
    print("※ 터빈 월평균 풍속은 5번 섹션 wind_mean 참고.")


def relationships(m: pd.DataFrame) -> None:
    ok = ~m.abnormal.fillna(True).astype(bool)  # 정상 구간만 (빠진 시점 제외)
    num = [c for c in m.columns
           if m[c].dtype.kind == "f" and "direction" not in c and c not in ("power", "theo", "wdir")]
    d = m.loc[ok, ["power", *num]]

    section("17-1. 출력과 각 변수의 상관 (정상 구간, 풍향 제외)")
    r = pd.DataFrame({"pearson": d[num].corrwith(d.power), "spearman": d.corr(method="spearman")["power"].drop("power")})
    print(r.sort_values("spearman", ascending=False).round(3).to_string())
    print("※ 출력-풍속은 비선형(3제곱으로 늘다 정격에서 포화)이라 순위 상관(spearman)이 더 적절.")
    print("※ wind(터빈 풍속)는 참고용: 예측 시점에는 없는 값. 풍향과 출력의 관계는 15번 섹션 참고.")

    section("17-2. GFS 변수끼리의 상관 (spearman, 정상 구간)")
    g = [c for c in num if c.startswith("gfs_")]
    c = d[g].corr(method="spearman")
    c.index = c.columns = [x.removeprefix("gfs_") for x in g]
    print(c.round(2).to_string())
    upper = c.where(np.triu(np.ones(c.shape, dtype=bool), k=1)).stack()
    high = upper[upper.abs() >= 0.9]
    print("\n|상관| ≥ 0.9인 쌍 (사실상 같은 정보): "
          + (", ".join(f"{a}~{b} {v:.2f}" for (a, b), v in high.items()) or "없음"))


def binned_curve(power: pd.Series, key: pd.Series, fit: pd.Series) -> pd.Series:
    """구간(key)별 출력 중앙값 = 경험곡선. fit 행으로 만들어 모든 행에 적용 (처음 보는 구간은 NaN)"""
    return key.map(power[fit].groupby(key[fit]).median())


def power_from_wind(m: pd.DataFrame, cap: float, out: Path) -> None:
    section("18. 어떤 풍속을 쓰느냐에 따른 출력 오차 (0.5m/s 구간 경험곡선)")
    srcs = {"era5_100m": "era5_wind_speed_100m", "gfs_100m": "gfs_wind_speed_100m"}
    j = m[["power", *srcs.values(), "gfs_wind_direction_100m"]].dropna()  # 모든 소스가 있는 시점만 → 같은 표본
    ok = ~m.abnormal.reindex(j.index).astype(bool)
    month = j.index.month

    keys = {name: (j[c] / 0.5).round() for name, c in srcs.items()}
    sector = ((j.gfs_wind_direction_100m + 15) // 30 % 12).astype(int)  # 15-1번 섹션과 같은 30° 구간
    keys["gfs_100m+dir"] = keys["gfs_100m"] * 12 + sector  # (풍속 구간, 풍향 구간) 조합별 곡선

    def nmae(err: pd.Series) -> tuple[float, float]:
        return round(err.abs().mean() * 100, 2), round(err[ok].abs().mean() * 100, 2)

    rows = []
    for name, key in keys.items():
        speed_key = keys[name.removesuffix("+dir")]
        cv = pd.Series(np.nan, index=j.index)
        for mo in range(1, 13):  # 월별 교차검증: 그 달을 빼고 만든 곡선으로 그 달을 예측
            test, fit = month == mo, ok & (month != mo)
            # 학습에 없던 구간은 풍속만의 곡선으로, 학습 최대 풍속보다 센 바람은 최대 구간 값으로 대체
            fallback = binned_curve(j.power, speed_key.clip(upper=speed_key[fit].max()), fit)
            cv[test] = binned_curve(j.power, key, fit).fillna(fallback)[test]
        a, n = nmae((j.power - binned_curve(j.power, key, ok)) / cap)
        cv_a, cv_n = nmae((j.power - cv) / cap)
        rows.append({"wind_source": name, "NMAE%_all": a, "NMAE%_normal": n,
                     "NMAE%_cv_all": cv_a, "NMAE%_cv_normal": cv_n, "cv_unfilled": int(cv.isna().sum())})

    fig, axes = plt.subplots(1, len(srcs), figsize=(10, 4), sharey=True)
    for (name, c), ax in zip(srcs.items(), axes):
        b = (j[c] / 0.5).round()
        curve = j.power[ok].groupby(b[ok]).median()  # 정상 구간으로 곡선 적합
        ax.scatter(j[c], j.power, s=1, alpha=0.1)
        ax.plot(curve.index * 0.5, curve.values, color="red", lw=1.5, label="binned median")
        ax.set(xlabel=f"{c} (m/s)", title=name)
        ax.legend(loc="lower right")
    axes[0].set_ylabel("power (kW)")
    fig.tight_layout()
    fig.savefig(out / "power_vs_wind_sources.png", dpi=120)
    plt.close(fig)

    print(pd.DataFrame(rows).to_string(index=False))
    print(f"※ 표본 {len(j):,}행 (모든 소스가 있는 시점). NMAE%_all/normal = 같은 데이터로 곡선을 만들고 평가(in-sample).")
    print("※ NMAE%_cv = 한 달씩 빼고 만든 곡선으로 그 달을 예측. gfs_100m+dir은 구간이 수백 개라 in-sample이 낙관적 → cv로 판단.")
    print("※ cv_unfilled = 예측값이 없어 평균에서 빠진 행 수.")
    print("※ era5 = 완벽한 격자 날씨예보에 가까운 상한, gfs = 하루 전에 실제로 쓸 수 있는 값.")
    print("※ 비교 기준: 실제 풍속을 알 때 = 7번 섹션 empirical 행, 날씨 없이 = 6번 섹션 persistence 24h 행.")


def save(m: pd.DataFrame, path: Path) -> None:
    section("19. 병합 결과")
    print(f"행 {len(m):,} | 기간(UTC) {m.index.min()} ~ {m.index.max()} | 컬럼 {m.shape[1]}개")
    print("컬럼:", ", ".join(m.columns))
    na = m.drop(columns=["power", "wind", "theo", "wdir", "abnormal"]).isna().sum()
    print(f"날씨 컬럼 빈 값: {na[na > 0].to_dict() or '없음'} (SCADA 컬럼의 빈 시점은 1번 섹션 참고)")
    m.round({c: 4 for c in m.select_dtypes("float").columns}).to_csv(path)
    print(f"\n저장 → {path}")


def main() -> None:
    OUT_DIR.mkdir(parents=True, exist_ok=True)

    # 1~7. 터빈 SCADA EDA (SCADA 원래 시각 기준)
    df = load(SCADA_CSV)
    grid = basic_info(df)
    gaps(grid, OUT_DIR)
    cap, abn = quality(df)
    abnormal_events(df, grid, abn, OUT_DIR)
    monthly(grid, cap, OUT_DIR)
    predictability(grid, cap, OUT_DIR)
    wind_to_power(df, abn, cap)
    plots(df, grid, OUT_DIR)

    # 8~19. 날씨 데이터 EDA·병합
    flag = df.assign(abnormal=abn).drop_duplicates("ts").set_index("ts").abnormal
    grid["abnormal"] = flag.reindex(grid.index).astype("boolean")  # 빠진 시점은 <NA>
    era5 = pd.read_csv(ERA5_CSV, parse_dates=["time"]).set_index("time")
    gfs = pd.read_csv(GFS_CSV, parse_dates=["init_time", "valid_time"])

    check_weather(era5, gfs)
    offset = detect_offset(grid, era5, OUT_DIR)

    grid.index = grid.index - pd.Timedelta(hours=offset)
    grid.index.name = "ts_utc"
    era5_10 = to_10min(era5, grid.index, ["wind_direction_100m"]).add_prefix("era5_")
    gfs_10 = gfs_to_10min(gfs).reindex(grid.index).add_prefix("gfs_")
    m = pd.concat([grid, era5_10, gfs_10], axis=1)

    compare(m)
    location_check(m, load_neighbors(NEIGHBOR_CSV))
    model_check(m, load_models(MODELS_CSV))
    sector_bias(m)
    gfs_error_when(m)
    relationships(m)
    power_from_wind(m, cap, OUT_DIR)
    save(m, OUT_CSV)
    print(f"\n그래프 저장 위치: {OUT_DIR.resolve()}")


if __name__ == "__main__":
    main()