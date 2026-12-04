"""학습 준비: raw/에 쌓인 하루치를 until 전날까지 이어 붙여 원본 형식으로 만들고, merge → table을 실행한다.

- 처리 단위: 적재는 하루씩, 병합·테이블은 누적 전체로 다시 계산 (계획서 5장 "처리 단위")
- 이어 붙인 파일 = 첫 파일의 헤더 줄 + 날짜 순서대로 각 파일의 본문 줄. 원본 전체를 다 받으면 원본과 바이트 단위로 같다
- merge·table은 0.2.0 코드를 그대로 쓴다 (작업 폴더의 archive/에 입력, 결과도 archive/)
- 결과 테이블·병합 CSV는 train/<until>/에 올린다
"""
import json
from pathlib import Path

import pandas as pd

from . import merge, table
from .feed import SOURCES
from .ingest import STATE
from .store import Store


def assemble(st: Store, name: str, upto: pd.Timestamp, out: Path) -> int:
    """raw/<name>/의 upto(포함)까지 하루치를 이어 붙여 out에 쓴다. 이어 붙인 날 수를 돌려준다"""
    keys = [k for k in st.list(f"raw/{name}/") if pd.Timestamp(k.split("/")[2].removesuffix(".csv")) <= upto]
    if not keys:
        raise FileNotFoundError(f"raw/{name}/에 {upto:%Y-%m-%d}까지의 데이터가 없습니다")
    parts = []
    for i, k in enumerate(keys):
        lines = st.get(k).splitlines(keepends=True)
        parts.extend(lines if i == 0 else lines[1:])  # 헤더는 첫 파일 것만
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_bytes(b"".join(parts))
    return len(keys)


def main(until: str) -> None:
    st = Store()
    u = pd.Timestamp(until)
    upto = u - pd.Timedelta(days=1)
    last = json.loads(st.get(STATE) or b"{}").get("last_date")
    if last is None or pd.Timestamp(last) < upto:
        raise RuntimeError(f"{upto:%Y-%m-%d}까지 적재되지 않았습니다 (적재 완료: {last})")

    for name, (_, path) in SOURCES.items():
        n = assemble(st, name, upto, Path(path))
        print(f"조립 {name}: {n}일 → {path}")
    merged, table_csv = Path("archive/merged_2018_10min.csv"), Path("archive/table_3h.csv")
    merge.main(Path(SOURCES["scada"][1]), Path(SOURCES["era5"][1]), Path(SOURCES["gfs"][1]), merged)
    table.main(merged, Path(SOURCES["gfs"][1]), table_csv)
    for p in (merged, table_csv):
        st.upload(p, f"train/{until}/{p.name}")
    print(f"업로드 → {st.url}/train/{until}/")
