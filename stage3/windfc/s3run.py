"""저장소 ↔ 작업 폴더 래퍼: 입력을 받아 windfc 명령을 실행하고, 성공하면 결과를 올린다.
windfc 본체(merge·table·evaluate·model)는 로컬 경로만 다루므로 클러스터에서는 이 래퍼로 감싼다.

  python -m windfc.s3run [--get KEY=PATH]... [--put PATH=KEY]... -- <windfc 명령과 옵션>

예) python -m windfc.s3run --get train/2018-04-01/table_3h.csv=archive/table_3h.csv \\
        --put models/lgbm.txt=train/2018-04-01/lgbm.txt -- train --until 2018-04-01 --model models/lgbm.txt
"""
import subprocess
import sys
from pathlib import Path

from .store import Store


def main(argv: list[str]) -> int:
    if "--" not in argv:
        sys.exit(__doc__)
    i = argv.index("--")
    opts, cmd = argv[:i], argv[i + 1:]
    gets, puts = [], []
    for flag, val in zip(opts[::2], opts[1::2]):
        a, sep, b = val.partition("=")
        if flag not in ("--get", "--put") or not sep:
            sys.exit(f"잘못된 옵션: {flag} {val}\n{__doc__}")
        (gets if flag == "--get" else puts).append((a, b))
    if len(opts) % 2:
        sys.exit(f"옵션 값이 없습니다: {opts[-1]}")

    st = Store()
    for key, path in gets:
        st.download(key, Path(path))
        print(f"받기 {st.url}/{key} → {path}")
    rc = subprocess.call([sys.executable, "-m", "windfc", *cmd])
    if rc != 0:
        return rc
    for path, key in puts:
        st.upload(Path(path), key)
        print(f"올리기 {path} → {st.url}/{key}")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
