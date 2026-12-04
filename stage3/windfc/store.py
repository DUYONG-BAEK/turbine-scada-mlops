"""파이프라인 데이터 저장소. 환경변수 WINDFC_STORE로 고른다.

  s3://windfc     (기본) SeaweedFS. 엔드포인트·자격증명은 표준 환경변수
                  (AWS_ENDPOINT_URL, AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY, AWS_DEFAULT_REGION)
  file:///경로    로컬 폴더. 호스트에서 podman으로 확인하거나 테스트할 때

키 구조 (계획서 5장 "windfc 0.3.0")
  source/                    공급기만 읽는 원본 (바깥 세상)
  landing/<날짜>/            공급기가 떨어뜨린 하루치 + manifest.json
  raw/<원천>/<날짜>.csv      검증을 통과해 적재된 하루치
  validation/<날짜>.json     검증 기록
  state/ingest.json          적재를 마친 마지막 날짜
  train/<until>/             학습 실행별 입력·결과
"""
import os
from pathlib import Path


class Store:
    def __init__(self, url: str | None = None):
        url = url or os.environ.get("WINDFC_STORE", "s3://windfc")
        scheme, _, rest = url.partition("://")
        if scheme == "s3":
            import boto3  # 로컬 폴더만 쓸 때는 필요 없음
            self.s3, self.bucket, self.root = boto3.client("s3"), rest.strip("/"), None
        elif scheme == "file":
            self.s3, self.root = None, Path(rest)
        else:
            raise ValueError(f"WINDFC_STORE는 s3:// 또는 file:// 이어야 합니다: {url}")
        self.url = url

    def get(self, key: str) -> bytes | None:
        """없으면 None"""
        if self.s3 is None:
            p = self.root / key
            return p.read_bytes() if p.exists() else None
        try:
            return self.s3.get_object(Bucket=self.bucket, Key=key)["Body"].read()
        except self.s3.exceptions.NoSuchKey:
            return None

    def put(self, key: str, data: bytes) -> None:
        if self.s3 is None:
            p = self.root / key
            p.parent.mkdir(parents=True, exist_ok=True)
            p.write_bytes(data)
        else:
            self.s3.put_object(Bucket=self.bucket, Key=key, Body=data)

    def list(self, prefix: str) -> list[str]:
        """prefix로 시작하는 키 (정렬)"""
        if self.s3 is None:
            base = self.root
            return sorted(str(p.relative_to(base)) for p in base.rglob("*")
                          if p.is_file() and str(p.relative_to(base)).startswith(prefix))
        pages = self.s3.get_paginator("list_objects_v2").paginate(Bucket=self.bucket, Prefix=prefix)
        return sorted(o["Key"] for page in pages for o in page.get("Contents", []))

    def download(self, key: str, path: Path) -> None:
        data = self.get(key)
        if data is None:
            raise FileNotFoundError(f"{self.url}/{key}")
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data)

    def upload(self, path: Path, key: str) -> None:
        self.put(key, path.read_bytes())
