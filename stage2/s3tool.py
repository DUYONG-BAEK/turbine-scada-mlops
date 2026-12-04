"""호스트용 S3 도우미 (common.sh의 s3tool로 실행).

  ensure-bucket BUCKET              버킷이 없으면 만든다
  find BUCKET PREFIX PATTERN...     PREFIX 아래에 각 PATTERN(fnmatch)에 맞는 키가 있는지 확인
"""
import fnmatch
import sys

import boto3

s3 = boto3.client("s3", endpoint_url="http://127.0.0.1:8333")
cmd, bucket, *rest = sys.argv[1:]

if cmd == "ensure-bucket":
    names = [b["Name"] for b in s3.list_buckets().get("Buckets", [])]
    if bucket in names:
        print(f"bucket {bucket}: 이미 있음")
    else:
        s3.create_bucket(Bucket=bucket)
        print(f"bucket {bucket}: 생성")
elif cmd == "find":
    prefix, *patterns = rest
    keys = [
        o["Key"]
        for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix)
        for o in page.get("Contents", [])
    ]
    missing = []
    for p in patterns:
        hits = fnmatch.filter(keys, p)
        print(f"{p}: {hits[0] if hits else '없음'}")
        if not hits:
            missing.append(p)
    sys.exit(1 if missing else 0)
else:
    sys.exit(f"unknown command: {cmd}")
