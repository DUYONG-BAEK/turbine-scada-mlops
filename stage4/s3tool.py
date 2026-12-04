"""호스트용 S3 도우미 (common.sh의 s3tool로 windfc 이미지 안에서 실행). 엔드포인트는 AWS_ENDPOINT_URL.

  ensure-bucket BUCKET...           버킷이 없으면 만든다
  put BUCKET PREFIX FILE...         파일들을 PREFIX/<파일 이름>으로 올린다
  count BUCKET PREFIX               PREFIX 아래 객체 수를 출력
  get BUCKET KEY OUT                객체를 파일로 받는다
  cat BUCKET KEY                    객체 내용을 출력 (없으면 빈 출력)
  delete-prefix BUCKET PREFIX...    PREFIX 아래 객체를 모두 지운다
"""
import sys
from pathlib import Path

import boto3

s3 = boto3.client("s3")
cmd, *args = sys.argv[1:]

if cmd == "ensure-bucket":
    names = {b["Name"] for b in s3.list_buckets().get("Buckets", [])}
    for b in args:
        if b in names:
            print(f"bucket {b}: 이미 있음")
        else:
            s3.create_bucket(Bucket=b)
            print(f"bucket {b}: 생성")
elif cmd == "put":
    bucket, prefix, *files = args
    for f in files:
        key = f"{prefix.rstrip('/')}/{Path(f).name}"
        s3.upload_file(f, bucket, key)
        print(f"s3://{bucket}/{key} ← {f}")
elif cmd == "count":
    bucket, prefix = args
    pages = s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix)
    print(sum(len(p.get("Contents", [])) for p in pages))
elif cmd == "get":  # 없으면 실패
    bucket, key, out = args
    s3.download_file(bucket, key, out)
elif cmd == "cat":  # 없으면 빈 출력
    bucket, key = args
    try:
        sys.stdout.write(s3.get_object(Bucket=bucket, Key=key)["Body"].read().decode())
    except s3.exceptions.NoSuchKey:
        pass
elif cmd == "delete-prefix":
    bucket, *prefixes = args
    for prefix in prefixes:
        keys = [o["Key"] for p in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix)
                for o in p.get("Contents", [])]
        for i in range(0, len(keys), 1000):
            s3.delete_objects(Bucket=bucket, Delete={"Objects": [{"Key": k} for k in keys[i:i + 1000]]})
        print(f"s3://{bucket}/{prefix}: {len(keys)}개 삭제")
else:
    sys.exit(f"unknown command: {cmd}")
