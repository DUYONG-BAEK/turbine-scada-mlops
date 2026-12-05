"""5단계 DB (Postgres) 접속. 환경변수 WINDFC_DB_URL (클러스터에서는 Secret windfc-db). 스키마는 stage5/schema.sql"""
import os


def connect():
    """with connect() as conn: ... → 블록이 끝나면 커밋, 예외면 되돌림"""
    import psycopg  # DB를 쓰지 않는 명령은 필요 없음
    return psycopg.connect(os.environ["WINDFC_DB_URL"])
