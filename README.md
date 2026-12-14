# turbine-scada-mlops

설계·진행 기록은 [docs/mlops-plan.md](docs/mlops-plan.md)를 본다.

## 서버 시작·종료

인프라 3개(레지스트리·Postgres·SeaweedFS)는 k3s 밖의 systemd 서비스이고, MLflow·Airflow·windfc API·Grafana는 k3s 안에서 돈다.
k3s가 인프라에 의존하므로 시작은 인프라 → k3s, 종료는 k3s → 인프라 순서로 한다.

### 시작

```bash
sudo systemctl start postgres seaweedfs registry
sudo systemctl start k3s
```

### 종료

```bash
sudo /usr/local/bin/k3s-killall.sh
sudo systemctl stop registry postgres seaweedfs
```

- `systemctl stop k3s`만 하면 파드 컨테이너가 계속 돈다. `k3s-killall.sh`는 k3s와 파드를 모두 멈추며 데이터는 지우지 않는다
- `/srv/mlops`의 데이터(MLflow 기록·모델·DB)는 종료해도 남는다
- `k3s-uninstall.sh`는 클러스터를 지우는 명령이다. 종료용으로 쓰지 않는다
