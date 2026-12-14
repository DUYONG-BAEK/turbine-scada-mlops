# turbine-scada-mlops

설계·진행 기록은 [docs/mlops-plan.md](docs/mlops-plan.md)를 본다.

## 서버 시작·종료

인프라 3개(레지스트리·Postgres·SeaweedFS)는 k3s 밖의 systemd 서비스이고, MLflow·Airflow·windfc API·Grafana는 k3s 안에서 돈다.
k3s가 인프라에 의존하므로 켤 때는 인프라 → k3s, 끌 때는 k3s → 인프라 순서로 한다.
명령은 모두 호스트에서 저장소 루트 기준으로 실행한다.

### 1. 최초 시작 (새 서버에 설치)

미리 준비할 것:
- 원본 CSV 3개(`T1.csv`, `gfs_0p25_2018_dayahead.csv`, `weather_2018_era5.csv`)를 `/data/mlops`에 둔다 (다른 곳이면 4단계에서 `SRC=경로`)
- `dags/`가 GitHub `main`에 푸시되어 있어야 한다 (Airflow가 git-sync로 받는다)

아래 순서대로 실행한다. 각 스크립트는 다시 실행해도 된다 (자격증명은 처음 한 번만 생성).

```bash
sudo bash stage1/install.sh          # 레지스트리·Postgres·SeaweedFS + k3s
sudo bash stage2/install.sh          # MLflow
sudo bash stage3/build.sh            # windfc 이미지 빌드·푸시
sudo bash stage7/build-monitor.sh    # 드리프트 모니터 이미지 빌드·푸시
sudo bash stage4/install.sh          # Airflow (helm 설치 포함), 원본 CSV → S3
sudo bash stage5/install-db.sh       # windfc DB·스키마
sudo bash stage5/install-grafana.sh  # Prometheus·Alertmanager·Grafana
sudo bash stage5/install-api.sh      # 예측 API
sudo bash stage7/install.sh          # 드리프트 서비스·알림 규칙
```

### 2. 전부 종료 및 제거

**되돌릴 수 없다.** MLflow 기록·모델·DB·자격증명이 모두 지워진다.

```bash
sudo /usr/local/bin/k3s-uninstall.sh   # k3s 정지 + 클러스터·k3s 설정 삭제
sudo systemctl stop registry postgres seaweedfs
sudo rm -f /etc/containers/systemd/{registry,postgres,seaweedfs}.container
sudo systemctl daemon-reload
sudo rm -f /etc/containers/registries.conf.d/50-mlops-local.conf
sudo rm -rf /srv/mlops /etc/mlops       # 데이터·자격증명
```

선택: 방화벽 trusted zone에 넣은 파드·서비스 대역 제거

```bash
sudo firewall-cmd --permanent --zone=trusted --remove-source=10.42.0.0/16
sudo firewall-cmd --permanent --zone=trusted --remove-source=10.43.0.0/16
sudo firewall-cmd --reload
```

제거 뒤 다시 쓰려면 "1. 최초 시작"부터 한다.

### 3. 다시 시작 ("4. 단순 종료"로 끈 뒤)

```bash
sudo systemctl start postgres seaweedfs registry
sudo systemctl start k3s
```

모든 파드가 뜨는 데 몇 분 걸린다. 확인:

```bash
sudo k3s kubectl get pods -A
```

### 4. 단순 종료 (데이터·설정 유지)

```bash
sudo /usr/local/bin/k3s-killall.sh
sudo systemctl stop registry postgres seaweedfs
```

- `systemctl stop k3s`만 하면 파드 컨테이너가 계속 돈다. `k3s-killall.sh`는 k3s와 파드를 모두 멈추며 데이터는 지우지 않는다
- 실행 중 `umount: ... no mount point specified`, `Cannot find device ...`가 나와도 정상이다 (이미 없는 것을 지우려 한 것)
- 확인: `systemctl is-active k3s registry postgres seaweedfs`가 모두 `inactive`
- `k3s-uninstall.sh`는 클러스터를 지우는 명령이다. 단순 종료에 쓰지 않는다
