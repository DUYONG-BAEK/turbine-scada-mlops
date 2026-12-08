# MLOps 정리 및 로컬 구현 계획

> 작성일: 2026-12-02 (같은 날 0단계 EDA 결과와 발전량 예측 범위 확정 반영: 4-3·6·7장)
> 수정: 2026-12-03 SCADA 시각대 UTC 확정, 0단계 결과 고정 방법 추가 (6·7장) / 1단계 완료 (5·6장) / 2단계 완료 (5·6장)
> 수정: 2026-12-04 3단계 완료 (5·6장), 0단계 실행 환경·프로젝트 구조 정정 (7장) / windfc 0.2.0: 비정상 판정 기준 상수화, 설비용량 3,619 → 3,600kW, 수치 갱신 (5·6·7장) / 7장 "수치 읽는 법" 추가 (NMAE 의미, 이론값 두 종류, 오차 분해, 기준선의 역할, 고정값 요약)
> 수정: 2026-12-04 windfc 0.3.0 작성·검증, Airflow 설치·확인, 4단계 DAG 작성 / 4단계 완료 (5·6장)
> 수정: 2026-12-04 4단계 사전 결정: git·git-sync, 월 1회 재학습, 데이터 저장 위치와 근거, 재생 규칙, 데이터 공급(manifest), 처리 단위, 검증 실패 동작, 평가·등록 범위, 정답 비교, 설치 결정, 4단계 완료 기준 (5·6·7장)
> 수정: 2026-12-04 5단계 사전 결정: 운영 시작 4/1(첫 champion 수동 지정), 4/1부터 하루 1회 실행, 7일 대결 승격 규칙(6단계에서 앞당김), 기준선 = champion의 학습 데이터, API·Postgres·Grafana 범위, 시점 기준 검증 (5·6장) / windfc 0.4.0 작성·검증 (2026-12-05 호스트 통과, 5장) / 5단계 DB 설치·확인 (2026-12-05 호스트 통과, 5장)
> 수정: 2026-12-05 windfc 0.5.0 + 5단계 DAG 작성, 로컬 재생 확인 (틱 순서를 대결 채점 → 학습으로 수정, 5장) / 운영 시작을 4/1 → 9/1로 변경 (재생 시간 단축, 5장) / 운영 전 학습 없음(첫 학습 = 1~8월), windfc 0.5.1 `--first-train` (5장) / 재생 속도: 하루 2분 측정 → tick·LocalExecutor·간격 공급, windfc 0.5.2 (5장)
> 수정: 2026-12-07 0.5.2 호스트 재생 통과(운영 구간 66분, 실행 1번 12.8초) / 재생 속도 2: 5초 간격, tick이 도착한 날을 이어서 처리, windfc 0.5.3 (5장) / 0.5.3 호스트 재생 통과(운영 구간 12분, 하루당 5초, 5장) / 실행 단위 결정·DAG 설명·5단계 상태 갱신 (5·6장)
> 수정: 2026-12-07 CI/CD는 구현하지 않고 수동 절차로 (필요성·겪은 사례·절차, 5·6장) / API alias 확인 주기 10초·run_id 비교 결정, windfc 0.6.0 API·5단계 Grafana 작성, 로컬 확인 (5·6장) / 0.6.0 호스트 `stage5/verify.sh --reset` 통과 → 5단계 완료, 6단계 완료(롤백 확인, 수동 배포 절차) (5·6장)
> 수정: 2026-12-07 7단계 설계 결정(결정 대기로 멈춤 → Alertmanager → Airflow HITL, 주입 드리프트, Evidently 별도 서비스), 드리프트 서비스·기준값 분석 도구 작성, 로컬 확인 (5·6장) / 호스트 분석 2회: 재학습 신호 = 28일 풍속 몫 ≥ 12%p, Evidently는 참고 정보, 재학습이 주입 드리프트를 못 고친다는 결과 기록 (5·6장)
> 수정: 2026-12-07 windfc 0.7.0 (오차 원인 리포트, 판단 대기로 멈춤, `/metrics`·`/alerts`, `windfc_decision` HITL DAG, 공급기 주입), 드리프트 서비스 0.1.1, 7단계 설치·검증 스크립트 작성, 로컬 확인 (5·6장)
> 수정: 2026-12-08 0.7.0 호스트 `stage7/verify.sh natural --reset`·`inject --reset` 통과 → 7단계 완료 (5·6장)
> 수정: 2026-12-08 7단계 종료 정리: 6장 7단계 계획 대비 구현 결과, 지난 계획 문구(7단계 진단 컬럼, 7장 재학습 신호)에 변경 표시, 프로젝트 구조에 stage5·stage7·windfc_decision 추가 (5·6·7장)
> 수정: 2026-12-08 8단계 추가 (① 승격 규칙 보강 → ② 입력 보정). ① 설계 결정: 7일 유지, 개선폭 ≥ 0.5%p 그리고 일별 차이 순열 검정 p < 0.05 (검정 방법 비교 시뮬레이션 `stage8/sim_promotion.py`). windfc 0.8.0 작성, 로컬 확인 (5·6장)
> 수정: 2026-12-08 0.8.0 호스트: `stage5/verify.sh --reset`·`stage7/verify.sh natural --reset` 통과, `inject`는 검증 스크립트 버그(이전 재생의 판단 실행 기록과 run_id 충돌)로 실패 → `--reset`이 판단 실행 기록을 지우게 수정. 검증 시작 때 DAG가 쓰는 이미지 확인 추가 (`check_dag_images`). `analyze.sh` 순서 정정(자연 재생 직후) (5·6장)
> 수정: 2026-12-08 0.8.0 호스트 `stage7/analyze.sh`(재학습 시험: 더 나쁜 challenger 승격 0.7.0 규칙 6/13 → 새 규칙 0/13)·`stage7/verify.sh inject --reset` 통과 → 8단계 ① 완료. 승격 기준 0.5%p·0.05 유지 (5·6장)
> 수정: 2026-12-08 8단계 ② 입력 보정: 방법·적용 위치·켜는 방식을 짐작으로 고르지 않고 분석으로 정하기로 함. `stage7/analyze.py`에 보정 시험(7절) 추가, 가짜 데이터로 실행 확인 (5·6장)
> 수정: 2026-12-08 8단계 ② 호스트 분석 결과: 시험한 보정(이동 비율 7·14·28일, 칼만 2가지 × 항상/신호 뒤)이 모두 자연 재생을 망치거나 주입 2달 전체에서 보정 없음보다 나쁨 → **② 미채택, 8단계 완료** (5·6장)
> 목적: GS풍력발전 ML 엔지니어(MLOps) 포지션 대비 학습 + AWS 없이 오픈소스로 MLOps 스택을 직접 조립해 보기
> 환경: Rocky Linux 9 / 16코어 / 64GB RAM

---

## 1. MLOps 개요

**MLOps(Machine Learning Operations)**: ML 모델을 개발하는 데서 끝내지 않고, 실제 서비스에 배포하고 안정적으로 운영·개선하는 과정을 체계화한 방법론. DevOps를 ML에 맞게 확장한 개념이다.

### 왜 필요한가
- 노트북에서 잘 돌던 모델이 운영 환경에서는 재현되지 않음
- 입력 데이터 분포가 바뀌어 시간이 지날수록 성능이 떨어짐 (데이터/모델 드리프트)
- 어떤 데이터와 파라미터로 학습한 모델인지 추적이 어려움

### 전체 흐름
```
데이터 수집 → 전처리 → 학습 → 평가 → 배포 → 모니터링 → (성능 저하 시) 재학습 → …
```
이 순환을 **자동화하고 재현 가능하게 만드는 것**이 핵심이다.

### 성숙도 단계 (Google 기준)
| Level | 내용 |
|---|---|
| 0 | 학습부터 배포까지 사람이 수동으로 진행 |
| 1 | ML 파이프라인 자동화 → 지속적 학습(CT) 가능 |
| 2 | 파이프라인 자체에도 CI/CD 적용 → 완전 자동화 |

---

## 2. MLOps 구성 요소별 도구

| 파트 | 역할 | 대표 도구 |
|---|---|---|
| 데이터 버전 관리 | 데이터·모델 파일 버전 관리 | DVC, lakeFS |
| 데이터 품질 | 데이터 검증·테스트 | Great Expectations |
| 피처 스토어 | 학습·서빙 피처 일관성 유지 | Feast, Databricks Feature Store |
| 실험 추적·레지스트리 | 파라미터·지표 기록, 모델 버전 관리 | MLflow, Weights & Biases, ClearML |
| 오케스트레이션 | 파이프라인 스케줄링·실행 | Airflow, Prefect, Dagster, Kubeflow, Metaflow |
| 학습 인프라 | 분산 학습, 하이퍼파라미터 튜닝 | Ray, Optuna, Docker, Kubernetes |
| 서빙 | 모델 API 제공 | vLLM, SGLang, Triton, KServe, BentoML |
| 모니터링 | 드리프트·성능·인프라 감시 | Evidently, Arize, Fiddler, Prometheus + Grafana |
| 관리형 플랫폼 | 전 과정 통합 | AWS SageMaker, Google Vertex AI, Azure ML, Databricks |
| LLMOps 관측성 | LLM 트레이싱·평가·프롬프트 관리 | Langfuse, LangSmith, Opik |

### 2-1. 파트별 1·2위 (2026년 11월 기준)

> 오픈소스가 대부분이라 공식 점유율 통계는 거의 없다. 업계 평가, PeerSpot 마인드셰어(리뷰 플랫폼 내 관심도), 설치 기반을 종합한 추정치이며, 파트마다 기준이 다르다.

| 파트 | 1위 | 2위 | 비고 |
|---|---|---|---|
| 실험 추적 | MLflow | Weights & Biases | 오픈소스는 MLflow, 관리형은 W&B가 선두 |
| 데이터 버전 관리 | DVC | lakeFS | 2025년 11월 lakeFS가 DVC 인수 → 같은 회사 |
| 피처 스토어 | Feast | Databricks Feature Store | Tecton은 2025년 Databricks에 흡수됨 |
| 오케스트레이션 | Airflow | Prefect | Airflow 점유율 추정 65~70%+. Prefect가 2026년 7월 Dagster 인수 |
| 모델 서빙 | vLLM | NVIDIA Triton | 쿠버네티스 환경 기본값은 KServe |
| 모니터링 (상용) | Arize AI (22.9%) | Fiddler AI (18.1%) | PeerSpot 2026년 9월 기준. 오픈소스는 Evidently |
| 관리형 플랫폼 | SageMaker / Databricks | Azure ML | 클라우드 점유율로는 SageMaker, 마인드셰어로는 Databricks |
| LLMOps | Langfuse | LangSmith | Langfuse는 2026년 1월 ClickHouse에 인수됨 |

### 2-2. GitHub star 기준 (2026-11-30 확인)

| 파트 | 1위 | 2위 | 3위 |
|---|---|---|---|
| 실험 추적 | MLflow 28.7k | W&B 11.3k | ClearML 6.9k |
| 데이터 버전 관리 | DVC 16.0k | lakeFS 5.5k | – |
| 피처 스토어 | Feast 7.3k | Hopsworks 1.3k | – |
| 오케스트레이션 | Airflow 47.4k | Prefect 23.8k | Dagster 16.1k |
| ML 파이프라인 | Metaflow 10.3k | Kubeflow Pipelines 4.2k | – |
| 분산 처리 | Ray 44.2k | – | – |
| 모델 서빙 (LLM) | vLLM 96.9k | SGLang 37.1k | Triton 11.0k |
| 모델 서빙 (범용) | BentoML 8.9k | KServe 5.9k | – |
| 모니터링 | Arize Phoenix 12.1k | Evidently 8.1k | – |
| LLMOps | Langfuse 36.1k | Opik 23.3k | – |

**해석할 때 주의할 점**
- 비공개 소스 제품(LangSmith, SageMaker, Databricks, Fiddler)은 star 순위에 나오지 않는다.
- star 수는 실제 사용량과 다르다. Triton은 SageMaker 같은 플랫폼 내부에서 간접적으로 쓰이는 경우가 많다.
- Prefect와 Dagster를 합쳐도(약 39.9k) Airflow 하나보다 적다.
- vLLM이 전체 1위다. MLOps의 무게중심이 LLM 서빙 쪽으로 이동하고 있다는 신호다.

### 2-3. 2026년 주요 변화: 통합(consolidation)
- **Neptune.ai**: OpenAI에 인수된 뒤 2026년 3월 서비스 종료
- **DVC** → lakeFS 인수 (2025년 11월)
- **Tecton, Fennel** → Databricks 인수 (2025년)
- **Dagster** → Prefect 인수 (2026년 7월). 두 제품 모두 이름과 라이선스는 유지
- **Langfuse** → ClickHouse 인수 (2026년 1월)
- **Seldon** → TrueFoundry 인수 발표
- **MinIO 커뮤니티판**: 2025년 10월 Docker 이미지 배포 중단, 2026년 2월 저장소 아카이브(보안 패치 중단) → 새로 구축한다면 대체재 필요

---

## 3. LLMOps 정리

### Langfuse·Opik이 하는 일
**관측과 평가**를 담당한다. LLM 앱을 실행하는 역할은 하지 않는다.
- 트레이싱: 질문 → 프롬프트 → 응답 → 툴 호출, 지연 시간, 토큰 비용을 단계별로 기록
- 평가: LLM-as-a-judge, 사람 피드백
- 프롬프트 버전 관리, 평가용 데이터셋 관리

### LLM 앱 전체 구성
| 구성 요소 | 역할 | 대표 도구 |
|---|---|---|
| 모델 | 응답 생성 | Claude·GPT API, vLLM 직접 서빙 |
| 앱 프레임워크 | 체인·에이전트·툴 호출 구성 | LangChain/LangGraph, LlamaIndex |
| 벡터 DB (RAG를 쓸 때) | 문서 검색 | pgvector, Qdrant, Pinecone |
| 게이트웨이 (선택) | 모델 라우팅, 비용 제한 | LiteLLM |
| 가드레일 (선택) | 유해 출력·개인정보 차단 | Guardrails AI, NeMo Guardrails |
| 관측·평가 | 기록·품질 측정 | Langfuse, Opik, LangSmith (하나만 선택) |

```
사용자 → [앱 프레임워크] → [벡터 DB] → [게이트웨이] → [LLM] → 응답
                └──────────── 모든 단계를 기록 ────────────┘
                              ↓
                      [Langfuse / Opik]
```

### MLflow와의 관계
- **비슷한 점**: 기록하고 비교한다. MLflow가 "모델 실험"을 추적한다면 Langfuse는 "프롬프트 실험"을 추적한다.
- **다른 점**: MLflow는 주로 학습 단계에서 쓰고, Langfuse는 운영 단계에서도 실시간 트레이싱을 한다. 즉 **MLflow + 모니터링 도구**의 역할이다.
- MLflow 3.0부터 LLM 트레이싱과 프롬프트 버전 관리가 기본으로 들어가 경계가 흐려지는 중이다.

---

## 4. JD 기반 학습 포인트 (GS풍력발전 ML 엔지니어)

**핵심 메시지**: 모델 연구보다 **개발과 운영을 잇는 실무 역량**을 본다. 직접 설계 → 구현 → 운영까지 한 경험이 중요하다.

### 4-1. AWS·EKS 기반 MLOps (최우선)
- Docker, EKS(노드 그룹, IRSA 권한), ECR, S3
- 파이프라인: Airflow(MWAA) 또는 Kubeflow/Argo
- MLflow 레지스트리, **alias(champion/challenger) 기반 승인 체계**
- 서빙: FastAPI + K8s, KServe, 배치 추론과 실시간 추론의 차이
- CI/CD: GitHub Actions + Argo CD, 모델 교체 전략(블루/그린, 카나리, 섀도우), **롤백**
- 모니터링: Prometheus·Grafana, CloudWatch, Evidently
- Terraform 기초
- 설명할 수 있어야 할 것: "SageMaker 대신 EKS를 쓰는 이유"

### 4-2. 시계열 예측 운영 이슈 (차별화 포인트)
- **시점 누수(leakage)**: 예보 발표 시각 기준으로 그때 알 수 있었던 데이터만 사용해야 한다
- **백테스팅**: 랜덤 분할 대신 시간 순서 기반 검증(rolling/expanding window)
- **데이터 품질**: SCADA 결측·이상치, 출력 제한(curtailment) 구간 처리
- **재학습**: 주기적 재학습과 드리프트 기반 트리거 비교, 계절성
- **모델**: LightGBM·XGBoost가 실무 기본. 딥러닝(TFT, PatchTST)은 개념 수준

### 4-3. 재생에너지·VPP 도메인 (우대)
- 풍력 발전량 예측 구조: 기상 예보(NWP) → 허브 높이 풍속 보정 → 파워 커브 → 발전량
- 하루 전(day-ahead) 예측과 당일 예측의 차이
- VPP(가상발전소): 분산된 자원을 묶어 하나의 발전소처럼 운영·거래하는 개념
- 전력거래소 재생에너지 발전량 예측제도: 예측 오차율에 따라 정산금을 받는 구조. 평가 지표는 **NMAE(설비용량 기준 정규화 오차)** (최신 제도 변화는 별도 확인)
  - 20MW 이상 태양광·풍력이 하루 전에 발전량을 제출하고, 오차율 구간별로 kWh당 정산금을 받는다 (2022년 기사 기준 6% 이내 4원, 6~8% 3원). 2025년 6월 운영규칙 개정으로 정산 기준이 바뀌었으므로 현행 기준은 원문으로 확인한다
  - **제출은 하루 1번이지만 평가와 정산은 시간별이다.** 다음 날 24개 시간의 발전량을 내고, 시간마다 오차율 = |실제 − 예측| / 설비용량을 계산한다. 그 시간의 오차율이 기준 이내면 "그 시간 발전량 × 단가"를 받는다. 일 총량을 맞히는 제도가 아니다
  - 설비이용률 10% 미만인 시간은 오차율 산정과 정산에서 빠진다 → 바람이 약한 시간은 평가 대상이 아니다
  - 정산금이 발전량에 비례하므로 출력이 큰 시간을 맞히는 것이 수익에 더 중요하다
  - 실제로는 전력중개사업자(VPP)가 여러 발전소를 묶어 예측·제출·정산을 대행하는 경우가 많다
  - 제주 재생에너지 입찰제도는 하루 전 계획과 실제 발전량의 차이를 정산에 반영한다. 예측 오차가 "보상을 못 받는 것"에서 "비용"으로 바뀌는 방향
  - **전국(육지) 입찰제도**: 2024년 6월 제주 시범사업 이후 전국 확대가 계획됐지만(처음에는 2025년 말 목표) 계속 미뤄졌다. 2026년 9월 기준 육지 확대는 2027년 이후로 밀렸고 구체 일정은 미정이다. 구조는 제주와 같다(하루전시장 1시간 단위 + 실시간시장 15분 단위). 지금 육지에서 실제로 돌아가는 제도는 발전량 예측제도다
- 기업의 풍력 데이터 활용: ① 발전량 예측(시장·정산) ② O&M(SCADA 온도·진동 채널로 고장 예측, 파워 커브로 저성능 탐지, 요 정렬 오차 탐지) ③ 성능·자산 관리(가동률, 손실 발전량, 보증 파워 커브 검증) ④ 개발·입지 평가(풍황, 후류)

### 4-4. LLM·RAG (보조 업무)
- RAG 구조: 청킹 → 임베딩 → 벡터 검색 → 생성
- AWS 옵션: Bedrock, OpenSearch / pgvector
- 운영: Langfuse로 트레이싱하고 검색·응답 품질 평가

### 4-5. 면접 대비 질문
1. 파이프라인 아키텍처를 그려 보라 (각 구성 요소를 **왜** 선택했는지)
2. 새 모델은 어떤 승인 기준으로 교체했고, 롤백은 어떻게 했나
3. 운영 중 성능 저하의 원인(데이터/모델/시스템)을 어떻게 찾았나
4. 모델 개발자의 코드를 운영 가능한 형태로 바꿀 때 무엇을 고쳤나

---

## 5. 로컬 구현: AWS → 오픈소스 대체 구성

> EKS는 쿠버네티스 컨트롤 플레인을 AWS가 대신 관리해 주는 서비스일 뿐, K8s API는 같다. 따라서 k3s로도 같은 작업 방식을 경험할 수 있다.

| AWS | 로컬 대체 | 로컬에서 겪을 수 없는 것 |
|---|---|---|
| EKS | k3s (단일 노드 K8s) | 관리형 컨트롤 플레인, Karpenter, ALB 연동 |
| ECR | 로컬 레지스트리 (registry:2) | 이미지 스캔, IAM 권한 |
| S3 | SeaweedFS (S3 호환) | 버킷 정책, 수명 주기 규칙 |
| RDS | PostgreSQL | 자동 백업, Multi-AZ |
| MWAA | Airflow (Helm, KubernetesExecutor) | 관리형 업그레이드 |
| SageMaker 실험·레지스트리 | MLflow (Postgres + SeaweedFS) | – |
| SageMaker 엔드포인트 | FastAPI + K8s Deployment | 오토스케일링 엔드포인트 |
| CodePipeline | 수동 절차 (GitHub Actions + Argo CD는 구현하지 않음, 5장 "CI/CD 결정") | – |
| CloudWatch | Prometheus + Grafana | – |
| SageMaker Model Monitor | Evidently | – |
| IAM/IRSA | ServiceAccount + Secret | IAM 역할 연동 |
| VPP·BI 연계 | 예측 결과 → Postgres → Grafana | – |

**선택 이유와 메모**
- **SeaweedFS**: MinIO 커뮤니티판이 단종되어 대체. S3 API가 같아서 MLflow 설정은 거의 동일하다.
- **컨테이너**: 실행은 k3s 내장 containerd, 빌드는 Rocky 기본 도구인 podman → 로컬 레지스트리로 푸시. Docker CE는 설치하지 않는다.
- **리소스**: 전체 스택 예상치 RAM 8~10GB. 서버가 64GB라 여유가 충분하다.
- **배치 (1단계)**: 레지스트리·SeaweedFS·Postgres는 **k3s 밖**에 podman quadlet(systemd 서비스, host 네트워크)으로 띄운다.
  - 이유: ECR·S3·RDS가 EKS 클러스터 밖의 관리형 서비스인 구조와 같다. k3s를 지우고 다시 설치해도 MLflow 기록·모델 파일이 남는다
  - 대가: 이 셋을 K8s 매니페스트로 관리하는 경험은 빠진다 (MLflow·Airflow·서빙에서 충분히 함)
  - 파드는 `infra` 네임스페이스의 셀렉터 없는 Service + EndpointSlice(호스트 IP)로 접속한다: `postgres.infra.svc.cluster.local:5432`, `http://s3.infra.svc.cluster.local:8333`. 파드 안의 `localhost`는 파드 자신이라 호스트 서비스에 닿지 않는다
  - 이미지 이름은 `localhost:5000/...`. 이미지를 받는 주체는 호스트의 containerd라서 localhost가 맞다 (`/etc/rancher/k3s/registries.yaml`에 http 미러 등록)
  - 자격증명은 `/etc/mlops/*.env`(root 600)에 두고, 클러스터에는 `infra` 네임스페이스 Secret으로 넣는다 (IAM/IRSA 대체)
  - S3 호환 저장소 주의: 최신 AWS CLI·SDK의 기본 체크섬 헤더가 거부될 수 있어 `AWS_REQUEST_CHECKSUM_CALCULATION=when_required`를 쓴다 (2단계 MLflow의 boto3도 같음)
  - 디버깅 주의: 호스트에 별도 containerd의 `/bin/ctr`이 있어 k3s가 `ctr` 링크를 만들지 않았다. k3s 쪽 이미지·컨테이너는 `k3s ctr` 또는 `crictl`로 본다 (`ctr`은 다른 containerd를 봄)

### 1단계 구성 내역 (`stage1/`, 호스트 192.168.1.6에 설치)
| 서비스 | 이미지 | 포트 (host 네트워크) | 데이터 | systemd 유닛 |
|---|---|---|---|---|
| 레지스트리 | `registry:2` | 5000 (인증 없음) | `/srv/mlops/registry` | `registry` |
| Postgres | `postgres:17` | 5432 | `/srv/mlops/postgres` | `postgres` |
| SeaweedFS | `chrislusf/seaweedfs:4.52` | 8333(S3). 내부용 9333·8080·8888(+gRPC 19333·18080·18888)도 모든 인터페이스에서 열림 | `/srv/mlops/seaweedfs/data` | `seaweedfs` |
| k3s | v1.37.2+k3s1 (containerd 2.3.7) | 6443 등 | `/var/lib/rancher/k3s` | `k3s` |

- 설정 파일: quadlet `/etc/containers/systemd/*.container`, podman 레지스트리 허용 `/etc/containers/registries.conf.d/50-mlops-local.conf`, k3s 미러 `/etc/rancher/k3s/registries.yaml`, kubeconfig `/etc/rancher/k3s/k3s.yaml`
- 자격증명: `/etc/mlops/postgres.env`, `/etc/mlops/s3.env` (root 600, 처음 설치 때 무작위 생성), SeaweedFS 계정 파일 `/srv/mlops/seaweedfs/s3.json`. 클러스터에는 `infra` 네임스페이스 Secret `pg-credentials`, `s3-credentials`
- 방화벽: firewalld 켜져 있음(확인함). trusted zone에 10.42.0.0/16, 10.43.0.0/16(파드·서비스 대역), LAN 인터페이스 `ens18`은 public zone이라 위 포트는 LAN에 열리지 않는다. 호스트에는 Docker도 있다(docker zone, `docker0`)
- 운영: 로그 `journalctl -u <유닛>` 또는 `podman logs <이름>`, 재시작 `systemctl restart <유닛>`. 설치 스크립트는 다시 실행해도 된다 (자격증명은 유지)
- 재설치: `k3s-uninstall.sh`는 클러스터만 지우고, 클러스터 밖의 세 서비스와 `/srv/mlops` 데이터는 남는다

### 2단계 구성 내역 (`stage2/`)
- 검증 결과(2026-12-03): S3 자격증명 없는 파드에서 run → 모델 등록 → `champion` alias → 로드·예측 성공. Postgres `runs`에 FINISHED, SeaweedFS에 `artifacts/1/<run_id>/artifacts/smoke.txt`와 `artifacts/1/models/m-…/artifacts/MLmodel`이 생김. MLflow 3에서는 모델이 run 폴더가 아니라 실험 아래 `models/<model_id>/`에 저장된다
- 설치까지 3번 실패하고 고쳤다 (아래 설계 메모의 sudo PATH, DB 드라이버, 서버 job OOM)

| 항목 | 값 |
|---|---|
| 이미지 | `localhost:5000/mlflow:3.18.0` (`stage2/Containerfile`: python:3.12-slim + mlflow + psycopg2-binary + boto3, 설치 목록은 이미지 안 `/opt/pip-freeze.txt`) |
| k8s | 네임스페이스 `mlflow`, Deployment `mlflow`(1개, Recreate), Service `mlflow:5000` (ClusterIP) |
| tracking URI (클러스터 안) | `http://mlflow.mlflow.svc.cluster.local:5000` |
| run·레지스트리 | Postgres DB `mlflow`, 같은 이름의 전용 role (슈퍼유저와 분리). 비밀번호 `/etc/mlops/mlflow.env`(root 600) → Secret `mlflow/mlflow-db` |
| 아티팩트·모델 | `s3://mlflow/artifacts` (SeaweedFS). S3 자격증명은 1단계 `/etc/mlops/s3.env` 재사용 → Secret `mlflow/mlflow-s3` |
| UI | `k3s kubectl -n mlflow port-forward svc/mlflow 15000:5000` → `http://localhost:15000` (호스트 5000은 레지스트리가 사용 중) |

**설계 선택**
- **공식 이미지 대신 직접 빌드**: `ghcr.io/mlflow/mlflow` 기본 이미지에는 Postgres 드라이버와 boto3가 없다. 직접 빌드하면서 podman → 로컬 레지스트리 → k3s pull 경로도 함께 쓴다
- **아티팩트 프록시(`--artifacts-destination`)**: 클라이언트는 `mlflow-artifacts:/` 경로로 서버를 거쳐 읽고 쓴다. 학습·서빙 파드에는 tracking URI만 주면 되고 S3 자격증명은 MLflow 서버에만 둔다 (IRSA로 서버 역할에만 S3 권한을 주는 구조와 비슷). 대가: 큰 아티팩트는 서버를 거쳐 느리다. LightGBM 모델은 작아서 문제없다
- **`--allowed-hosts`**: MLflow 3.5+는 Host 헤더를 검사하고 기본 허용은 localhost·사설 IP뿐이라 서비스 DNS 이름(`mlflow.mlflow.svc.cluster.local:5000`)이 거부된다. 서비스 이름과 localhost만 허용한다. `/health`는 검사에서 빠지므로 프로브는 영향 없음
- **DB 스키마**: 첫 기동 때 서버가 테이블을 만든다. 버전을 올릴 때는 `mlflow db upgrade`를 먼저 실행하고 재시작한다 (구·신 버전 혼용 불가 → Recreate 전략)
- **DB 드라이버 명시(`postgresql+psycopg2://`)**: SQLAlchemy 2.1부터 `postgresql://`의 기본 드라이버가 psycopg2에서 psycopg(3)로 바뀌었다. MLflow 3.18이 SQLAlchemy 2.1.9를 설치해서 첫 배포 때 `No module named 'psycopg'`로 기동에 실패했다. URI에 드라이버를 적어 라이브러리 기본값에 의존하지 않는다
- **서버 job 기능 끔(`MLFLOW_SERVER_ENABLE_JOB_EXECUTION=false`)**: MLflow 3.x는 DB backend가 있으면 이 기능이 기본으로 켜진다. job 함수마다 Huey consumer 프로세스와 runner 프로세스가 따로 떠서, 메모리 제한 2Gi에서 기동 몇 초 만에 OOMKilled → CrashLoop이 됐다. 이 프로젝트는 GenAI 평가 같은 서버 job을 쓰지 않는다. 증상은 클라이언트 연결 시간 초과(재시작 중에는 연결 거부)로 나타나 처음에는 네트워크 문제처럼 보였다(`stage2/netdiag.sh`로 구분)
- **install.sh는 매번 `rollout restart`**: Secret만 바뀌면 파드가 재시작되지 않아 새 값이 반영되지 않는다
- **sudo 주의**: Rocky의 sudo `secure_path`에는 `/usr/local/bin`(k3s 설치 위치)이 없어서 `sudo stage2/*.sh`에서 `k3s`를 못 찾았다. `common.sh`에서 PATH에 추가한다
- **S3 체크섬**: 1단계와 같이 `AWS_REQUEST_CHECKSUM_CALCULATION`·`AWS_RESPONSE_CHECKSUM_VALIDATION=when_required`
- **검증(`verify.sh`)**: S3 자격증명이 없는 파드에서 run 기록 → 모델 등록 → `champion` alias → alias로 로드·예측(`smoke.py`). 이후 호스트에서 Postgres `runs`·`registered_model_aliases` 테이블과 SeaweedFS 객체를 직접 조회한다. 실행할 때마다 실험 `stage2-smoke`에 run과 모델 버전이 하나씩 늘어난다

### 3단계 구성 내역 (`stage3/`)
- 0.1.0 검증 결과(2026-12-04): `verify.sh` 통과. 컨테이너로 다시 만든 병합 CSV·3시간 테이블·기준선 결과·LightGBM 결과 6개 파일이 0단계와 바이트 단위로 같다. 1~11월로 학습해 저장한 모델을 다시 불러 12월을 예측한 결과(248구간)가 0단계 expanding 12월 fold의 `p_lgbm`과 같다. 빌드는 39초
- 위치: 단계별 스크립트는 호스트 `/data/stage/stage1~3`, 0단계 프로젝트(데이터·정답 파일)는 `/data/mlops`

| 항목 | 값 |
|---|---|
| 이미지 | `localhost:5000/windfc:0.2.0` (`python:3.13.9-slim-trixie` + libgomp1, 설치 목록은 이미지 안 `/opt/pip-freeze.txt`). 0.1.0 코드는 `/data/stage/stage3-0.1.0`에 보관 |
| 패키지 | `windfc`: `merge`(전처리 1: 10분 병합), `table`(전처리 2: 3시간 테이블), `evaluate`(기준선·LightGBM 월별 fold 평가), `model`(피처·학습·추론, `train`·`predict` 명령), `common`(설비용량 등 공유 상수) |
| 실행 | `python -m windfc <merge\|table\|evaluate\|train\|predict>`. 경로 기본값은 0단계와 같은 상대 경로(`archive/`, `reports/`)이고 컨테이너 작업 폴더는 `/work` |
| 모델 파일 | LightGBM 텍스트 형식(`save_model`). 피처 이름이 파일에 들어 있어 추론 때 이것으로 컬럼을 고른다 |
| 패키지 버전 | 0단계 개발 컨테이너의 `pip freeze`에서 실행에 필요한 7개만 같은 버전으로 고정 (numpy 2.5.5, pandas 3.1.1, lightgbm 4.7.0, scipy 1.18.1 등). lightgbm 의존성 narwhals는 고정하지 않았고 2.30.0이 설치됨(개발 환경과 같음) |

**설계 선택**
- **병합을 `eda.py`에서 분리**: 학습 데이터의 원천이 EDA 스크립트에서 나오던 구조를 고쳤다. 병합 경로(SCADA 로드, 비정상 판정, ERA5·GFS 10분 보간, 저장)만 옮기고 EDA 출력·그래프·Open-Meteo 진단 다운로드는 뺐다. 실행 이미지에 matplotlib·requests가 필요 없다. 시각대는 `SCADA_UTC_OFFSET_H = 0` 상수만 쓰고 자동 추정 코드는 옮기지 않았다
- **중간 결과는 파일로 넘긴다**: 병합 CSV는 소수 넷째 자리로 반올림해 저장되고 테이블은 그 값을 읽어 평균을 낸다. 메모리로 바로 넘기면 끝자리가 달라진다. 4단계 Airflow 태스크도 파일로 주고받는 구조라 그대로 둔다
- **기준선 코드 중복 제거**: `baselines_3h.py`와 `train_lgbm_3h.py`에 복사돼 있던 기준선·지표 코드를 `evaluate.py` 하나로 합쳤다. `reports/baseline/`(기준선만)과 `reports/lgbm/`(기준선 + LightGBM) 두 결과를 예전과 같은 형식으로 만든다
- **평가와 운영이 같은 함수를 쓴다**: 학습 행 선택(`trainable`), 피처(`feature_cols`), 학습(`fit`), 예측(`predict_kw`)을 `model.py`에 두고 `evaluate`와 `train`·`predict`가 함께 쓴다. 12월 fold 비교가 성립하는 이유이고, 학습·서빙 불일치를 막는다
- **MLflow 연동은 4단계로**: 3단계 완료 기준이 "결과 동일"이라 바꾸는 범위를 줄였다. 모델은 파일로 저장한다
- **실행 방식**: 3단계 검증은 `podman run`. k3s Job은 4단계에서 Airflow KubernetesExecutor와 함께 쓴다
- **검증 작업 폴더**: `verify.sh`는 원본 폴더를 마운트하지 않고 입력 3개만 `/var/tmp/stage3-verify.*`로 복사해 `:Z`로 마운트한다. 원본의 SELinux 라벨이나 결과 파일이 바뀌지 않는다
- **slim 이미지 + libgomp1**: LightGBM 리눅스 휠은 OpenMP 런타임을 시스템에서 찾는다. 개발 컨테이너(`python:3.13.9` 전체 이미지)와 OS 계열(Debian 13)을 맞췄고 결과도 같았다
- **사전 확인**: 코드를 옮기기 전에 개발 컨테이너에서 0단계 스크립트 3개(테이블·기준선·LightGBM)를 다시 실행해 기존 결과와 같음을 확인했다(`cmp`). 정답 파일이 지금 환경에서 재현되는지 먼저 봐야 차이가 나도 원인(리팩터링 vs 환경)을 가를 수 있다

**4단계로 넘기는 것**
- ~~비정상 판정 기준이 입력 데이터에서 계산된다~~ → 0.2.0에서 상수로 고정 (아래)
- `predict`는 지금 3시간 테이블을 입력으로 받는다. 5단계 배치 예측은 그날 GFS 회차에서 바로 피처를 만들어야 하므로 `table.gfs_features`를 회차 단위로 쓰는 경로가 필요하다

#### windfc 0.2.0 변경 (2026-12-04)
4단계에서 데이터를 하루치씩 넣기 전에, 데이터에 따라 움직이던 정의 두 개를 고정했다.

| 항목 | 0.1.0 (= 0단계) | 0.2.0 | 이유 |
|---|---|---|---|
| 비정상 판정 기준 (`merge.ABN_*`) | 입력 데이터에서 매번 계산: 관측 최대 출력, 출력 > 10kW 풍속의 하위 1% | 2018년 전체로 계산한 값을 같은 float로 고정: `ABN_CAP_KW = 3618.73291015625`, `ABN_CUT_IN_MS = 3.249346766471858` | 하루치씩 넣으면 기준이 날마다 바뀜 (약풍일은 저출력 문턱이 내려가고, 종일 정지한 날은 cut-in이 NaN이 되어 정지를 못 잡음). 판정은 학습 행 선택·평가·7단계 원인 분류에 쓰이므로 정의가 움직이면 안 된다 |
| 평가용 설비용량 (`common.CAP_KW`) | 3,619kW (관측 최대 3,618.7을 반올림) | **3,600kW** | 데이터의 이론 출력 곡선(`Theoretical_Power_Curve`)이 3,600에서 평평함(5,454스텝) → 명판 정격 3,600kW로 판단. 예측제도도 등록 설비용량을 분모로 쓴다. MLflow 기록이 쌓이기 전(4단계 직전)이라 다시 계산할 대상이 0단계 결과뿐이다 |

- 판정 기준을 사양값(3,600kW / cut-in 3.0 m/s)으로 바꾸지는 않았다. 정지 문턱이 4.25 → 4.0 m/s로 바뀌어 비정상 판정과 EDA 수치(2,425스텝, 이벤트 247개)가 달라진다. 판정 규칙을 바꿀 근거가 생긴 게 아니므로 정의를 그대로 고정만 했다
- 그래서 설비용량이 두 개다: 판정용 3,618.7(0단계 정의 유지)과 평가·모델용 3,600(명판). 코드 주석에 구분해 적었다
- 0단계 스크립트(개발 컨테이너)는 3,619 상태로 고정 보관한다. 이후 기준 코드는 `windfc`다
- **검증 (`verify.sh`, 통과)**: ① 병합 CSV·3시간 테이블·기준선 예측이 0단계와 바이트 동일 (판정 상수가 정확하다는 증명. 기준선 예측은 설비용량을 쓰지 않음) ② 기준선 NMAE%_all·normal = 0단계 값 × 3619/3600 (반올림 오차 0.011 이내, 표본 수 동일) → 바뀐 것이 분모뿐임을 확인 ③ 저장·로드한 모델의 12월 추론 = 이번 평가의 12월 fold ④ ①~③ 통과 시 결과를 새 기준으로 저장 → `/data/mlops/ref/windfc-0.2.0/` (`reports/`, `evaluate.log`). 다음 실행부터는 이 기준과 바이트 비교
- 음성 대조(가짜 데이터): 설비용량을 3,590으로 넣거나 판정 상수를 바꾸면 해당 검사가 실패하고 기준을 저장하지 않음. 단, 판정 상수의 아주 작은 차이는 그 사이 값이 데이터에 없으면 결과에 드러나지 않는다 (판정 결과를 비교하는 검사라서)

| 주요 수치 (expanding) | 0단계 (3,619) | 0.2.0 (3,600) |
|---|---|---|
| 기준선 GFS+풍향 NMAE%_all | 18.81 | 18.91 |
| LightGBM NMAE%_all | 16.28 | 16.36 |
| LightGBM − 기준선 | -2.53%p | -2.55%p |
| LightGBM hit8% | 29.2 | 29.15 |
| 정산금 LightGBM / 기준선 (원) | 7,281,264 / 6,683,771 (+9%) | 7,265,291 / 6,607,113 (+10%) |

### 4단계 설계 결정 (2026-12-04)
| 항목 | 결정 | 근거 |
|---|---|---|
| 코드 관리·DAG 배포 | git 사용. 저장소 `github.com/DUYONG-BAEK/turbine-scada-mlops`, DAG는 git-sync로 클러스터에 넣는다 | DAG 파일을 클러스터에 넣는 일반적인 방식이다. 6단계 CI/CD도 git 저장소에서 시작하므로 지금 시작한다 |
| 재학습 주기 | 월 1회. 학습 데이터는 전월 말까지 누적된 전체. 학습 데이터가 3개월 미만이면 건너뛴다(`evaluate`의 "학습 최소 3개월"과 같은 함수로 판정) | 학습 구간이 0단계 expanding fold와 같아진다 → 4~12월에 등록된 모델 9개의 해당 월 예측을 `ref/windfc-0.2.0/`과 비교할 수 있다. 0단계 평가도 월 단위다 |
| 데이터 저장 위치 | 파이프라인 데이터(일별 원본, 병합 CSV, 3시간 테이블, 평가 결과)는 SeaweedFS에 CSV로. Postgres는 5단계 예측 결과와 7단계 일별 요약용 | 아래 |

- "월 1회"는 **데이터 날짜 기준**이다. 재생은 1년치를 몇 시간 안에 흘려보내므로 실제 시계 기준 월 스케줄로는 맞지 않는다. 아래 "데이터 공급"의 틱 날짜가 그 달의 마지막 날이면 학습한다

**재생 규칙 (2026-12-04)**
- **프로젝트 시계는 날짜 단위로 하루씩 간다.** 그날의 데이터가 없으면 그날은 넣지 않는다. 다음 날짜의 데이터를 당겨 넣지 않는다
  - 원천별로 따로 판단한다. GFS는 365회차가 모두 있고, 누락은 SCADA에 있다(32구간, 장기 공백 3개 안에는 하루 전체가 없는 날이 있다). SCADA가 없는 날에도 GFS 회차는 들어간다
  - 일부만 있는 날은 있는 10분 행만 넣는다. 0단계의 1년치 파일에도 같은 공백이 있으므로 정답(ref)과 비교할 수 있다
- **ERA5는 해당 시각이 지나면 바로 공개된다고 가정한다.** 실제로는 며칠 늦게 공개되지만 토이 프로젝트라 단순화한다. ERA5는 사후 진단에만 쓰고 예측 입력이 아니므로, 이 가정으로 시점 누수가 생기지는 않는다
- **S3 계정**: 1단계 S3 계정(`/etc/mlops/s3.env`)을 파이프라인 파드에도 그대로 쓴다. 실제 서비스가 아니라서 권한 분리는 하지 않는다. 아래 "대가"의 전용 계정은 만들지 않는다

**저장 위치 근거**
- **결과 재현**: 병합 CSV는 소수 넷째 자리로 반올림해 저장되고, 3시간 테이블은 그 값을 읽어 평균을 낸다. Postgres 컬럼 타입이나 Parquet로 바꾸면 끝자리가 달라져 0단계 결과(ref)와 바이트 비교를 할 수 없다. 3단계에서 "중간 결과는 파일로 넘긴다"고 정한 것과 같은 이유다
- **windfc 변경 최소화**: windfc는 이미 CSV 파일 경로로 입출력한다. DB 입출력을 넣으면 3단계에서 검증한 코드를 크게 바꿔야 한다
- **역할 분리**: 원천·중간 데이터는 객체 저장소에, 조회와 대시보드에 쓰는 작은 결과는 DB에 둔다. AWS의 S3(데이터 레이크) + RDS 구조와 같고, Grafana는 Postgres를 바로 읽는다
- **크기**: 1년이 52,560행(10분)이라 학습할 때마다 전체를 다시 읽어도 부담이 없다. DB의 부분 조회·인덱스 이점이 필요 없다
- **Parquet를 쓰지 않는 이유**: 타입 보존·압축이 장점이지만, 데이터가 작고 정답 파일이 CSV라 비교가 단순한 쪽을 택했다
- **대가**: 학습 파드도 S3를 읽고 써야 한다. 2단계의 "S3 자격증명은 MLflow 서버에만" 원칙과 충돌한다. 실제 서비스라면 데이터 버킷에만 권한이 있는 계정을 따로 만들겠지만, 이 프로젝트에서는 1단계 계정을 그대로 쓴다 (위 "재생 규칙")

**데이터 공급: 공급기 + 도착분 목록(manifest) + 도착 트리거**
- 역할을 둘로 나눈다. **공급기**는 바깥 세상 역할로, 하루치 파일을 SeaweedFS 수신 폴더에 떨어뜨린다. **파이프라인**은 도착에 반응할 뿐 지금이 2018년인지 모른다. 2018년 데이터가 끝나면 공급기가 멈추고 파이프라인은 기다리기만 한다 (끝을 따로 처리하지 않음)
- **틱 X** = "X일이 끝난 시점". 틱 X에 들어오는 것: GFS X일 12 UTC 회차(X+1일 예보), X일 SCADA, X일 ERA5. 틱 범위는 2017-12-31(GFS만) ~ 2018-12-31(GFS 없음)의 366틱
- **공급기는 틱마다 manifest를 반드시 하나 보낸다.** 데이터가 하나도 없는 날도 보낸다. 내용은 날짜와 원천별 행 수 (예: `date=2018-01-27, gfs=9스텝, scada=0행, era5=24행`)
  - 이유: 도착 트리거는 아무것도 오지 않으면 실행되지 않는다. 그러면 ① "오늘 SCADA가 안 왔다"를 알 수 없고 ② 월말 데이터가 비어 있는 달에는 재학습 판단이 밀린다. manifest가 날짜를 진행시키는 신호가 되고, 데이터는 당겨 넣지 않는다
  - 공급기는 이미 받은 CSV(`T1.csv`, GFS·ERA5 원본)를 날짜로 잘라 재생한다. 실제 다운로드(`fetch_run`)는 쓰지 않는다 (2019년 이후 데이터를 추가할 계획이 없음)
- **파이프라인은 실행될 때마다 "아직 처리하지 않은 날짜를 날짜 순서대로 모두 처리"한다.** manifest가 연달아 와서 실행 한 번에 여러 날이 묶여도 빠지는 날이 없다. 같은 날짜를 다시 처리해도 결과가 같게 만든다. 처리한 마지막 날짜는 S3에 기록한다
- 시각 주의 (5단계로 넘김): 틱 X는 X+1일 00 UTC라서 SCADA X일 전체가 보인다. 하루 전 예측 원칙을 지키려면 5단계 배치 예측(X+1일 대상)은 X일 12 UTC까지의 SCADA만 써야 한다 (persistence 기준선이 X일 09~12 UTC를 씀)

**처리 단위: 수집·검증은 하루씩, 병합·테이블은 학습할 때 누적 전체로 다시 계산**
- 하루씩 병합하면 ERA5 1시간 값을 10분으로 보간할 때 다음 날 00시 값이 필요해 날짜 경계 값이 정답과 달라진다
- 1년이 5만 행이라 전체를 다시 계산해도 부담이 없다. 증분 처리는 필요해지면 도입한다
- S3에는 원천별·날짜별로 쌓는다 (예: `raw/scada/2018-01-27.csv`). 학습 때 이어 붙여 `merge` → `table` 입력 형식으로 만든다

**검증 실패 시 동작**
- 구조 오류는 실패로 처리한다: 컬럼 누락, 10분 격자 이탈, 값 범위 밖(EDA 확인 사실 기준: 6장), GFS 회차당 스텝 수 불일치
- 결측·NaN은 기록만 하고 통과시킨다: SCADA 0행이나 일부만 있는 날, GFS NaN(2018-05-07 21 UTC 행). 2018년 데이터에 이미 있는 상태라 실패로 처리하면 재생이 1월 26일에 멈춘다
- 검증은 데이터를 고치지 않는다. 고치면 정답과 달라지고, 결측 구간은 테이블의 "18스텝이 다 있는 구간만" 규칙이 이미 걸러 낸다
- 어떤 날짜에서 실패하면 그 뒤 날짜도 처리하지 않는다 (날짜 순서 처리). 고친 뒤 다시 실행하면 그 날짜부터 이어간다

**평가와 등록 범위**
- 매월 학습한 모델은 MLflow에 항상 등록하고 `challenger` alias만 붙인다. `champion` 승격 규칙은 6단계에서 만들고, 5단계 시작 전에는 `champion`을 수동으로 지정한다 (→ 승격 규칙은 5단계로 앞당김: 아래 "5단계 설계 결정")
- 학습 시점에는 새 모델의 성적을 평가할 데이터가 아직 없다. 그래서 "평가" 태스크는 **직전 버전이 지난달을 얼마나 맞혔는지 vs 기준선**을 계산해 기록한다. 이 값은 0단계 expanding fold의 그 달 값과 같아야 한다. 첫 모델(4월용)은 직전 버전이 없으므로 건너뛴다
- 함께 기록: 학습 데이터 기간, 행 수, 입력 테이블 파일의 해시 (어떤 데이터로 학습한 모델인지 추적)
- 마지막 틱(12-31)에서 학습하는 10번째 모델(2018년 전체로 학습)은 정답에 대응하는 결과가 없어 비교하지 않는다

**정답 비교 (완료 기준): DAG 밖의 검증 스크립트 `stage4/verify.sh`**
- 정답(`ref/windfc-0.2.0/`)은 테스트용이다. 실제 운영 파이프라인에는 정답이 없으므로 DAG 안에 넣지 않는다
- 실행하면 그 시점까지 쌓인 것을 한꺼번에 정답과 비교한다. 개발 중에는 며칠만 흘려보내고 바로 확인하고, 매월 학습 뒤에도 같은 스크립트를 쓴다
  - 데이터 (매일 확인 가능): 원천별 누적 파일 = 원본 파일의 같은 기간. 날짜 밀림·누락·중복을 잡는다
  - 테이블: 다시 계산한 테이블의 지난 날짜 행 = 정답 `table_3h.csv`의 같은 행
  - 모델 (매월 확인 가능): 4~12월용 모델 9개의 해당 월 예측 = 정답 expanding의 `p_lgbm`, 평가 태스크가 기록한 지표 = 정답 지표
  - manifest: 데이터가 없는 날에도 manifest가 있고, 행 수가 원본과 같다

**설치 결정**
- git-sync: 공개 저장소라 인증 없음. 브랜치 `main`, Airflow에는 저장소의 `dags/` 폴더만 연결한다
- 저장소 구조: `docs/`(이 문서), `stage0/`(0단계 스크립트 4개), `stage1/`~`stage4/`, `dags/`. 데이터(`archive/`, `reports/`, `ref/`, CSV), 자격증명, 작업 노트북은 넣지 않는다. 노트북은 출력 셀에 데이터가 남을 수 있고 0단계 결과는 스크립트로 재현되기 때문이다. Kaggle 데이터도 다시 배포하지 않는다
- executor: KubernetesExecutor (계획대로). 태스크마다 Airflow 워커 파드 + windfc 파드 2개가 뜨는 대가를 감수하고 K8s 운영 경험을 얻는다
- 태스크는 KubernetesPodOperator로 windfc 이미지를 띄워 `python -m windfc ...`를 실행한다. Airflow 이미지와 ML 의존성을 분리하고 3단계 실행 방식을 그대로 쓴다
- 파드 간 파일 전달: windfc 이미지 안의 작은 래퍼가 S3에서 입력을 받아 파드 폴더(`/work`)에 놓고, windfc를 실행한 뒤 결과를 S3에 올린다. 3단계에서 검증한 windfc 본체는 바꾸지 않는다
- 공급기: Airflow DAG로 만들고 파이프라인 DAG는 공급기의 산출물(Asset)에 반응한다. 수동 실행이며 "며칠치를 보낼지"를 값으로 받는다 (개발 중에는 며칠, 다 되면 366일치)
- Airflow 메타DB는 기존 Postgres에 전용 DB·role을 만든다 (2단계 MLflow와 같은 방식)
- 로그는 SeaweedFS로 원격 저장한다. 작업이 끝나면 파드와 함께 로그가 지워지기 때문이다
- windfc에 `mlflow-skinny`를 넣어 0.3.0으로 올린다. 고정한 7개 패키지 버전이 그대로인지 확인하고 3단계 `verify.sh`를 다시 실행한다

### windfc 0.3.0 (2026-12-04, 검증 통과)
4단계 파이프라인 명령을 추가했다. 0.2.0의 `merge`·`table`·`evaluate`·`model`은 바꾸지 않았다.

| 명령 | 하는 일 | 저장소 |
|---|---|---|
| `feed --days N` | 공급기. 원본을 틱별로 잘라 `landing/<날짜>/`에 보내고 manifest를 쓴다. 이어서 보낼 틱은 이미 있는 manifest로 정한다 | 직접 |
| `ingest --stop-at-month-end --result <json>` | 미처리 날짜를 날짜 순서대로 검증 → `raw/`. 결과 JSON(`train_until` 등)은 Airflow XCom으로 넘긴다 | 직접 |
| `prepare --until D` | `raw/`를 D 전날까지 이어 붙여 merge → table, 결과를 `train/D/`에 올림 | 직접 |
| `train --until D --model …` | 0.2.0 그대로 | `s3run`으로 감쌈 |
| `register --model … --until D` | MLflow 등록 + `challenger`, 끝나면 `state/train.json` | `s3run`으로 감쌈 |
| `evaluate-prev --until D` | 직전 버전(until = D의 한 달 전)의 지난달 성적을 기준선과 함께 직전 버전 run에 기록 | `s3run`으로 감쌈 |

- **저장소**: 환경변수 `WINDFC_STORE`. 기본 `s3://windfc`(엔드포인트·자격증명은 표준 `AWS_*` 환경변수), `file:///경로`는 호스트 확인·테스트용
- **키 구조**: `source/`(원본, 공급기만 읽음), `landing/<날짜>/{scada,gfs,era5}.csv, manifest.json`, `raw/<원천>/<날짜>.csv`, `validation/<날짜>.json`, `state/ingest.json`(적재 완료 날짜), `state/train.json`(등록 완료 학습 기준일), `train/<until>/`
- **바이트 보존**: 공급기는 원본 줄을 그대로 옮기고(하루치 = 원본 헤더 + 그날 줄), `prepare`는 헤더 하나 + 날짜순 본문으로 이어 붙인다. 원본 전체를 받으면 줄 내용은 원본과 같다. 줄 순서는 틱 순서라 원본과 다를 수 있다(GFS는 회차 단위로 묶임). merge·table은 줄 순서에 영향을 받지 않아 결과가 같다
- **월말 멈춤**: `ingest`는 학습할 월말(학습 데이터 3개월 이상)에서만 멈춘다. 1·2월 말은 멈추지 않는다. 한 번 실행에 학습이 하나만 생기므로 DAG에서 학습 순서가 보장된다
- **학습이 실패하면**: 다음 `ingest`는 `state/train.json`을 보고 그 달 학습이 끝나지 않았으면 적재하지 않고 같은 `train_until`을 다시 돌려준다. 학습을 건너뛰고 넘어가는 일이 없다
- **학습 최소 3개월**: `common.enough_history`(SCADA가 처음 있는 달부터 until 전까지 3개월 이상). `evaluate`는 `range(4, 13)`으로 고정돼 있어 함수를 공유하지는 않지만 2018년 데이터에서는 같은 판정이다
- **검증 규칙** (`ingest.py`): 구조 오류 = SCADA 5컬럼·시각 형식·그날 날짜·10분 격자·중복 시각·값 범위(출력 -100~4,000kW, 풍속 0~50m/s, 이론 출력 0~4,000kW, 풍향 0~360°), GFS 필수 컬럼·그날 12 UTC 회차·lead 12~36(9스텝)·valid_time = init + lead, ERA5 필수 컬럼·그날 정시·중복, manifest 행 수 = 파일 행 수. 기록만 = SCADA 누락 스텝, 컬럼별 NaN 수
- **MLflow**: 실험 `windfc`, 등록 모델 `windfc-lgbm`(lightgbm flavor), 버전 태그 `until`, run 태그 `windfc_version`·`table_sha256`·학습 행 수·기간. 평가 지표는 직전 버전 run에 `eval_<방법>_<지표>`(예: `eval_lgbm_nmae_all`)와 `eval_month` 태그, 예측 CSV는 `eval/` 아티팩트
- **패키지**: `mlflow-skinny==3.18.0`(서버와 같은 버전), `boto3==1.44.18`. **python-dateutil을 4.0.0 → 2.9.0.post0으로 내렸다**: botocore가 dateutil <3.0.0만 허용해서 첫 빌드 때 pip이 boto3 버전을 끝없이 거슬러 올라갔다(해결 불가). 0단계 개발 환경과 다른 유일한 버전이다. windfc는 SCADA 시각을 형식 지정으로, 나머지를 ISO 형식으로 읽어 dateutil 파서를 거의 쓰지 않는다. 결과가 같은지는 `stage3/verify.sh`(0.2.0 기준 결과와 바이트 비교)로 확인한다. S3 서명 코드를 직접 짜거나 S3 전용 이미지를 따로 두는 방법도 있었지만 더 무겁다

**검증**
- 로컬 테스트 (`stage3/tests/test_pipeline.py`, 가짜 데이터, 통과): 누락 날짜(하루 전체·일부)에 manifest만 가고 다음 날짜를 당겨 넣지 않음, 학습할 월말에서만 멈춤, 학습 미완료 시 적재 보류, 이어 붙인 원본·병합·테이블이 원본으로 직접 만든 것과 바이트 동일, 범위 밖 값에서 멈추고 고치면 이어감, manifest 누락 감지, `s3run` 실패 시 업로드 안 함
- 호스트 (2026-12-04, 통과)
  - ① `stage3/build.sh`: 빌드 성공, `pip check` 이상 없음
  - ② `IMAGE=localhost:5000/windfc:0.3.0 REF=/data/mlops/ref/windfc-0.2.0 stage3/verify.sh`: 0.2.0 결과와 바이트 동일 → python-dateutil을 내린 영향 없음
  - ③ `stage4/verify-replay.sh` (실제 데이터로 1년 재생): 틱 366개, 학습 10번(2018-04-01 ~ 2019-01-01), 4~12월 모델 9개의 예측 = 정답 expanding(바이트), 마지막 병합 CSV·테이블 = 0단계(바이트), 검증 기록 366개 모두 통과
  - SCADA가 없는 날 9일(1/27~29, 9/29~10/1, 11/11~13)에도 날짜가 진행되고 기록됨. 일부만 있는 날 32일. 첫 틱 2017-12-31은 GFS만 있는 날(SCADA 시작 전)
  - 10월 모델의 학습 끝 날짜가 9/28 (9/29~10/1 공백)
  - 이어 붙인 GFS 원본은 줄 순서만 원본과 달랐다 (내용은 같음, 병합·테이블은 바이트 동일). 이후 원본 비교는 정렬 비교로 바꿨다
- `register`·`evaluate-prev`는 클러스터(MLflow)가 필요해 Airflow 설치 뒤 4단계 `verify.sh`에서 확인한다

### 4단계 Airflow 설치 (`stage4/install.sh`, 2026-12-04 설치·확인 통과)
| 항목 | 값 |
|---|---|
| 차트 | `apache-airflow/airflow` 1.22.0 (2026-06), Airflow 3.2.2 (차트 기본값). 최신 Airflow는 3.4.0(2026-11)이지만 차트와 함께 검증된 버전을 쓴다 |
| helm | 없거나 3.19 미만이면 v3.19.5를 `/usr/local/bin`에 설치 (get.helm.sh, sha256 확인). 차트 최소 요구 3.19.0 |
| k8s | 네임스페이스 `airflow`, 릴리스 `airflow`. KubernetesExecutor (Celery·Redis 없음) |
| 메타DB | Postgres DB `airflow`, 같은 이름의 전용 role. 연결 문자열은 `postgresql+psycopg2://` (드라이버 명시, 2단계와 같은 이유) → Secret `airflow-metadata` |
| 비밀번호·키 | `/etc/mlops/airflow.env`(root 600, 처음에만 생성): DB 비밀번호, fernet 키, API 키, JWT 키, 관리자 비밀번호 → 각각 Secret. 차트가 만들게 두면 `helm upgrade` 때마다 API·JWT 키가 새로 생성된다 |
| DAG | git-sync: `github.com/DUYONG-BAEK/turbine-scada-mlops` `main`의 `dags/` (공개 저장소, 인증 없음, 30초 주기). 새 DAG 파일 탐색 주기 `refresh_interval` 30초(기본 300초) |
| 로그 | 원격 로깅 `s3://airflow-logs/logs`, 연결 `s3_logs`(Secret `airflow-s3-logs`, JSON). path 방식 주소 강제 |
| 파이프라인 데이터 | 버킷 `windfc`. 공급기 원본 3개를 `s3://windfc/source/`에 올린다 (`/data/mlops/archive`에서 임시 폴더로 복사해 올림) |
| windfc 파드 환경 | Secret `windfc-env`: `WINDFC_STORE=s3://windfc`, `AWS_ENDPOINT_URL`, S3 자격증명(1단계 계정), 체크섬 설정, `MLFLOW_TRACKING_URI`. KubernetesPodOperator가 `env_from`으로 붙인다 |
| UI | `k3s kubectl -n airflow port-forward svc/airflow-api-server 18080:8080` → `http://localhost:18080` (admin / `AIRFLOW_ADMIN_PASSWORD`) |

**설계 선택**
- **`helm --wait`을 쓰지 않는다**: DB 마이그레이션·사용자 생성 job이 설치 후 hook이다. `--wait`이면 helm은 파드가 Ready가 되길 기다리고, 파드는 마이그레이션을 기다려 서로 멈춘다. hook 완료는 helm이 기다리고, 그 뒤 `rollout status`로 확인한다
- **install.sh는 매번 rollout restart**: Secret만 바뀌면 파드가 재시작되지 않는다 (2단계와 같음)
- **관리자 비밀번호는 임시 값 파일로**: `--set`으로 넘기면 프로세스 목록에 남는다
- **S3 도우미는 windfc 이미지로 실행**: boto3가 들어 있다. 2단계 MLflow 이미지를 쓰던 방식과 같다

**확인 (`stage4/verify-install.sh`)**: 구성 요소 준비, 이미지에 amazon·cncf.kubernetes provider, git-sync로 받은 `windfc_smoke` DAG 등록(import 오류 없음), 실행 성공(워커 파드 → windfc 파드 → S3 쓰기·읽기, MLflow `/health`), 태스크 로그가 `s3://airflow-logs`에, 원본 3개가 `s3://windfc/source/`에. 메타DB는 호스트에서 Postgres를 직접 조회한다 (2단계 verify와 같은 방식)
- 결과 (2026-12-04): helm v3.19.5 설치, 차트 설치 성공, `verify-install.sh` 통과 (Airflow 3.2.2, 구성 요소 api-server·dag-processor·scheduler·statsd·triggerer)
- 차트가 설치 메시지(NOTES)에 관리자 비밀번호를 그대로 출력한다. 로컬 port-forward 전용이라 그대로 둔다

### 4단계 DAG (`dags/`, 2026-12-04 검증 통과)
| DAG | 실행 | 태스크 |
|---|---|---|
| `windfc_feed` | 수동, 값 `days`(보낼 틱 수) | `feed` → Asset `s3://windfc/landing` 이벤트 |
| `windfc_pipeline` | Asset 이벤트 또는 자기 자신이 다시 실행 | `ingest` → `has_training` → `prepare` → `train` → `register` → `evaluate_prev` → `has_more` → `run_again` |

- 공용 정의는 `dags/windfc_tasks.py`: 이미지(`windfc:0.3.0`), Asset, windfc 파드를 띄우는 KubernetesPodOperator 함수 (Secret `windfc-env`를 `env_from`으로 붙임)
- **ingest 결과를 XCom으로**: `ingest --result /airflow/xcom/return.json` + `do_xcom_push`. 다음 태스크는 `train_until`·`pending_left`를 읽는다
- **학습 분기**: `has_training`(short circuit, `ignore_downstream_trigger_rules=False`)이 거짓이면 바로 아래 `prepare`만 건너뛰고, 나머지 학습 태스크는 상류가 건너뛰어져 따라서 건너뛰어진다. `has_more`는 `none_failed`라 학습을 건너뛴 경우에도 실행되고, 학습이 실패하면 실행되지 않는다
- **다시 실행**: 남은 날짜가 있으면 `TriggerDagRunOperator`로 자기 자신을 실행한다. `max_active_runs=1`이라 지금 실행이 끝난 뒤 시작한다. 학습이 실패하면 다시 실행하지 않으므로 같은 실패를 반복하지 않는다. 고친 뒤 공급기를 다시 실행하거나(보낼 틱이 없어도 이벤트는 생김) 파이프라인을 수동 실행하면, `ingest`가 끝나지 않은 학습부터 다시 요청한다
- **학습 태스크의 입출력**: `train/<until>/`의 테이블·모델을 `windfc.s3run`으로 받고 올린다. 학습 기준일은 XCom을 Jinja로 읽어 인자에 넣는다
- `is_paused_upon_creation=False`: 두 DAG는 등록되자마자 실행 가능하다

**4단계 완료 확인 (`stage4/verify.sh`)**
- `--reset`이면 이전 재생 결과(S3 `landing/ raw/ validation/ state/ train/`, 등록 모델 `windfc-lgbm`)를 지우고 처음부터. 실행 중인 windfc DAG가 있으면 지우지 않는다
- `windfc_feed`를 366틱으로 실행하고 끝날 때까지 1분마다 진행 상황 출력 (기본 최대 180분). 실패한 DAG 실행이 생기면 바로 멈춘다
- 확인: 적재 마지막 날 2018-12-31, 마지막 학습 기준일 2019-01-01, 검증 기록 366개, MLflow 버전 10개·challenger = 마지막 버전, 4~12월용 버전 9개의 직전 버전 평가 예측 = 정답 expanding(문자열 비교)·지표(0.01 이내), 마지막 테이블·병합 CSV = 0단계(바이트)
- MLflow는 `kubectl port-forward`(15001)로 연결해 windfc 이미지 안에서 `check_mlflow.py`로 확인한다
- 첫 실행 (2026-12-04, `--reset`): 28분, 파이프라인 실행 10번 모두 성공, 버전 10개·challenger v10, 마지막 테이블·병합 CSV = 0단계. 9월만 "다름"(224행 vs 240행)
  - 원인: 9/29~9/30은 SCADA가 없는 날이다. 9월을 평가하는 시점(10월 기준 학습)의 누적 데이터는 9/30에서 끝나므로, 병합 격자가 마지막 SCADA 시각(9/28)에서 끝나 테이블에 그 이틀 행이 없다. 1년치로 만든 정답 테이블에는 뒤에 10월이 이어져 실측 없음(valid=False) 행으로 있다
  - 평가 표본(실측 있는 구간)은 같으므로 파이프라인이 아니라 확인 방식을 고쳤다: 행마다 비교하고, 빠진 행은 정답에서 실측 없는 구간일 때만 허용한다
  - 고친 뒤 다시 확인 → **4단계 검증 통과**: 9개월 모두 직전 버전 평가 예측·지표 = 정답 (9월 NMAE LightGBM 13.01 / 기준선 16.00, 실측 없는 16구간 제외)
  - 5단계 메모: 배치 예측은 SCADA가 없는 날도 예측해야 한다. 지금 `predict`는 SCADA가 있는 날만 행이 생기는 테이블을 입력으로 받으므로 GFS 회차에서 바로 피처를 만드는 경로가 필요하다 (3단계 "4단계로 넘기는 것"의 같은 항목)

### 5단계 설계 결정 (2026-12-04)
**원칙: 시나리오 안의 모든 판단(예측·승격)은 그 시점까지 들어온 데이터만 쓴다.** 2018-05-01 시점에서는 5월 이후 데이터를 알 수 없다. 정답(`ref/windfc-0.2.0/`)은 재생이 끝난 뒤 DAG 밖에서 "코드가 맞게 계산했는지" 채점하는 데만 쓰고, 운영 규칙을 고르는 근거로 쓰지 않는다.

**운영 시나리오**
```
2018-01-01 ~ 08-31   운영 전: 과거 데이터 묶음 적재(백필). 예측 없음
                     학습 없음 (운영 시작 전 월말은 건너뜀)
08-31 틱             1~8월로 첫 학습 → v1 등록 (challenger)
                     ── 사람이 v1을 champion으로 지정 (운영 시작 승인) ──
09-01 ~ 12-31        운영: 하루씩 처리. 매일 그날의 champion으로 다음 날 8구간 예측
                     매월 1일 기준 재학습 → 새 challenger → 7일 대결 → 이기면 승격
```

| 항목 | 결정 | 근거 |
|---|---|---|
| 실행 단위 | 1~8월은 4단계처럼 묶음 적재. 9/1부터 하루씩 처리: 적재 → 실측·채점·승격 → 다음 날 예측을 날짜마다 반복. (2026-12-07 변경, 0.5.3) 처음에는 파이프라인 1번 실행 = 1일이었으나, 지금은 tick 파드 하나가 도착한 날을 하루씩 이어서 처리한다 → 실행 1번 = 여러 날 ("재생 속도 2") | 운영 중에는 "그날의 champion"으로 예측해야 한다. 여러 날을 한 번에 예측하면 날짜와 모델이 어긋난다. 하루 단위 순서만 지키면 실행을 나누는 단위는 상관없다 (0.5.2와 0.5.3 호스트 재생 결과가 같음). 예측이 없는 1~8월은 묶을 수 있다 |
| 1~8월 예측 | 하지 않음 | 운영 전 (모델이 없음) |
| 운영 전 학습 (2026-12-05 변경) | 하지 않음. 첫 학습은 운영 시작 전날 틱(8/31)의 1~8월 모델 하나. DAG 상수 `FIRST_TRAIN = "2018-09-01"` → `ingest --first-train` (windfc 0.5.1) | 처음 9/1로 옮길 때는 4단계 규칙대로 3월 말부터 월말마다 학습했으나(v1~v5, 쓰이지 않음), 운영 전에는 쓸 모델이 하나면 된다. 대가: 재생 전용 날짜가 DAG에 들어간다 |
| 첫 champion | 1~8월 모델 v1(`until=2018-09-01` 태그로 찾음)을 사람이 지정 | 운영 시작 승인. 4단계 결정("5단계 전 수동 지정")과 같음 |
| 운영 시작일 (2026-12-05 변경) | 처음에는 4/1(첫 champion = 1~3월 모델)로 정했다가 **9/1**로 옮김 | 운영 구간 하루 1번 실행이 275번 → 122번으로 줄어 호스트 재생 시간이 절반 아래. 끝나는 대결은 8개 → 3개(10·11·12월)로 줄지만, 승격·탈락 두 경로는 4/1 시나리오 로컬 재생(가짜 데이터)에서 모두 확인했다 |
| 승격 | 아래 "7일 대결" 규칙으로 자동 (원래 6단계 범위를 앞당김) | 등록 시점에는 새 모델이 더 나은지 잴 데이터가 없다. 두 모델이 모두 처음 보는 데이터로 비교해야 한다 |
| 기준선 예측 | champion과 같은 학습 데이터로 만든 GFS+풍향 곡선. 매월 학습할 때 곡선을 만들어 모델과 같은 MLflow run에 저장하고, 매일 그날 champion에 딸린 곡선으로 예측 | 같은 데이터를 준 단순 곡선보다 모델이 나은지 보는 공정한 알고리즘 점검 (7단계). 오래된 champion은 대결과 7단계 드리프트 감지가 잡는다 |
| API | 요청이 오면 S3의 GFS 회차와 `champion`으로 바로 계산 (배치와 같은 피처 코드) | 실시간 추론 경로. 저장된 배치 결과를 읽기만 하는 API와 구분 |
| API의 모델 교체 | 주기적으로 `champion` alias를 확인해 바뀌면 다시 불러옴. (2026-12-07 결정) 주기 10초, 버전 번호가 아니라 run_id로 비교 (아래 "windfc 0.6.0") | alias를 되돌리면 재배포 없이 롤백된다 (6단계 완료 조건) |
| Postgres | champion·challenger 예측(모델 버전·역할 컬럼), 실측 3시간 값, 기준선 예측, 대결 결과(날짜별 양쪽 오차·승자). 전용 DB·role (MLflow·Airflow와 같은 방식), 시각은 `TIMESTAMPTZ`, 같은 날을 다시 실행해도 같은 결과(upsert) | Grafana 실측·예측 비교, 대결 과정 표시, 7단계 리포트 입력 |
| Grafana | kube-prometheus-stack을 지금 설치 (Prometheus는 7단계에서 사용). Postgres를 데이터 소스로 추가, 대시보드 JSON은 git으로 관리 | 7단계에서 다시 설치하지 않는다 |

**7일 대결 (승격 규칙)**
- 새 challenger는 등록 다음 날부터 champion과 함께 매일 예측한다. 서비스에는 champion 예측만 쓰고 challenger 예측은 비교용으로 저장한다
- 하루가 끝나 그날 실측이 들어오면 그날 오차(NMAE, 그날 8구간, 비정상 구간 포함)가 더 작은 쪽이 그날 승리
- **8구간 모두 실측이 있는 날만 1일로 센다.** 일부만 있거나 없는 날은 건너뛰고 7일이 찰 때까지 이어간다 (최소 표본 7일)
- 7일 중 challenger가 **4일 이상** 이기면 승격. 7일째 틱에서 판단하고 그 틱의 다음 날 예측부터 새 champion이 한다
  - 예: 06-30 틱에 1~6월 모델 등록 → 7/1~7/7 대결 → 7/7 틱에 4승 이상이면 7/8부터 1~6월 모델이 예측
- 오차가 같은 날은 challenger 승리로 치지 않는다 (기존 모델을 바꾸려면 더 나아야 함)
- 지면 challenger는 탈락하고 그 달 비교 예측을 멈춘다. 다음 달 새 모델이 그때의 champion과 다시 붙는다
- 7일이 차기 전에 다음 달 모델이 나오면 진행 중인 대결은 결과 없이 끝내고 새 모델이 challenger가 된다 (2018년 데이터의 SCADA 공백은 최대 5일이라 실제로는 일어나지 않음)
- 첫 대결: v1(1~8월, champion) vs v2(1~9월), 10/1~10/7
- MLflow 기록: challenger 버전에 승리 일수, 사용한 날짜 목록, 승격 여부, 판단일

**틱 X에서의 순서 (운영 중)**: 적재(X일) → 대결 집계(X일 실측) → 승격 판단 → 월말이면 학습·등록(새 challenger) → X+1일 예측(champion, 대결 중인 challenger) → Postgres
- (2026-12-05 구현 때 수정) 처음에는 학습·등록을 대결 집계보다 앞에 두었다. 월말 X일은 진행 중인 대결에 속한 날이므로 새 challenger 등록(진행 중 대결 종료)보다 먼저 채점한다

**운영 시작 절차 (재생)**: 08-31 틱까지 공급(묶음) → v1(1~8월) 학습·등록 확인 → champion 지정(검증 스크립트가 사람 역할) → 파이프라인 실행으로 09-01 예측 → 나머지 틱 공급(하루 1번 실행)

**구현 메모**
- GFS 회차에서 바로 피처를 만드는 경로가 필요하다 (SCADA가 없는 날도 예측). 학습 테이블은 소수 넷째 자리로 반올림해 저장되므로 같은 반올림을 해야 학습·서빙 입력이 같다. 확인: SCADA가 있는 날은 기존 테이블 경로의 예측과 바이트 동일
- persistence 기준선은 저장하지 않으므로 "X일 12 UTC까지의 SCADA만" 제약은 이번 범위에서 해당 없음

**검증 (`stage5/verify.sh`, 시점 기준)**
- 시점 누수: 승격 판단마다 쓴 데이터가 판단일까지의 실측뿐인지 (MLflow 기록으로 확인)
- 재현: 기록된 날짜별 오차로 승격 결정을 다시 계산하면 같은지, 매일 예측 = 그날 champion(·challenger) 모델과 곡선으로 다시 계산한 값
- 완전성: 9/1~12/31 매일 champion 예측 8구간 (SCADA 없는 날 포함), 1~8월 예측 없음
- 코드 확인용 정답 비교: 9월은 v1 = 정답의 9월 모델이므로 LightGBM·기준선 예측이 정답 expanding 9월과 같아야 한다
- 서빙: `curl` 응답 = 같은 날 DB의 champion 예측, alias를 바꾸면 API가 확인 주기 안에 새 버전으로 응답
- 대시보드: 실측·예측·대결 결과 표시

### windfc 0.4.0 (2026-12-04 작성, 2026-12-05 호스트 검증 통과)
5단계 예측에 필요한 입력 경로와 기준선 곡선 저장을 추가했다. 0.3.0까지의 명령은 옵션을 주지 않으면 결과가 같다.

| 변경 | 내용 |
|---|---|
| `baseline.py` (새 모듈) | GFS+풍향 경험곡선의 학습(`fit`)·저장(JSON)·예측(`predict`). `evaluate`의 기준선 계산도 이 함수를 쓴다 (평가와 운영이 같은 코드) |
| `table.from_gfs` | GFS 회차만으로 대상일 8구간의 예측 입력을 만든다 (SCADA 불필요). 학습 테이블과 같은 반올림(소수 넷째 자리)을 하고 CSV로 썼다가 다시 읽어 학습 테이블과 float 값까지 같게 한다 |
| `train --curve` | 모델과 같은 학습 행(풍속이 있는 행)으로 기준선 곡선 JSON도 저장 |
| `predict --gfs`, `--curve` | GFS 회차 CSV를 입력으로 받는다(`--table`과 둘 중 하나). 곡선을 주면 기준선 예측 `base_kw` 컬럼 추가 |
| `register --curve` | 곡선을 모델과 같은 MLflow run의 `baseline/` 아티팩트로 저장 |
| `ingest --max-days N` | 한 번 실행에 최대 N일 적재 (운영 중 1) |

- DAG는 아직 `windfc:0.3.0`을 쓴다. 5단계 DAG를 만들 때 올린다
- **로컬 검증 (가짜 1년치 데이터, 통과)**: 0.3.0 코드와 결과 비교 → 병합 CSV·테이블·기준선·LightGBM 평가 결과·평가 로그·모델 파일·테이블 경로 예측이 바이트 동일. GFS 회차 경로 예측 = 테이블 경로 예측(2,920구간, GFS NaN 행 포함). 저장한 곡선의 12월 기준선 = expanding 12월 `p_gfs_curve_dir`. `test_pipeline.py`에 회차 하나 → 다음 날 8구간(SCADA 없는 날 포함, 피처 = 테이블의 같은 행)과 `--max-days` 추가
- **호스트 검증 (2026-12-05, 통과)**: 호스트 클론 `/data/turbine-scada-mlops`(작업 브랜치)에서 `stage3/build.sh` → `IMAGE=localhost:5000/windfc:0.4.0 REF=/data/mlops/ref/windfc-0.2.0 stage3/verify.sh`
  - 1)~3)·5): 0단계·0.2.0 기준 결과와 동일 (0.3.0 기능 회귀 없음). 패키지 설치 층은 0.3.0 캐시를 그대로 썼다
  - 4) 실제 데이터: GFS 회차 경로 예측 = 테이블 경로 예측 (2,920구간), 저장한 곡선의 12월 기준선 = expanding 12월 GFS+풍향 곡선, GFS 경로 12월 LightGBM = expanding 12월 fold
  - 이미지에는 mlflow-skinny 의존성으로 fastapi 0.165.1·uvicorn 0.55.0이 이미 들어 있다 (5단계 API에서 쓸 때는 버전을 requirements에 명시한다)

### 5단계 DB (`stage5/install-db.sh`, 2026-12-05 설치·확인 통과)
| 항목 | 값 |
|---|---|
| DB·role | Postgres DB `windfc`, 소유·쓰기 role `windfc`(파이프라인), 읽기 role `windfc_ro`(Grafana). 비밀번호 `/etc/mlops/windfc.env`(root 600, 처음에만 생성) |
| 시간대 | DB 기본 시간대 UTC (`ALTER DATABASE … SET timezone`). 시각 컬럼은 모두 `TIMESTAMPTZ` |
| 스키마 | `stage5/schema.sql` (`CREATE TABLE IF NOT EXISTS`, 다시 적용해도 됨). `windfc` role로 만들어 소유자를 맞춘다. 읽기 role에는 기존·이후 테이블의 SELECT만 |
| Secret | `airflow/windfc-db`: `WINDFC_DB_URL` (`postgresql://windfc:…@postgres.infra.svc.cluster.local:5432/windfc`). 4단계 `windfc-env`와 따로 둔다 (4단계 install.sh가 다시 실행돼도 지워지지 않게) |

| 테이블 | 키 | 내용 |
|---|---|---|
| `forecast` | (target_time, role) | 틱 X에 X+1일 8구간. role = champion·challenger, 모델 버전, LightGBM `pred_kw`, 기준선 `base_kw`, GFS 회차, 예측한 틱 |
| `actual` | target_time | 틱 X에 X일 8구간. 18스텝 평균(valid일 때만), 실측 수 `n_obs`, valid, abnormal. SCADA가 없는 구간도 행을 둔다(`n_obs` = 0) |
| `trial` | challenger_version | 대결 하나: 상대 champion 버전, 첫날, 승리 일수, 센 날 수, 판단한 틱, 결과(promoted·rejected·superseded, 진행 중이면 NULL) |
| `trial_day` | (challenger_version, day) | 날짜별: 센 날인지(8구간 모두 실측), 양쪽 그날 NMAE, 승자(같으면 champion) |

- 설계 결정 표와 다른 점: 기준선 예측은 별도 테이블 대신 `forecast.base_kw` 컬럼으로 둔다 (키가 같고 곡선이 그 행의 모델 버전에 딸려 있음). 대결은 날짜별(`trial_day`)과 요약(`trial`)으로 나눴다. 요약은 Grafana에서 승격 이력을 보여 주는 데 쓴다 (MLflow는 Grafana가 읽지 못함)
- 7단계 진단 컬럼(터빈 실측 풍속, ERA5)은 7단계에서 추가한다 → (2026-12-08) 0.7.0에서 터빈 실측 풍속 `actual.wind_ms`와 예측에 쓴 GFS 풍속 `forecast.gfs_ws`만 추가했다. ERA5는 쓰지 않았다 (아래 6장 7단계 "구현 결과")
- 파이프라인이 쓰는 Postgres 드라이버(psycopg 3.3.9)는 windfc 0.5.0 이미지에 추가했다
- **확인 (`stage5/verify-db.sh`)**: ① 테이블 4개, 소유자 `windfc` ② `windfc`로 비밀번호 접속: 시간대 UTC, 같은 키 upsert가 덮어씀(트랜잭션을 되돌려 데이터는 남기지 않음) ③ `windfc_ro`: 읽기 가능, 쓰기 거부(permission denied) ④ `airflow` 네임스페이스 파드에서 Secret `windfc-db`로 접속 (이미지는 1단계의 `localhost:5000/smoke/postgres:17`)
- 호스트 (2026-12-05): `install-db.sh` → `verify-db.sh` ①~④ 통과 (파드 접속 결과 `windfc|0`)
- 로컬 확인 (PostgreSQL 16, podman·k3s 대역 스크립트): install 두 번 실행(재실행 안전) 후 ①~③ 통과, ④ 파드 매니페스트 파싱·명령 실행 확인. 음성 대조: 시간대를 바꾸거나 읽기 role에 INSERT를 주면 해당 검사가 실패. 읽기 role이 나중에 만든 테이블도 읽음

### windfc 0.5.0·0.5.1 + 5단계 DAG (2026-12-05 작성, 로컬 재생 확인. 2026-12-07 0.5.2·0.5.3으로 호스트 검증 통과)
매일 운영(실측·대결·승격·예측)을 패키지와 DAG에 넣었다. 0.4.0까지의 명령은 결과가 같다 (`stage3/verify.sh`로 회귀 확인).

| 변경 | 내용 |
|---|---|
| `serving.py` (새 모듈) | 실측(`actual_blocks`), 대결 채점·승격(`score_day`), 대결 시작(`open_trial`), 다음 날 예측(`forecast`) |
| `db.py` (새 모듈) | `WINDFC_DB_URL`로 Postgres 접속. psycopg 3.3.9를 requirements에 추가 |
| `daily --days d1,d2,…` | 적재한 날마다: `raw/scada/<날짜>.csv`로 그날 8구간 실측 → `actual`, 대결 중이면 그날 채점 → `trial_day`, 7일째면 판단 → `trial`·MLflow 태그·승격(alias 변경). 한 날짜의 실측·채점·승격은 DB 트랜잭션 하나 |
| `forecast` | 마지막 적재일 X의 GFS 회차(X일 12 UTC)로 X+1일 8구간 예측. champion(+ 대결 중인 challenger)의 MLflow 모델과 같은 run의 기준선 곡선으로 `pred_kw`·`base_kw` → `forecast`. champion이 없으면(운영 전) 하지 않음 |
| `register` | 등록 뒤 champion이 있고 새 버전과 다르면 대결 시작 (첫날 = 학습 기준일, 진행 중 대결은 superseded로 종료) |
| `champion --until D \| --version N` | 사람이 champion 지정 (운영 시작, 수동 롤백). 이유는 버전 태그 `champion_reason` |
| `ingest --one-day-if-champion` | champion이 있으면(운영 중) 한 번에 하루만 적재. 0.5.3부터 `tick`이 이것을 하루씩 반복한다 |
| `ingest --first-train D` (0.5.1) | 학습 기준일이 D 전인 월말은 멈추지도 학습하지도 않는다. DAG는 `FIRST_TRAIN = "2018-09-01"` |

- **DAG** (현재 0.5.3, 아래 "재생 속도"·"재생 속도 2"): `tick → has_training → prepare → train → register → evaluate_prev → forecast → has_more → 다시 실행`. `tick`은 windfc 파드 하나에서 적재 → 실측·대결 → 다음 날 예측을 하루씩 반복하고, 학습할 월말이면 예측 없이 멈춘다. 그 달만 학습 태스크와 `forecast`가 실행된다. 남은 날이 있거나 학습했으면 다시 실행한다. 태스크는 LocalExecutor, windfc 작업은 KubernetesPodOperator 파드. 파드는 Secret `windfc-env`(S3·MLflow)와 `windfc-db`(DB)를 모두 받는다. 이미지 `windfc:0.6.0` (0.6.0은 API 추가, 파이프라인은 MLflow 연결 실패를 "champion 없음"으로 보지 않는 것만 다름)
  - 처음(0.5.0)에는 `ingest → daily → has_training → … → forecast(none_failed)`로 단계마다 파드였고, 0.5.2에서 `tick` 하나로 합쳤다
- **실측**: 학습 테이블과 같은 함수(`table.scada_blocks`)로 하루치 SCADA만 집계한다. 처음에는 1년 테이블과 77구간에서 소수 넷째 자리가 1 달랐다. 원인은 pandas 그룹 평균이 컬럼에 NaN이 있을 때와 없을 때 다른 합산 경로를 써서 마지막 비트가 다른 것. 1년 테이블에는 항상 NaN이 있으므로 하루치에도 다음 날 00:00 빈 슬롯(NaN)을 하나 붙여 같은 경로를 타게 했다 → 2,920구간 모두 같음. `stage3/tests/test_serving.py`가 가짜 데이터(하루 전체·일부 누락 포함)로 확인한다
- **채점**: 그날 실측 valid 8구간이 모두 있어야 센다. 양쪽 예측을 `target_time` 순서로 더해(합산 순서 고정) NMAE = 평균 |예측−실측| / 3,600 × 100. challenger 예측의 모델 버전이 대결 버전과 다르면 오류. champion 쪽 버전은 확인하지 않는다 (대결 중 수동 롤백 허용)
- **`stage5/check_serving.py`** (재생 후 확인, DAG 밖): ① 완전성: 실측 = 적재한 366일 × 8구간 (첫 틱 2017-12-31은 SCADA가 없어 `n_obs` = 0), champion 예측 9/1~12/31 매일 8구간, 운영 전 예측 없음 ② 운영 전 학습 없음(모든 버전의 학습 기준일 ≥ 9/1), 시점 누수: 예측 틱 = 대상일 전날, GFS 회차 = 틱 12 UTC, 예측 모델의 학습 기준일 ≤ 대상일, 대결에 쓴 날 ≤ 판단 틱 ③ 재현: DB 예측·실측으로 날짜별 NMAE·승자를 다시 계산, 규칙(7일·4승·superseded)을 다시 적용한 결과 = `trial`·MLflow 태그, 승격 이력대로 매일 champion 버전이 바뀌었는지, 현재 alias, challenger 예측은 대결 기간에만 ④ 예측 재계산: 버전별 MLflow 모델·곡선과 GFS 원본으로 다시 예측한 값 = DB ⑤ 9월 champion(v6) LightGBM·기준선 = 정답 expanding 9월 ⑥ 2018년 실측 2,920구간 = 마지막 학습 테이블. 끝에 참고로 기간별 NMAE를 출력한다 (운영 규칙 선택에는 쓰지 않음)
- **`stage5/verify.sh`**: 운영 시작 절차대로 재생 → `check_serving.py`. `--reset`이면 S3 파이프라인 데이터·등록 모델·DB를 지우고 처음부터. 운영 전 244틱 공급 → 1~8월 학습(v1) 대기 → 사람 역할로 v1 champion 지정 → 파이프라인 1번(9/1 예측) → 나머지 틱 공급 → 대기(1분마다 진행·하루당 시간 출력) → 확인
- **로컬 재생 ① 4/1 운영 시작 (가짜 1년치 데이터, 통과)**: 로컬 MLflow 3.18.0(sqlite)·PostgreSQL 16·파일 저장소로 DAG 태스크 순서를 그대로 흉내 낸 스크립트(공급 91틱 → 파이프라인 → champion v1 지정 → 파이프라인 → 나머지 공급 → 파이프라인 반복). 운영 구간 하루 약 13초(파드 기동 시간 제외)
  - 대결 9개: v2 승격(4/7) · v3 탈락(3/7) · v4 승격(5/7) · v5 승격(6/7) · v6 탈락(1/7) · v7 승격(4/7, 10/1은 8구간이 다 있지 않아 건너뛰고 10/2~10/8을 셈) · v8 승격 · v9 승격 · v10 진행 중(2019-01-01부터, 데이터 끝)
  - champion 이력 v1(4/1~) → v2(5/8~) → v4(7/8~) → v5(8/8~) → v7(10/9~) → v8(11/8~) → v9(12/8~), alias = v9
  - 12/31 틱은 다음 날 GFS 회차가 없어 예측하지 않는다 (데이터 끝). champion 예측 2,200행, challenger 456행
  - `check_serving.py` ①~⑥ 통과. 음성 대조: 예측 값 하나(+1kW)와 대결 결과 하나를 바꾸면 ④·③이 각각 실패
  - 처음 실행에서 ①·⑥이 실패: 첫 틱 2017-12-31(SCADA 없음)도 실측 행(`n_obs` = 0)이 생긴다. 파이프라인은 "SCADA가 없는 구간도 행을 둔다" 규칙대로이므로 확인 쪽 기대값을 고쳤다
- **로컬 재생 ② 9/1 운영 시작, 운영 전 월말마다 학습 (가짜 1년치 데이터, 통과)**: 공급 244틱 → v1~v5 학습·등록(대결 없음) → v6(1~8월) champion 지정 → 9/1 예측 → 나머지 하루씩. 전체 682초(①은 1,378초)
  - 대결 4개: v7 승격(4/7, 10/1 건너뜀) · v8 승격(4/7) · v9 승격(4/7) · v10 진행 중. champion 이력 v6(9/1~) → v7(10/9~) → v8(11/8~) → v9(12/8~)
  - champion 예측 976행(122일 × 8), challenger 176행, `check_serving.py` ①~⑥ 통과 (⑤ 9월 240구간 = 정답 expanding 9월)
  - 이 재생에서는 탈락이 없었다. 탈락 경로는 ①에서 확인
- **로컬 재생 ③ 9/1 운영 시작, 운영 전 학습 없음 (현재 시나리오, windfc 0.5.1, 가짜 1년치 데이터, 통과)**: 운영 전은 실행 1번(244일 적재 + v1 학습). 전체 617초
  - 등록 5개: v1(1~8월, champion) · v2 승격 · v3 승격 · v4 승격 · v5 진행 중. champion 이력 v1(9/1~) → v2(10/9~) → v3(11/8~) → v4(12/8~)
  - `check_serving.py` 전 항목 통과 (운영 전 학습 없음 포함). 예측값·NMAE는 ②와 같다 (학습은 매번 그 시점까지의 데이터로 새로 하므로 운영 전 학습 유무와 무관)
- **호스트 1차 시도 (2026-12-05, 중단)**: 0.5.0 + 운영 전 월말 학습으로 시작했다가 시나리오를 바꾸려고 멈춤. 사전 확인의 `airflow tasks list`가 스케줄러 컨테이너에서 실패해 메타DB(`dag_code`) 확인으로 바꿈
- **호스트 검증 (2026-12-07, 0.5.2, 통과)**: `stage3/build.sh` → `stage3/verify.sh` 회귀 → `stage4/install.sh`(LocalExecutor) → `stage5/verify.sh --reset`. `check_serving.py` 전 항목 통과. 시간은 아래 "재생 속도"

### 재생 속도 (2026-12-05 결정, windfc 0.5.2)
재생은 실제 운영이 아니라 시나리오의 하루를 일정한 간격으로 흘려보내는 것이므로, **하루 처리 시간 = 틱 간격의 하한**이다. 목표는 틱 간격 20~30초.

**측정 (호스트, 0.5.1 DAG, 학습 없는 날)**: 하루 약 2분. 계산은 몇 초이고 나머지는 기동 비용

| 태스크 | 대기 (KubernetesExecutor 워커 파드 기동) | 실행 |
|---|---|---|
| ingest·daily·forecast | 9초 × 3 | 12~13초 × 3 (windfc 파드 기동 + 계산) |
| has_training·has_more·run_again | 9초 × 3 | 7초 × 3 (Airflow 태스크 기동만) |

| 변경 | 내용 | 줄어드는 것 |
|---|---|---|
| ① LocalExecutor | Airflow executor를 `KubernetesExecutor,LocalExecutor`로 두고 windfc DAG 태스크만 LocalExecutor(스케줄러 안)에서 실행. windfc 작업은 여전히 KubernetesPodOperator의 windfc 파드에서 돈다. 차트는 Local이 있으면 스케줄러에 git-sync·DAG 폴더를 붙이고, `workers.persistence`를 꺼서 스케줄러를 Deployment로 유지 (`stage4/values.yaml`) | 태스크마다 워커 파드 대기 9초 |
| ② `windfc tick` (0.5.2) | 학습이 없는 날은 적재 → 실측·대결 → 다음 날 예측을 windfc 파드 하나로. 학습하는 월말은 지금처럼 prepare → train → register → evaluate_prev → forecast 태스크 (UI에서 학습 단계가 보이게) | windfc 파드 3개 → 1개 |
| ③ 간격 공급 | `windfc_feed`의 `interval`(초) > 0이면 실행 1번에 하루치만 보내고, 실행 시작부터 interval초 뒤 남은 틱 수로 자신을 다시 실행 | 틱을 시나리오 시간처럼 일정 간격으로 |

- **유지한 것**: 실행 1번 = 하루 (처음 결정 A). 밀린 날을 한 실행에서 여러 날 처리하는 방식(④)은 쓰지 않았다 (실행과 하루의 대응, UI 단위 유지)
- **대가**: 학습 없는 날 UI에는 `tick` 태스크 하나 (단계별 출력은 로그). Airflow 설정에 LocalExecutor가 없으면 DAG가 import 오류 → **Helm 설정을 먼저 바꾸고 DAG를 머지**
- **예상**: 하루 15~25초 (호스트에서 다시 측정). 운영 구간 122틱 × 30초 ≈ 1시간 (`stage5/verify.sh`의 `FEED_INTERVAL`, 기본 30)
- **로컬 확인**: Airflow 3.2.2 `dag.test()`로 DAG 실행 로직을 그대로 돌리고 windfc 파드만 로컬 프로세스로 바꿈. 운영 전(244틱 한 번에 → tick이 학습할 월말 판단, 학습 경로에서 forecast는 학습 뒤), 운영 시작(tick이 9/1 예측, 학습 태스크 건너뜀), 간격 공급(3틱·6초: 1틱 보내고 약 7초 뒤 `{"days": 2, "interval": 6}`로 다시 실행), executor 설정에 LocalExecutor가 없으면 DAG import 오류
  - 같은 방식으로 1년 재생(운영 구간은 하루마다 `windfc_feed` 1틱 → `windfc_pipeline` 1번): 월말 운영 중 학습(9/30 틱: tick이 실측·채점 → 학습·등록·대결 시작 → forecast) 포함, `check_serving.py` 전 항목 통과. 예측·대결·champion 이력이 로컬 재생 ③과 같다
- **호스트 결과 (2026-12-07, 0.5.2)**: 운영 전 2분, 운영 구간 66분(하루당 31~32초 = 공급 간격 30초). `check_serving.py` 전 항목 통과. champion 이력 v1(9/1~) → v2(10/11~) → v4(12/9~), v3 탈락, v5 진행 중. 9~12월 champion LightGBM NMAE 17.18%, 기준선 19.56%

| 측정 (Airflow 메타DB, 124실행) | 평균 | 최대 |
|---|---|---|
| `windfc_pipeline` 실행 1번 | 12.8초 | 57.3초 (학습하는 월말) |
| `tick` | 5.6초 | 19.6초 |
| `has_training`·`has_more` | 0.2초 | 0.4초 |
| 학습 태스크 (5번): prepare · register · evaluate_prev · train · forecast | 10.0 · 7.6 · 5.8 · 5.4 · 5.3초 | |

  - 병목은 공급 간격(30초)이었다. 그 아래 바닥은 실행 1번의 고정 비용: 태스크 약 6초(대부분 windfc 파드 기동·import) + 태스크 사이 스케줄링 약 7초. `run_again`은 한 번도 실행되지 않았다 (파이프라인이 매번 다음 틱 전에 끝남)
  - 공급기도 같은 구조다: 하루마다 실행 1번 + windfc 파드 1개, 매번 원본 1년치를 읽어 자른다

### 재생 속도 2 (2026-12-07 결정, windfc 0.5.3)
목표: 운영 구간을 **하루 5초 간격**으로 흘려보낸다 (122틱 ≈ 10분). 실행 1번 = 하루인 구조에서는 공급·파이프라인 모두 하루 약 13초가 바닥이므로, 고정 비용을 여러 날이 나눠 내게 바꾼다 (0.5.2에서 쓰지 않은 ④)

| 변경 | 내용 |
|---|---|
| 공급기 | `interval` > 0이면 첫 틱을 보내고(→ LANDING, 파이프라인 시작) 나머지는 `feed_rest` 파드 하나에서 interval초 간격으로 보낸다 (`windfc feed --interval`, k번째 틱 = 시작 + k × interval). 자신을 다시 실행하던 방식(`pace`·`feed_next`)은 없앴다 |
| `windfc tick` | 운영 중(champion 있음)에는 적재 → 실측·대결 → 다음 날 예측을 **하루씩 반복**한다. 남은 날이 없으면 다음 날 manifest를 `--wait`초(DAG `WAIT` = 30)까지 1초마다 확인하며 기다린다. 학습할 월말이나 기다림이 끝나면 멈춘다. 운영 전(묶음 적재)은 0.5.2와 같다 |
| `has_more` | 남은 날이 있거나 **학습했으면** 다시 실행 → 학습하는 동안(약 1분) 공급기가 보낸 날을 다음 실행이 이어받는다 |
| `stage5/verify.sh` | `FEED_INTERVAL` 기본 30 → 5 |

- **같은 것**: 하루 단위 순서(적재 → 채점·승격 → 다음 날 예측)와 시점 규칙. 한 파드 안에서 날짜 순서대로 돌므로 예측·대결 결과는 같아야 한다 (`check_serving.py`로 확인)
- **대가**: 실행 1번 = 여러 날 (처음 결정 A를 바꿈). 어느 날을 처리했는지는 tick 로그(`TICK <날짜>: <초>`)와 XCom `processed`. 학습 직후에는 며칠이 밀렸다가 따라잡는다 (평균 5초). 처리할 날이 없는 실행(운영 시작의 수동 실행, 공급 끝의 LANDING)은 마지막 날 예측을 같은 값으로 다시 쓰고 `WAIT`초 기다린 뒤 끝난다
- **조건**: 공급 간격 < `WAIT`. 길면 tick이 기다리다 멈추고, 남은 날은 공급이 끝날 때(LANDING) 몰아서 처리된다 (결과는 같다). 하루 순수 처리(tick 로그의 `TICK` 초)가 공급 간격보다 길면 계속 밀린다
- **로컬 확인**: `stage3/tests/test_tick.py` (가짜 데이터, daily·forecast는 호출 기록으로 바꿈, 통과): 간격 공급 시간, 운영 전 묶음 적재는 그대로, 공급이 오는 동안 4/1~4/30을 한 실행에서 하루씩 daily → forecast 하고 월말에서 멈춤, 학습 뒤 도착한 날을 이어받고 wait초 뒤 멈춤, 새 날 없는 실행은 예측 한 번
- **호스트 검증 (2026-12-07, 0.5.3, 통과)**: `stage3/build.sh` → `stage5/verify.sh --reset` (PR이 이미지 빌드보다 먼저 머지됐지만 그사이 windfc DAG 실행이 없어 영향 없음)
  - 운영 전 2분, 운영 구간 **12분** (0.5.2: 66분). 하루당 5~6초 = 공급 간격 5초를 따라감. 학습 직후 밀린 날은 1분 안에 따라잡음 (예: 9/30 학습 중 → 1분 뒤 10/19)
  - `windfc_pipeline` 실행 9개 (0.5.2: 124개)
  - `check_serving.py` 전 항목 통과. champion 이력 v1(9/1~) → v2(10/11~) → v4(12/9~), 대결 결과, 9~12월 NMAE(LightGBM 17.18%, 기준선 19.56%)가 0.5.2와 같다
  - 하루 순수 처리 시간(tick 로그 `TICK` 초)은 따로 모으지 않았다. 공급 간격 5초 아래인 것만 확인됨

### windfc 0.6.0: API (2026-12-07 작성, 로컬 확인, 호스트 검증 통과)
5단계 설계의 실시간 추론 경로. 요청이 오면 S3의 GFS 회차와 지금의 `champion`으로 바로 계산한다 (DB의 배치 결과를 읽지 않음).

| 변경 | 내용 |
|---|---|
| `api.py` (새 모듈), `api` 명령 | FastAPI. `GET /forecast?date=D`: 전날 12 UTC 회차(`raw/gfs/<D-1>.csv`)로 D일 8구간 LightGBM·기준선 예측, 응답에 모델 버전·run_id·GFS 회차. `GET /model`: 들고 있는 champion과 마지막 alias 확인 결과. `GET /health`: 프로브 |
| `serving.day_rows`, `predict_day` | 배치 `forecast`의 피처·예측 부분을 떼어 API와 같이 쓴다 (학습·서빙 불일치 방지). 배치 결과는 그대로 |
| `registry.champion_model_version` | MLflow가 "없음"이라고 답한 경우(등록 모델 없음 `RESOURCE_DOES_NOT_EXIST`, alias 없음 `INVALID_PARAMETER_VALUE`)만 None, 연결 실패는 예외. `champion_version`도 이것을 쓴다 |
| requirements | `fastapi==0.165.1`, `uvicorn==0.55.0` (mlflow-skinny 의존성으로 이미 들어 있던 버전을 고정) |
| 배포 (`stage5/install-api.sh`, `stage5/k8s/api.yaml`) | 네임스페이스 `windfc`, Deployment·Service `windfc-api:8000`, uid 10001. Secret `windfc-api-env` (저장소·MLflow, 4단계 `windfc-env`와 같은 값. DB 접속 정보 없음). 접속 `kubectl -n windfc port-forward svc/windfc-api 18000:8000` |

- **지난 날짜**: 지금의 champion으로 다시 계산한다. 그날 실제로 쓰인 예측(그날의 champion)은 DB `forecast`에 있고 Grafana가 보여 준다. 그래서 "curl 응답 = DB" 확인은 지금 champion이 예측한 마지막 대상일로 한다
- **오류 응답**: champion 없음 503, 전날 회차가 적재되지 않음 404 (적재된 데이터만 쓴다: 시점 원칙), 날짜 형식 422

**alias 확인 주기: 10초 (2026-12-07 결정)**
- 시나리오는 재생뿐이고 2018-12-31에 끝난다. API 확인은 재생이 끝난 뒤(alias가 고정된 상태)에만 하고, 마지막 승격(12/9 틱)은 재생이 끝나기 몇 분 전이다. 주기가 영향을 주는 곳은 롤백 확인에서 검증이 기다리는 시간뿐이라 짧게 둔다
- 재생 중에 API를 부르면 하루 5초라 시나리오로 최대 2일 늦게 따라간다. 재생 중 API 응답은 검증 대상이 아니고, API는 원래 "지금의 champion으로 계산"이라 늦게 따라가도 새로운 종류의 불일치는 생기지 않는다
- 확인 한 번이 MLflow 장애로 오래 매달리지 않게 재시도 2번·시간 제한 10초 (`k8s/api.yaml`. MLflow 기본은 7번·120초)

**주기와 별개로 막은 것**
| 문제 | 대응 | 확인 |
|---|---|---|
| `stage5/verify.sh --reset`은 등록 모델을 지운다 → 다음 재생의 버전 번호가 v1부터 다시. API가 이전 재생의 v4를 들고 있고 새 재생도 v4가 champion으로 끝나면, 번호 비교로는 "안 바뀜"으로 보고 지워진 모델로 응답한다 | 버전 번호가 아니라 **run_id**로 비교 | `test_api.py` 5): 등록 모델을 지우고 다른 모델을 v1로 다시 등록 → 다시 불러옴. 음성 대조: 번호 비교로 바꾸면 이 항목만 실패 |
| reset 직후 ~ 8/31 틱은 champion이 없다 | MLflow가 "없음"이라고 답하면 모델을 내려놓고 503, 계속 확인 | `test_api.py` 1)·6), `check_api.py` 5) |
| MLflow에 닿지 않을 때 | 들고 있던 모델로 계속 응답, `/model`에 오류 표시. 예전 `champion_version`은 모든 MLflow 오류를 "없음"으로 봐서 **파이프라인도** MLflow가 잠깐 죽으면 운영 전으로 판단했다(그날 예측을 조용히 건너뛰고, `--one-day-if-champion`이 묶음 적재). 이제는 tick·forecast가 실패해 DAG에 드러난다 | `test_api.py` 4) |
| 검증이 정해진 시간만 기다리면 느리거나 불안정 | 응답과 `/model`에 버전·run_id를 넣고, 검증은 그 값이 alias와 같아질 때까지 기다린다 (최대 `API_WAIT` 60초) | `check_api.py` 1)·4)·5) |
| 롤백 확인이 alias를 바꾼 채 끝나면 `check_serving.py` ③(현재 alias)이 다음 실행에서 실패 | `check_api.py`는 `check_serving.py` 다음에 실행하고, 실패해도(`finally`) alias를 원래 버전으로 되돌린 뒤 API가 따라왔는지 확인. alias는 `MlflowClient`로 직접 옮긴다 (`windfc champion`은 `champion_reason` 태그를 남겨 재생 기록을 바꿈) | `check_api.py` 마지막 항목 |

**검증 (`stage5/verify.sh` 5단계, `check_api.py`)**: ① API champion = alias(버전·run_id) ② `curl /forecast` = 같은 날 DB champion 예측 (값까지) ③ 적재 안 된 회차 404, 날짜 형식 422 ④ 롤백: alias를 첫 champion(운영 시작 모델 v1)으로 옮기면 재배포 없이 API가 바뀌고, 9/1 응답 = 그날 DB champion 예측 ⑤ alias 삭제 → 503 ⑥ 원래 alias로 되돌림

**로컬 확인 (2026-12-07, 통과)**
- `stage3/tests/test_api.py` (새 테스트, 가짜 데이터, 로컬 MLflow 3.18.0 서버(sqlite)·PostgreSQL 16): 위 표 항목과 응답 = 배치 `forecast`가 쓴 DB 행 = `predict` 명령 경로(모델 파일), alias 이동·롤백, 확인 주기 0.5초로 띄우면 0.5초 안에 따라감
- `check_api.py`: 로컬 uvicorn(주기 2초)·MLflow·Postgres로 실행, 전 항목 통과 8초. 음성 대조: DB 예측 한 구간을 0.01kW 바꾸면 ②가 실패
- 기존 `test_serving.py`·`test_tick.py`·`test_pipeline.py` 통과 (배치 forecast를 나눈 영향 없음)

**호스트 (2026-12-07)**: `stage3/build.sh` 성공(`pip check` 이상 없음, 0.5.3과 패키지 버전 같음 + fastapi 0.165.1·uvicorn 0.55.0) → `IMAGE=localhost:5000/windfc:0.6.0 REF=/data/mlops/ref/windfc-0.2.0 stage3/verify.sh` 통과 (1)~5) 0단계·0.2.0 기준과 동일, 회귀 없음) → `stage5/install-api.sh` 성공 (rollout 완료). API 응답 확인은 `stage5/verify.sh`에서

### 5단계 Grafana (`stage5/install-grafana.sh`, 2026-12-07 작성·호스트 설치·검증 통과)
| 항목 | 값 |
|---|---|
| 차트 | `prometheus-community/kube-prometheus-stack` **94.5.0** (operator v0.95.2). 작성 환경에서 차트 저장소에 접근하지 못해 첫 설치(2026-12-07) 때 저장소 최신으로 정하고 `KPS_CHART_VERSION` 기본값으로 고정했다 |
| k8s | 네임스페이스 `monitoring`, 릴리스 `kps`. Prometheus·Alertmanager도 설치되지만 7단계에서 쓴다 |
| 관리자 | `/etc/mlops/grafana.env`(root 600, 처음에만 생성) → Secret `grafana-admin` |
| 데이터 소스 | `windfc` (uid `windfc-pg`): `postgres.infra.svc.cluster.local:5432` DB `windfc`, 읽기 role `windfc_ro`. 비밀번호가 있어 Secret `windfc-datasource`(라벨 `grafana_datasource=1`)로 넣고 사이드카가 읽는다 |
| 대시보드 | `stage5/grafana/windfc.json`(git) → ConfigMap `windfc-dashboards`(라벨 `grafana_dashboard=1`). uid `windfc`, 기간 2018-09-01 ~ 2019-01-01 UTC. JSON을 고치고 스크립트를 다시 실행하면 갱신 |
| k3s 맞춤 | controller-manager·scheduler·proxy·etcd 수집을 끈다 (k3s는 한 프로세스라 엔드포인트가 없어 항상 TargetDown) |
| UI | `kubectl -n monitoring port-forward svc/kps-grafana 13000:80` → `http://localhost:13000` |

- **패널**: 실측 vs 예측(champion·기준선·challenger, 3시간 kW) / 일별 NMAE(champion·기준선, valid 구간) / 기간 NMAE / champion 모델 버전(승격·롤백 이력) / 7일 대결 표 / 대결 날짜별 표. NMAE 분모는 SQL 안의 3,600 (`common.CAP_KW`)
- 데이터 소스·대시보드는 매번 git과 Secret에서 다시 만들므로 Grafana 저장소(PVC)는 끈다
- **검증 (`stage5/verify.sh` 6단계, `check_grafana.py`)**: ① Grafana 상태, 데이터 소스 접속(health) ② 배포된 대시보드 = git(패널 제목·SQL) ③ 패널마다 Grafana가 대시보드 기간으로 SQL을 실행해 행이 나옴 ④ 기간 NMAE 표시 = DB에서 따로 계산한 값, 대결 표 행 수 = DB
- **로컬 확인 (2026-12-07)**: 패널 SQL 6개를 PostgreSQL 16의 가짜 데이터로 실행(Grafana 시간 매크로를 바꿔 넣음) → 모두 행이 나옴. `check_grafana.py`는 Grafana HTTP API를 흉내 낸 임시 서버(쿼리를 Postgres에서 실행)로 전 항목 통과, 음성 대조: 배포본의 분모를 3,619로 바꾸면 ②·④ 실패. **Grafana 자체·차트 값·사이드카 동작은 로컬에서 확인하지 못했다** (작업 환경에서 Grafana·차트 저장소 접근이 막힘) → 호스트 설치에서 처음 확인
- **호스트 설치 (2026-12-07)**: `install-grafana.sh` 성공. 차트 94.5.0 설치(릴리스 `kps` deployed), Grafana·operator·kube-state-metrics rollout 완료. 사이드카가 데이터 소스·대시보드를 읽었는지와 패널 데이터는 `stage5/verify.sh`의 `check_grafana.py`에서 확인
- 차트 설치 메시지(NOTES)는 차트가 만든 Secret `kps-grafana`의 비밀번호를 안내하지만, 이 설치는 `grafana-admin`(= `/etc/mlops/grafana.env`)을 쓴다

### 5단계 호스트 검증 (2026-12-07, windfc 0.6.0, 통과)
`stage5/verify.sh --reset` (PR 머지 뒤, 이미지는 머지 전에 빌드: 수동 배포 절차대로). 전 단계 통과
- **재생**: 운영 전 2분, 9/1 예측 1분, 운영 구간 12분 (하루당 4~6초, `windfc_pipeline` 실행 9번 모두 성공). 0.5.3과 같다
- **`check_serving.py`** 전 항목 통과. 결과가 0.5.2·0.5.3과 같다: 등록 5개, 대결 v2 승격(4/7) · v3 탈락(3/7) · v4 승격(5/7) · v5 진행 중, champion 이력 v1(9/1~) → v2(10/11~) → v4(12/9~), 예측 1,176행(champion 976 + challenger 200) 재계산 = DB, 9월 = 정답, 9~12월 NMAE LightGBM 17.18% / 기준선 19.56% (899구간) → 0.6.0의 배치 forecast 분리·champion 조회 변경이 결과를 바꾸지 않음
- **`check_api.py`** 전 항목 통과: API champion = alias v4(0초, 이미 따라와 있음), `curl /forecast?date=2018-12-31` = DB champion 예측, 404·422, **롤백 v4 → v1이 재배포 없이 8초 안에 반영되고 9/1 응답 = 그날 DB 예측**, alias 삭제 10초 안에 503, 원래 v4로 되돌림(10초). 반영 시간은 확인 주기 10초 안
  - API는 `--reset`(등록 모델 삭제)과 재생 내내 떠 있었다. 재생 끝의 v4는 이전 재생의 v4와 다른 모델이고, API는 새 run_id(662d2050)를 들고 있었다
- **`check_grafana.py`** 전 항목 통과: Grafana 13.3.2, 사이드카가 넣은 데이터 소스 `windfc-pg` 접속 정상, 대시보드 = git(6개 패널), 패널마다 데이터(실측 vs 예측 976행, 일별 NMAE 115행, 대결 4행, 대결 날짜별 25행), 기간 NMAE 표시 17.18% / 19.56% = DB에서 따로 계산, 대결 표 4행 = DB
- 고친 것: `stage5/verify.sh`가 처음부터 git에 실행 권한 없이(644) 올라가 있어 `bash stage5/verify.sh`로 실행했다 → 755로 고침

### CI/CD 결정 (2026-12-07): 필요성은 정리하고, 구현은 수동 절차로
**결정: CI/CD 자동화(GitHub Actions 러너, Argo CD)는 구현하지 않는다.** 지금처럼 사람이 호스트에서 정해진 순서로 빌드·검증·배포한다. 다만 필요성과 이 프로젝트에서 실제로 겪은 사례를 근거로 남긴다 (실제 서비스라면 도입할 것, 면접 4-5 질문 대비).

**CI/CD가 하는 일과 러너**
- CI/CD는 "코드 변경 → 테스트 → 이미지 빌드·푸시 → 배포"를 정해진 순서로 자동 실행한다. GitHub Actions에서는 workflow 파일에 순서를 적고, 그 작업을 실제로 실행하는 컴퓨터가 **러너**다
- 이 프로젝트의 배포 대상(로컬 레지스트리 `localhost:5000`, k3s API)은 LAN에도 열려 있지 않아 GitHub 클라우드 러너가 닿지 못한다. 그래서 러너 위치가 별도 결정이 된다: 호스트 셀프호스트 러너 / k3s 안 러너(Actions Runner Controller) / GitHub 러너 + GHCR + Argo CD(클러스터가 끌어오는 pull 방식) / 터널. 공개 저장소에 셀프호스트 러너를 붙이면 fork PR 코드가 호스트에서 실행될 수 있어 실행 조건 제한이 필요하다

**이 프로젝트에서 겪은 사례 (수동 절차의 약점)**
| 사례 | 무슨 일이 있었나 | CI/CD가 있었다면 |
|---|---|---|
| 머지와 이미지 빌드 순서 (0.5.3, 2026-12-07) | git-sync는 main 머지 후 30초 안에 DAG를 클러스터에 넣는데, DAG가 가리키는 `windfc:0.5.3` 이미지는 사람이 나중에 빌드했다. 그사이 DAG 실행이 없어 영향이 없었을 뿐이다 (위 "재생 속도 2" 호스트 검증) | 이미지 빌드·푸시가 끝나야 DAG가 배포되는 순서를 workflow가 지킨다 |
| 설정 변경과 DAG 머지 순서 (0.5.2, 2026-12-05) | DAG가 LocalExecutor를 쓰게 바꾸면서 "Helm 설정을 먼저 바꾸고 DAG를 머지"해야 했다 (반대면 DAG import 오류). 순서는 계획서 메모로만 지켰다 | 인프라 변경 → DAG 배포를 한 파이프라인의 단계로 묶는다 |
| 이미지 태그를 여러 곳에서 손으로 올림 | 버전마다 `windfc/__init__.py`, `stage3/build.sh`, `dags/windfc_tasks.py`, `stage5/verify.sh`, (0.6.0부터) `stage5/install-api.sh`를 같이 고친다. 하나라도 빠지면 다른 이미지로 돈다 | 태그를 한 곳(커밋 등)에서 만들어 모든 곳에 넣는다 |
| 클러스터에 배포된 DAG가 어느 버전인지 | `stage5/verify.sh`가 시작할 때 메타DB의 DAG 소스로 확인한다. 처음 쓴 `airflow tasks list` 확인은 스케줄러 컨테이너에서 실패해 바꿨다 (2026-12-05) | 배포 단계가 배포한 버전을 기록한다 |
| 회귀 확인을 사람이 실행 | 버전마다 `stage3/tests/*.py`(가짜 데이터)와 `stage3/verify.sh`(0.2.0 기준 결과와 바이트 비교)를 사람이 돌린다 | PR마다 자동 실행, 통과해야 머지 |

**구현하지 않는 이유**
- 6단계 완료 조건 "alias를 되돌리면 이전 모델로 롤백"은 모델 교체(MLflow alias) 문제라 CI/CD 없이 5단계 API로 확인한다 (`check_api.py` ④)
- 1인 프로젝트이고 배포 대상이 호스트 하나라, 위 사례는 아래 순서를 지키면 막을 수 있다
- 러너를 붙이는 비용(공개 저장소 보안 제한, 또는 GHCR·Argo CD로 이미지 경로 변경 + 실제 데이터 검증은 여전히 호스트)이 이 규모에서 얻는 것보다 크다

**수동 배포 절차 (CI/CD 대신 지키는 순서)**: windfc 버전을 올릴 때
1. 작업 브랜치에서 이미지 태그를 위 파일 전부에서 바꾼다 (`grep -rn "windfc:<이전 버전>"`으로 남은 곳 확인). 로컬 테스트 `stage3/tests/*.py`
2. 호스트의 작업 브랜치 클론에서 `stage3/build.sh` → `IMAGE=<새 이미지> REF=/data/mlops/ref/windfc-0.2.0 stage3/verify.sh` (회귀)
3. Helm 값·Secret이 바뀌면 해당 install 스크립트를 먼저 실행
4. 그다음 PR 머지 (git-sync가 DAG를 배포한다. 이미지가 레지스트리에 있는 상태)
5. API 이미지 교체(`stage5/install-api.sh`) → `stage5/verify.sh` (시작할 때 배포된 DAG·API 이미지를 확인)

### 7단계 설계 결정 (2026-12-07)
| 항목 | 결정 | 이유 |
|---|---|---|
| 트리거 흐름 | ① tick이 X일 처리(실측·채점·분해) 뒤 규칙을 판단하고, 조건이 맞으면 **결정 대기 상태로 멈춘다** (다음 날을 적재하지 않음) ② 결정 대기를 Prometheus 지표로 내보내 알림 규칙이 Alertmanager로 알림 ③ Alertmanager 웹훅이 Airflow 결정 DAG를 실행, DAG의 HITL(사람 판단) 태스크가 "재학습 / 안 함"을 받는다 ④ 선택 뒤 파이프라인이 X 다음 날부터 이어간다. 공급기(바깥 세상)는 그동안에도 하루씩 보내고, 파이프라인은 재개 후 밀린 날을 따라잡는다 | 재생은 하루 5초라 알림 → 사람 판단 사이에 날짜가 흘러가면 결정 시점이 실행마다 달라진다. 같은 X에서 멈추면 결과가 결정적이라 검증할 수 있다. 실제 운영에서도 "판단 전에는 자동으로 모델을 바꾸지 않는다"는 같은 구조 |
| 사람 역할 | 검증 스크립트가 Airflow API로 HITL 응답 | 5단계에서 champion 지정을 검증 스크립트가 사람 역할로 한 것과 같은 방식. HITL 연산자(`apache-airflow-providers-standard`)가 호스트 Airflow 3.2.2 이미지에 있는지는 구현 때 확인 |
| 드리프트 시나리오 | 자연 재생(2018년 그대로)은 회귀 확인과 오탐 측정에 쓴다. 검증용 **주입 재생**: 공급기가 대상일 11/01(GFS 회차 10/31 12 UTC)부터 GFS 풍속 3개(100m·10m 풍속, 10m 돌풍)를 0.8배로 보낸다. 파이프라인은 주입 여부를 모른다. 음성 사례로 터빈 정지(자연 정지 또는 주입 10/20~22)가 "터빈"으로 분류되고 재학습 신호가 나지 않는지 본다 | 2018년 GFS는 연중 같은 모델 버전(v14)이라 자연 입력 드리프트가 거의 없다 (7장). 6장 7단계 완료 조건이 "인위적 드리프트·인위적 정지" |
| Evidently | **별도 드리프트 서비스** `windfc-monitor` (`stage7/monitor/`, Evidently 0.7.23 + pandas 2.3.3, FastAPI). tick이 HTTP로 기준·비교 값을 보내 점수를 받는다. (2026-12-07 분석 후) **트리거가 아니라 참고 정보**: `resid` 드리프트 점수를 일 리포트·Grafana·알림 메시지에 사람 판단의 맥락으로 싣는다 | Evidently 0.7.23은 pandas 3에서 import가 실패한다(`infer_dtype_from_object` 없음). windfc는 0단계 결과 바이트 재현을 위해 pandas 3.1.1을 고정했으므로 한 이미지에 넣을 수 없다 |
| 드리프트로 재학습한 모델 | challenger로 등록하고 7일 대결 (월 학습과 같은 규칙). (2026-12-07 분석 후) 사람의 선택지는 "재학습 / 안 함" 두 가지로 유지. 실제 데이터에서 재학습이 주입 드리프트를 고치지 못한다는 결과(아래)는 기록만 하고, GFS 풍속 보정 같은 다른 조치는 넣지 않는다 | 승격 경로를 하나로 유지. 사람이 고른 것은 "재학습할지"이지 "바로 교체할지"가 아니다. 7단계 완료 조건은 "알림·재학습 동작"이다 |
| 재학습 신호 (2026-12-07 분석 후) | **최근 28일 풍속 몫 평균 \|mean(P − C(w))\| ≥ 12%p** (설비용량 대비). `gap7`(모델 − 기준선)과 Evidently 점수는 트리거로 쓰지 않는다 | 2018년 자연 재생 최악 10.15%p(11/12)라 자연 재생에서는 알림이 없고, 주입 재생은 11/08 무렵 알린다 (아래 2차 결과). 1년치로 정한 값이라 여유는 약 2%p뿐이다. 풍속 몫은 실측 출력을 쓰지 않아 터빈 정지에 흔들리지 않는다 |
| 규칙 기준값 | 호스트에서 실제 2018년 데이터로 분석해 정한다 (`stage7/analyze.sh`) | 7일 창(56구간)은 표본이 작아 같은 분포끼리도 Evidently 기본 기준(기준 1,000행 초과 시 정규화 Wasserstein 0.1)을 넘는다 (정규분포 2,000 vs 56: 0.135, 가짜 데이터 테스트: 0.23) |

**드리프트 서비스** (`stage7/monitor/`, 이미지 `windfc-monitor:0.1.1`, `stage7/build-monitor.sh`. 0.1.1: 0.1.0 빌드에서 의존성으로 들어온 `wrapt` 2.6.0.dev1(개발판)을 안정판 `wrapt==2.5.2`로 고정, 코드는 같음)
- `POST /drift {method, threshold, columns: {이름: {reference, current}}}` → 열마다 `{score, method, threshold, drift, n_ref, n_cur}`. null은 버리고, 한쪽이 5개 미만이면 422. `drift`는 Evidently 판정 그대로 (p값 방법은 기준 아래, 거리 방법은 기준 이상)
- 로컬 테스트 `stage7/tests/test_monitor.py`: 같은 분포/0.8배 구분(K-S, Wasserstein), 기본값 선택, 점수 = scipy로 따로 계산한 값, 표본 부족 422 (통과)

**기준값 분석** (`stage7/analyze.sh` → `analyze.py`, 5단계 재생이 끝난 호스트에서 실행. 읽기만 함)
- 원본(S3 `source/`) 전체를 merge → table, 날짜별 champion(DB)으로 예측을 다시 계산한다. 자연 재생의 다시 계산한 예측·기준선·실측이 DB와 같아야 진행한다
- 시나리오 3개(natural, wind08, stop) × 9/1~12/31의 날짜별: 모델·기준선 NMAE, 최근 7일 (모델 − 기준선) `gap7`, 오차 분해(풍속 몫 P − C(w), 터빈 몫 C(w) − A, 합 = 편향), 드리프트 점수(GFS 100m 풍속 `ws`, 예보 편향 `resid` = 터빈 풍속 − GFS 풍속 / 7·14일 창 / K-S p값·정규화 Wasserstein, 기준 = 그날 champion의 학습 정상 구간)
- 요약: 지표마다 "자연 재생 전 기간 최악값"과 "주입 후 그 값을 처음 넘는 날"(오탐 없이 몇 일 만에 잡는가)
- 로컬 테스트 `stage7/tests/test_analyze.py` (가짜 2018년 데이터, 운영 경로로 DB를 채운 뒤 실행): 재계산 = DB, 11/01 전 = 자연, 이후 풍속 = 0.8배, 정지 3일은 비정상 8구간이고 오차가 거의 터빈 몫, 편향 = 풍속 몫 + 터빈 몫 (통과)
- 1차 호스트 결과 (2026-12-07, 재계산 = DB 일치): 아래 가설대로 `gap7`은 주입을 못 잡았다 (0/61일). `ws` 드리프트는 계절 때문에 자연 재생이 더 크게 나와(10/01 K-S p 1e-19, 기준 = 1~8월) 쓸 수 없다. `resid` 드리프트와 7일 풍속 몫은 11/01부터 반응하지만, 자연 재생에도 10월 말~11월 초 2주간 풍속 몫 −13~−16%p 구간이 있어 겹친다 (넘는 날 6~17/61). 터빈 정지는 터빈 몫(8·20·43%p)으로 분류됐다. → 긴 창(14~28일) 풍속 몫과 재학습 효과를 추가로 측정
- 가짜 데이터에서 본 것 (실제 데이터로 확인할 가설): GFS 풍속을 0.8배로 하면 **기준선도 같은 GFS를 쓰므로 함께 나빠져** `gap7`(모델 − 기준선)은 주입을 잡지 못했다 (11월 모델 10.0% vs 기준선 10.6%). 주입은 풍속 몫(11월 −9.4%p)과 `resid` 드리프트에서 바로 드러났다. 맞다면 7장의 "기준선보다 나쁜 날이 이어지면 재학습"만으로는 예보 쪽 변화를 못 잡으므로, 재학습 신호를 풍속 몫·`resid` 드리프트로 정한다

- 2차 호스트 결과 (2026-12-07): 풍속 몫 이동 평균의 자연 재생 최악값 vs 주입 후 넘는 날 = 7일 22.69%p, 8/61 / 14일 15.50%p, 18/61 / 21일 12.68%p, 30/61 / **28일 10.15%p, 52/61**. 자연 재생에는 10월 말~11월 중순 예보가 낮게 나온 구간이 있어 짧은 창은 주입과 구분되지 않는다. 28일 창의 주입 재생 값은 11/09 12.62, 11/16 15.62, 11/23 15.86, 11/30 12.51, 12/07 9.91%p
- 재학습 시험 (같은 날): 11/08·15·22·29에 재학습한 challenger의 14일 NMAE가 주입 재생 8번 모두 champion보다 나빴다 (예: 11/08 21.53 vs 20.32%). 최근 28일 가중(4배)도 마찬가지. 모델에 "11/01 이후"를 구분할 입력이 없고, 바뀐 데이터는 약 10개월 중 2~4주라 잡음처럼 섞인다. 실제로도 GFS 모델 교체 같은 입력 편향은 재학습보다 입력 보정으로 다루는 경우가 많다
- 같은 시험에서 7일 대결(4승 이상 승격)은 16번 중 5번 더 나쁜 challenger를 승격시켰다. 하루 단위 승패라 잡음이 크다. 5단계 규칙이라 지금은 기록만 한다
- 가짜 데이터의 가설("기준선도 함께 나빠져 `gap7`이 못 잡는다")은 실제 데이터에서도 맞았다 (11월 주입: 모델 20.42%, 기준선 24.61%)

### windfc 0.7.0: 오차 원인 리포트·재학습 판단 (2026-12-07 작성, 로컬 확인, 호스트 검증 통과)
| 변경 | 내용 |
|---|---|
| `report.py` (새 모듈) | 틱 X의 실측 적재·대결 채점 뒤 X일 리포트: 오차 분해(풍속 예측 몫 P − C(w), 터빈 몫 C(w) − A. 절댓값 평균이 큰 쪽이 원인), 28일 풍속 몫 신호, 참고 드리프트(드리프트 서비스, 최근 14일 `resid`, 닿지 않으면 비움). C(w) = 그날 champion 학습 정상 구간(`train/<until>/table_3h.csv`)의 터빈 풍속 → 출력 0.5 m/s 중앙값 곡선. 신호 = (최근 28일 풍속 몫 합) / 구간 수, 구간이 112개(28일 × 8 / 2) 미만이면 없음. \|신호\| ≥ 12%p이고 최근 28일 안에 판단이 없으면 판단 대기 기록 |
| `serving.tick` | 시작할 때 판단 대기가 있으면 아무것도 하지 않고 `paused`로 끝난다. 하루 처리 중 판단 대기가 생기면 그날 다음 날 예측까지 내고 멈춘다 (결과 `paused` = 그날). `windfc_pipeline`의 `has_more`는 `paused`면 다시 돌지 않는다 |
| 실측·예측 컬럼 | `actual.wind_ms`(터빈 실측 풍속 3시간 평균), `forecast.gfs_ws`(그 예측에 쓴 GFS 100m 풍속). 리포트가 다시 계산하지 않고 DB에서 읽는다 |
| DB (`stage5/schema.sql`) | `daily_report`(날짜별 NMAE·기준선, 풍속·터빈 몫, 원인, 비정상 구간 수, 신호, 참고 드리프트), `decision`(신호 날짜, 상태 pending/retrain/none, 판단 시각, 재학습 버전). `ALTER ... IF NOT EXISTS`라 `install-db.sh`를 다시 실행하면 된다 |
| 명령 | `decision-status --result`(판단 대기 → XCom: 날짜, 학습 기준일 = 다음 날, 신호, 참고 드리프트), `decide --choice retrain\|none`(재학습이면 until = 다음 날 버전을 기록), `feed --inject wind08,stop`(공급기 주입. 주입한 줄만 바꾸고 나머지는 바이트 그대로, manifest에는 흔적 없음) |
| API | `GET /metrics`: `windfc_decision_pending{day,signal}`(1/0), `windfc_signal_pct`, `windfc_resid_drift`, `windfc_report_day_seconds` (DB 읽기 role). `POST /alerts`: Alertmanager 웹훅, 판단 대기 알림이면 Airflow `windfc_decision`을 run_id `decision-<날짜>`로 실행 (반복 알림은 409 → 한 번만. 실패하면 502로 답해 Alertmanager가 다시 보냄). 예측 경로는 그대로 DB를 쓰지 않는다. Secret `windfc-api-env`에 `WINDFC_DB_URL`(windfc_ro)·Airflow 접속 정보 추가 (`install-api.sh`) |
| DAG | `windfc_decision` (새): status → `HITLBranchOperator` choose("재학습" / "안 함", 제목·본문에 신호·참고 드리프트) → 재학습: prepare → train → register(challenger, 7일 대결) → forecast(다음 날 challenger 예측) → decide / 안 함: decide → `windfc_pipeline` 다시 실행. `windfc_feed`: 값 `inject`. 파드에 `MONITOR_URL` |
| k8s (`stage7/install.sh`) | `windfc-monitor` Deployment·Service(`stage7/k8s/monitor.yaml`), ServiceMonitor·PrometheusRule `WindfcDecisionPending`(`stage7/k8s/alert.yaml`, 라벨 `release: kps`), 대시보드 "windfc 오차 원인·재학습 판단 (7단계)"(`stage7/grafana/`). Alertmanager 경로·웹훅은 `stage5/kps-values.yaml` (`install-grafana.sh` 다시 실행) |

- **호스트에서 확인한 것 (구현 전)**: Airflow 이미지의 `apache-airflow-providers-standard` 1.13.1에 HITL 연산자가 있다. auth manager는 FAB라 API 토큰은 `POST /auth/token`. HITL 응답 API는 Airflow 3.2.2 패키지 소스로 확인: `GET /api/v2/dags/{dag}/dagRuns/{run}/hitlDetails`, `PATCH .../taskInstances/{task}/-1/hitlDetails {"chosen_options": [...]}` (`stage7/hitl.py`가 사람 역할로 쓴다). HITL 태스크는 triggerer에서 기다린다
- **로컬 확인 (통과)**: `stage3/tests/test_report.py` (새, 가짜 2018년 데이터, 로컬 MLflow·Postgres·드리프트 서비스): GFS × 0.6 주입 → 5/16 판단 대기(신호 −12.71%p)로 멈춤, 신호 = 따로 계산한 값, 정지 3일 = "터빈", `/metrics`·`/alerts`(가짜 Airflow 서버, 두 번째는 already), 안 함 → 28일 뒤 다음 판단 대기, 재학습 → until 다음 날 challenger·대결 시작·다음 날 challenger 예측 → 재개. `stage3/tests/test_feed_inject.py` (새): 주입 없음 = 원본 바이트, wind08은 10/31 회차부터 풍속 3개만 × 0.8, stop은 10/20~22 출력만 0, manifest 같음. `stage7/hitl.py`는 가짜 Airflow 서버로 확인. 기존 `test_pipeline`·`test_serving`·`test_tick`·`test_api`·`test_monitor`·`test_analyze` 통과
- **검증 (`stage7/verify.sh`)**: `natural [--reset]` = `stage5/verify.sh` 그대로(판단 대기가 생기면 재생이 멈춰 실패) + 리포트 122일, 판단 대기 0건, Prometheus 수집·지표 0·알림 없음. `inject [--reset]` = 주입 재생, 판단 대기가 생기면 알림으로 `decision-<날짜>` 실행이 뜨는지 보고 사람 역할로 답한다(첫 번째 재학습, 이후 안 함). 확인: 10/20~22 원인 "터빈"·11월 전 판단 대기 없음, 첫 판단 대기 11월·신호 ≤ −12, 재학습 버전 until = 판단일 + 1, 대결이 그날 시작, 이후 판단은 안 함이고 28일 간격
- **호스트 검증 (2026-12-08, 통과)**: `stage7/build-monitor.sh`(0.1.1, `wrapt==2.5.2`) → `install-db.sh`·`install-grafana.sh`·`install-api.sh` → 머지(PR #9) → `stage7/install.sh`
  - `natural --reset`: `stage5/verify.sh` 전 항목 통과(운영 구간 12분, 대결·승격 v1 → v2 → v4, `check_api`·`check_grafana` 통과), 리포트 122일, 참고 드리프트 116일, **판단 대기 0건 (최대 \|신호\| 10.15%p, 11/12 = 분석값)**, Prometheus 수집·`windfc_decision_pending` 0·알림 없음. 원인: 터빈 10일, 풍속 예측 105일, 실측 없음 7일
  - `inject --reset`: 정지 주입 10/20~22 → 원인 "터빈"(비정상 6·8·8구간), 10월 최대 \|신호\| 8.26%p로 판단 대기 없음. 풍속 주입 → **11/05 판단 대기(신호 −12.38%p, 참고 드리프트 0.760)** → 49초 뒤 알림으로 `decision-2018-11-05` 실행 → 사람 역할 "재학습" → v4(until 11/06) challenger, 11/06 대결 시작 → 승격(promoted) → 파이프라인 재개, 12/31까지 처리 (운영 구간 12분). 원인: 터빈 13일(자연 + 3일), 풍속 예측 102일. 최대 \|신호\| 16.61%p(11/20)
  - 판단 대기 11/05는 분석과 어긋나지 않는다: 분석 요약은 28일 창 값을 7일 간격(11/09 12.62%p, …)으로만 출력해서 "11/08 무렵"이라고 적었다. 신호 정의(예측과 C(w)가 있는 모든 구간의 평균, 112구간 이상)는 분석과 리포트가 같고, 자연 재생 최악값도 같은 10.15%p(11/12)로 나왔다
  - 두 번째 판단 대기는 없었다: 28일 억제가 끝나는 12/03에는 신호가 12%p 아래로 내려왔다 (분석의 12/07 9.91%p와 같은 흐름). 그래서 "안 함" 경로는 호스트에서는 실행되지 않았고 로컬 `test_report.py`로만 확인했다
  - 재학습 v4는 7일 대결에서 승격됐다. 분석에서는 11/08 재학습 challenger의 14일 NMAE가 champion보다 나빴고(21.53 vs 20.32%), 7일 대결은 더 나쁜 challenger를 16번 중 5번 승격시켰다. 이번 승격이 실제 개선인지는 확인하지 않았다 (5장 "7단계 설계 결정": 대결 규칙은 기록만)
  - 진행 출력의 마지막 리포트 조회 SQL 오류(집계·비집계 혼용)는 출력만 비고 검증에는 영향이 없었다. 머지 후 수정

### 8단계 설계 결정 (2026-12-08)
7단계 분석에서 남은 두 문제를 다룬다 (위 "7단계 설계 결정"의 재학습 시험).
- 7일 대결(4승 이상 승격)이 16번 중 5번 더 나쁜 challenger를 승격시켰다 → **① 승격 규칙 보강**
- GFS ×0.8 주입 드리프트는 재학습으로 고쳐지지 않았다 (challenger 8번 모두 champion보다 나쁨) → **② 입력 보정** (호스트 분석 결과 미채택, 아래 "② 결정"). 다른 모델(LSTM 등)을 경쟁시키는 것은 처방이 아니다: 같은 데이터·입력으로는 어떤 모델도 "11/01 이후"를 구분하지 못하고, 잡음이 큰 승격 규칙에 후보만 늘리면 우연히 이기는 나쁜 모델이 더 자주 승격된다
- 순서: ① 먼저. 나쁜 모델을 막는 안전장치가 있어야 ②로 만든 모델도 같은 규칙으로 검증할 수 있다. ②는 ① 호스트 검증 뒤 따로 설계한다

**① 승격 규칙**

| 항목 | 결정 | 이유 |
|---|---|---|
| 대결 기간 | **7일 유지** (8구간 모두 실측이 있는 날만 세는 것도 그대로) | 월 1회 학습이라 다음 달 모델이 나오기 전에 끝나야 한다. 대가: 검정력이 낮다 (아래 시뮬레이션) |
| 판단 지표 | 승패 대신 **7일 개선폭** = mean(champion NMAE − challenger NMAE), 일별 차이의 평균 (%p) | 승패는 크기를 버린다: 4일 조금 이기고 3일 크게 져도 승격됐다. 하루가 모두 8구간이라 7일 전체 NMAE의 차이와 같다 |
| 최소 개선폭 | **개선폭 ≥ 0.5%p** (NMAE 약 20% 기준 상대 2.5%) | 같은 수준의 모델로 바꾸지 않는다. 흔히 쓰는 수준으로 고정하고 재생 결과로 조절 |
| 통계 검정 | **일별 차이 7개의 부호 뒤집기 순열 검정**(단측), **p < 0.05** | 아래 시뮬레이션에서 오탐 비율이 α 근처인(안정적인) 것은 일별 검정뿐이다. 128가지를 모두 세는 정확 검정이라 분포 가정이 없고 같은 입력이면 같은 결과. 하루 8구간을 하루로 묶어 날 안의 상관을 피한다 |
| 승격 조건 | 개선폭 ≥ 0.5%p **그리고** p < 0.05. 둘 다 같은 일별 차이로 계산 | 개선이 충분히 크고 우연이 아닐 때만 바꾼다 |
| 기록 | `trial.nmae_gain`, `trial.p_value` (새 컬럼), MLflow 태그 `trial_nmae_gain`·`trial_p_value`. 승 수(`wins`)·일별 승자는 기록으로 남긴다 | 판단을 기록으로 다시 계산할 수 있게 (5단계 검증 원칙) |
| 판단 시점·순서 | 그대로 (7일째 틱에 판단, 다음 날 예측부터 새 champion. 진 challenger는 그 달 비교 예측 중단, superseded 규칙 같음) | 바꾸는 것은 판단 식뿐 |

**검정 방법 비교 시뮬레이션** (`stage8/sim_promotion.py`, 7일 × 8구간, α = 0.05, 4,000번. 가정: 구간 오차 차이가 AR(1)로 이어지고 날마다 공통 성분, 두꺼운 꼬리. 실제 데이터가 아니다). 앞 값 = 상관 보통(phi 0.6, t30), 괄호 = 상관 강함·꼬리 두꺼움(phi 0.8, t4)

| 검정 | 실력이 같을 때 승격 비율 (오탐, 0.05여야 정상) | 실제로 나을 때 (mu 0.6) |
|---|---|---|
| 0.7.0 규칙 (7일 중 4승) | 0.51 (0.49) | 0.96 (0.84) |
| 구간 56개 Wilcoxon | 0.21 (0.29) | 0.89 (0.71) |
| Diebold-Mariano (구간 56개, HAC + HLN 보정) | 0.085 (0.12) | 0.71 (0.46) |
| 일별 차이 t검정 | 0.065 (0.095) | 0.64 (0.39) |
| **일별 차이 순열 검정** | **0.060 (0.090)** | **0.62 (0.37)** |

- 검정력이 높아 보이는 검정은 그만큼 오탐이 많다. 구간 56개 검정은 구간끼리 상관이 있는데 독립 표본처럼 세고, DM은 표본 56개로는 상관 보정이 모자란다
- 7일로는 안정성과 검정력을 함께 높일 수 없다. 검정력의 상한은 검정 방법이 아니라 독립적인 날의 수(7)가 정한다. 그래서 안정적인 쪽을 고르고, 승격이 드물어지는 것을 받아들인다 (실제로 나은 모델도 40~60%만 통과)
- 날끼리 상관(며칠 이어지는 날씨)이 강하면 일별 검정도 오탐이 9%까지 오른다. 실제 데이터에서 확인할 항목
- 0.7.0 규칙의 오탐 약 50%는 계산과도 맞다: 하루 승률 50%에서 7일 중 4승 이상 = 64/128. 하루 승률 40%(조금 나쁜 모델)면 약 29%로, 재학습 시험의 5/16(31%)과 비슷하다

**① 완료 확인 (호스트)**
- `stage5/verify.sh --reset` 통과: `check_serving.py`가 새 규칙을 다시 적용해 결과·개선폭·p값이 기록과 같은지 본다 (시점 누수·재현 원칙 그대로)
- `stage7/verify.sh natural --reset`·`inject --reset` 통과. 주의: 승격 결과가 바뀌면 날짜별 champion이 바뀌어 28일 신호도 바뀐다 (0.7.0 자연 재생 최대 10.15%p는 v1 → v2 → v4 이력 기준). 자연 재생에서 판단 대기가 생기면 실패하므로 새 이력에서 다시 확인한다
- `stage7/analyze.sh` 재학습 시험: 같은 16번에서 새 규칙이 더 나쁜 challenger를 몇 번 승격시키는지 (0.7.0 규칙 5번)

**② 입력 보정 (2026-12-08, 분석 → 미채택)**

처음 추천(이동 비율 28일 + 모델 입력 전 보정 + 사람 판단 선택지에 "보정")을 다시 따져 보니 근거가 약해, 7단계 재학습 신호처럼 호스트 분석으로 정한다.
- 선택지에 "보정"만 두면 판단 대기(주입 재생 11/05)에는 28일 창에 주입된 날이 5일뿐이라 보정이 3~4주 늦다
- "항상 적용"에 반대한 근거 중 "기존 검증을 고쳐야 한다"는 품질과 무관하고, "평소 잡음까지 보정한다"는 측정하지 않은 가설이다 (예보 편향은 며칠~몇 주 이어지는 일이 많아 실무 MOS는 항상 켠다)
- 칼만 필터는 측정 없이 뒤로 밀었다. 주입이 정확히 ×0.8이라 곱셈 보정에 유리한 시험이기도 하다

| 항목 | 결정 |
|---|---|
| 적용 위치 | **모델 입력 전 GFS 풍속 보정** (6개: s·e × 100m·10m 풍속, 10m 돌풍). 최근 편향을 피처로 넣는 안은 제외: 2018년 학습 데이터에 편향이 바뀐 구간이 거의 없어 7단계 재학습 실패와 같은 이유로 배울 것이 없다 |
| 보정값 | D일 보정값 = 최근 (Σ터빈 풍속 / ΣGFS 풍속) ÷ 그날 champion 학습 구간의 같은 값 (평소 1 근처). 정상 구간만, D일 전 실측만 쓴다 (D일 예측은 D-1일 틱) |
| 비교할 방법 | 이동 비율 7·14·28일, 칼만 필터(날마다 log 비율 관측, 랜덤워크, Q/R = 0.02·0.1) |
| 비교할 켜는 방식 | always(항상) / signal(28일 신호 다음 날부터 = 판단 대기에서 "보정" 선택) |
| 시나리오 | natural(평소에 해가 되는지), wind08(×0.8 회복 속도), windvar(풍속에 따라 다른 편향: 4 m/s ×0.7 ~ 16 m/s 이상 ×1.0, 곱셈 보정에 유리하지 않은 주입. 분석에서만) |
| 지표 | 기간별 NMAE (9~10월 = 주입 전 평소, 11/1~14 = 회복 속도, 11~12월), 날짜별 보정값 (wind08의 이상값 1.25) |

- 분석 뒤 정할 것(당시): 방법·창, 켜는 방식, 기준선 곡선에도 보정을 줄지 → 아래 결정으로 모두 불필요
- 로컬 확인: 가짜 1년치 데이터(실제 merge·table 경로, LightGBM 학습)로 7절을 실행. natural 보정값 0.97~1.01, wind08은 11월 중순 1.22~1.26으로 수렴(창이 길수록 늦음), signal은 신호 전 = 보정 없음, wind08 9~10월 = natural. 실행 중 날짜 서식 버그 1개를 찾아 고침
- 호스트: 자연 재생 DB 상태에서 `stage7/analyze.sh` (마지막 실행이 inject라 `stage7/verify.sh natural --reset` 먼저)

**② 호스트 분석 결과 (2026-12-08, windfc 0.8.0 자연 재생 DB, `stage7/verify.sh natural --reset` 통과 직후 `stage7/analyze.sh`)**

28일 신호 ≥ 12%p: natural 없음(signal = 보정 없음), wind08 11/05 → 보정 11/06부터, windvar 11/04 → 11/05부터. 기간별 NMAE % (괄호는 보정 없음과의 차, 음수 = 나아짐)

| 방법 · 켜는 방식 | natural 9~10월 | natural 11~12월 | wind08 11/1~14 | wind08 11~12월 | windvar 11/1~14 | windvar 11~12월 |
|---|---|---|---|---|---|---|
| 보정 없음 | 15.04 | 19.65 | 21.08 | **20.02** | 23.56 | 20.75 |
| ratio_7 always | 15.17 | 22.88 (+3.23) | 16.86 (−4.22) | 22.37 (+2.35) | 16.43 (−7.13) | 21.79 (+1.04) |
| ratio_14 always | 15.79 | 21.09 (+1.44) | 17.23 (−3.85) | 20.59 (+0.57) | 17.28 (−6.28) | **20.33 (−0.42)** |
| ratio_28 always | 15.46 | 20.70 (+1.05) | 18.33 (−2.75) | 20.81 (+0.79) | 19.29 (−4.27) | 20.75 (0) |
| kalman_0.02 always | 14.99 | 22.30 (+2.65) | 16.72 (−4.36) | 21.68 (+1.66) | **15.72 (−7.84)** | 21.40 (+0.65) |
| kalman_0.1 always | 15.39 | 22.69 (+3.04) | **16.38 (−4.70)** | 22.15 (+2.13) | 16.14 (−7.42) | 22.09 (+1.34) |
| signal (5가지) | = 보정 없음 | = 보정 없음 | 21.23~22.91 (+0.15~+1.83) | 21.35~23.20 (+1.33~+3.18) | 20.21~21.49 (−3.35~−2.07) | 21.00~22.87 (+0.25~+2.12) |

보정값 (always): natural도 0.90~1.47로 움직인다 (예: 11/08 ratio_14 1.331, 12/15 ratio_7 1.470). wind08은 이상값 1.25 대신 1.25~1.84 (자연 변동이 곱해짐)

- **always**: 주입 직후 2주는 2.7~4.7%p(windvar 4.3~7.8%p) 나아지지만, 자연 재생 11~12월을 1.0~3.2%p 망치고 wind08 2달 전체로도 보정 없음보다 나쁘다. 2달 전체로 이긴 것은 windvar × ratio_14(−0.42%p) 1건
- **signal** (처음 추천했던 방식): 이 방식을 위한 wind08에서도 두 기간 모두 보정 없음보다 나쁘다
- 원인 ① **보정값의 근거(터빈 풍속 ÷ GFS 풍속)가 평소에도 크게 움직이는데, 모델의 발전량 오차는 그것을 따르지 않는다.** natural 12월에 보정값은 "풍속을 5~47% 올려라"인데 모델은 오히려 과대 예측(편향 +5.06%)이었다. 출력은 풍속에 비례하지 않고(곡선이 꺾임), 모델이 GFS의 평소 편향을 이미 학습했기 때문으로 본다
- 원인 ② 그래서 wind08에서 과보정한다 (1.25 대신 최대 1.84)
- 참고: 보정 없이도 wind08의 11~12월 피해는 +0.37%p(20.02 vs 19.65)이고, 피해는 11/1~14(+3.85%p)에 몰려 있다. 그중 11/1~5는 신호 전이라 signal 방식으로는 원래 손댈 수 없다. 12월은 오히려 natural보다 낫다(19.56 vs 20.79): 분석의 모델은 자연 데이터로 학습한 버전이라, natural 12월의 과대 예측을 ×0.8이 우연히 상쇄했다

**② 결정: 미채택 (2026-12-08)**
- 시험한 보정 중 자연 재생을 망치지 않으면서 주입 드리프트를 2달 단위로 이기는 것이 없다 → 파이프라인·이미지는 0.8.0 그대로, 판단 대기 선택지도 "재학습 / 안 함" 유지
- 추가 시험(보정값을 풍속 비율이 아니라 발전량 오차가 가장 작아지는 값으로 찾기)은 하지 않는다: natural의 28일 풍속 몫도 −9~+2%p로 움직이고, 가장 느린 ratio_28조차 natural을 1.05%p 망쳤다. 지난 실측을 따라가는 보정은 자연 변동을 쫓을 가능성이 크다
- 입력 드리프트 대응은 사람의 몫으로 남긴다: 알림 → 판단 대기 → 리포트(풍속 몫)로 원인이 예보 입력임을 확인 → 데이터 출처(GFS 공급·터빈 풍속계) 점검. 재학습은 7단계 시험대로 고치지 못하고, ① 규칙이 나쁜 재학습 모델의 승격을 막는다
- 남기는 것: `stage7/analyze.py` 7절(보정 시험)은 이 결정의 근거로 남긴다. 결과 `correction.csv`

### windfc 0.8.0: 승격 규칙 (2026-12-08 작성, 로컬 확인)
| 변경 | 내용 |
|---|---|
| `trial.py` (새 모듈) | `decide(일별 차이) → (개선폭, p, 승격)`. 상수 `MIN_GAIN = 0.5`, `ALPHA = 0.05`. numpy만 쓴다. `serving.score_day`, `stage5/check_serving.py`, `stage7/analyze.py`가 같은 함수를 쓴다 |
| `serving.score_day` | 7일째 판단: 센 날의 champion·challenger NMAE(DB, 날짜순)로 `trial.decide`. `TRIAL_WINS` 삭제. 승격 이유·출력에 개선폭·p·승 수 |
| DB (`stage5/schema.sql`) | `trial.nmae_gain`, `trial.p_value` (`ALTER ... IF NOT EXISTS`, `install-db.sh` 다시 실행) |
| 검증·분석 | `check_serving.py`: 규칙 다시 적용 = 결과, 기록된 개선폭·p = 다시 계산. `stage7/analyze.py` 재학습 시험: 0.7.0 규칙과 새 규칙 판단을 나란히 출력 |
| Grafana | "7일 대결" 표에 개선폭·p 열, 설명 갱신 (`stage5/grafana/windfc.json`, `install-grafana.sh` 다시 실행) |
| 이미지 태그 | 수동 배포 절차대로 `windfc/__init__.py`, `stage3/build.sh`, `dags/windfc_tasks.py`, `stage5/verify.sh`, `stage5/install-api.sh`, `stage7/verify.sh`, `stage7/analyze.sh` → 0.8.0 |

- **로컬 확인 (통과)**: `stage3/tests/test_trial.py` (새, numpy만): p = 손으로 센 값(7일 모두 이김 1/128, 하루 작게 짐 2/128), 두 조건 중 하나만 맞으면 탈락, 0.7.0 규칙이 승격시키던 "4일 조금 이기고 3일 크게 짐"은 탈락, 실력이 같을 때 승격 비율 0.038 ≤ α. 로컬 Postgres(16)에 `schema.sql` 적용(두 번 적용해도 됨) 뒤 `score_day`를 7일 돌린 임시 확인(MLflow는 가짜): 4승 3패 → rejected·champion 그대로, 매일 1%p 나음(실측 빠진 날 건너뜀) → 판단 틱에 promoted·`set_champion`·태그, 매일 0.3%p 나음 → p 0.0078이지만 개선폭 미달로 rejected. `check_serving.py`의 다시 계산 경로(DataFrame)가 기록과 같은 값. 기존 `test_serving`·`test_tick`·`test_pipeline`·`test_feed_inject` 통과
- 로컬에서 돌리지 않은 것: `test_report`·`test_api` (MLflow 서버·드리프트 서비스 필요). 호스트 검증에서 같은 경로를 탄다
- **호스트 (2026-12-08, 머지 전 단계 통과)**: `stage3/build.sh`(0.8.0, 패키지 변화 없음) → `IMAGE=localhost:5000/windfc:0.8.0 REF=/data/mlops/ref/windfc-0.2.0 stage3/verify.sh` 1)~5) 통과(회귀 없음) → `install-db.sh`(`trial.nmae_gain`·`p_value` 추가) → `install-grafana.sh`(대시보드 갱신, kps revision 3). 처음에는 호스트 클론이 main인 채로 빌드해 0.7.0이 다시 만들어졌고, `verify.sh`를 IMAGE 없이 실행해 0.2.0 이미지로 돌다 멈췄다 (영향 없음, 아래 순서에 명시)
- **호스트 순서** (수동 배포 절차, 호스트 클론을 작업 브랜치로 바꾼 뒤): `stage3/build.sh` → `IMAGE=localhost:5000/windfc:0.8.0 REF=/data/mlops/ref/windfc-0.2.0 stage3/verify.sh`(회귀. IMAGE를 안 주면 기본값 0.2.0 이미지로 돈다) → `stage5/install-db.sh`(컬럼 추가) → `stage5/install-grafana.sh` → PR 머지 → `stage5/install-api.sh` → `stage5/verify.sh --reset` → `stage7/verify.sh natural --reset` → `stage7/analyze.sh`(자연 재생 DB가 필요하다: 자연 재생 예측 = DB부터 확인) → `stage7/verify.sh inject --reset`
- **호스트 (2026-12-08, 머지 후)**
  - `stage5/verify.sh --reset` 통과 (운영 구간 12분). 대결: v2 rejected(4승/7일, 개선 −0.28%p, p 0.570), v3 rejected(3/7, +1.33%p, p 0.203), v4 promoted(5/7, +1.20%p, p 0.047), v5 진행 중. champion 이력 v1(9/1~) → v4(12/9~). 0.7.0 규칙이었다면 v2도 승격(4승)이라 이력이 v1 → v2(10/11~) → v4였다
  - 9~12월 champion NMAE 17.38% (0.7.0 규칙 이력 17.18%, 같은 899구간). v2는 대결 7일에는 0.28%p 나빴지만 10/11~12/8 전체로는 v1보다 나았던 셈이다. 7일 추정의 방향이 틀린 사례이고, 새 규칙의 대가(작은 개선을 놓침)가 이번 재생에서는 +0.20%p로 나타났다. 재생 한 번이라 일반화하지 않는다
  - `stage7/verify.sh natural --reset` 통과: 리포트 122일, 판단 대기 0건, max \|신호\| 10.24%p(11/12, 0.7.0 이력 10.15%p). 새 champion 이력에서도 기준 12%p 아래
  - `stage7/verify.sh inject --reset` 실패: 11/05 판단 대기(신호 −12.50%p) → 알림 → 판단 실행 `decision-2018-11-05`를 찾았지만 10분 동안 답을 기다리는 상태가 아님. 원인은 검증 스크립트: 판단 실행 run_id가 `decision-<날짜>`인데 `--reset`이 Airflow 실행 기록을 지우지 않아, 오전 0.7.0 주입 재생에서 만든 같은 이름의 실행(완료)이 남아 있었다. API의 실행 요청은 409(이미 있음)로 끝났고, 검증은 그 옛 실행을 새 실행으로 알았다. 0.8.0 코드와는 무관하다 (주입 재생을 두 번째 돌릴 때 드러남)
  - 수정 (검증 스크립트만, 이미지 그대로): `stage7/verify.sh inject --reset`이 `stage7/hitl.py --delete-runs`로 `windfc_decision` 실행 기록을 지운다 (Airflow API, 실행 중이면 지우지 않음). 판단 실행을 찾을 때 이번 검증 시작 뒤 생긴 실행(`id > since`)만 본다. 로컬 Airflow 3.2.2(공식 제약, FAB auth manager) API 서버로 확인: 빈 상태 0개, queued 실행은 거부, 끝난 실행 2개 삭제 뒤 같은 run_id 다시 생성(200), 두 번째는 409
  - 수정 후 `stage7/verify.sh natural --reset` 다시 통과 (DAG 이미지 확인 PASS, 결과는 위와 같음). 이어서 `stage7/analyze.sh`는 재학습 시험에서 실패: `analyze.py`의 기존 `trial()` 함수가 0.8.0에서 import한 `windfc.trial` 모듈 이름을 덮어써 `'function' object has no attribute 'decide'`. import를 `trial as promotion`으로 바꿈 (pyflakes로 다른 파일에 같은 문제 없음 확인, `trial()`을 가짜 데이터로 실행 확인). 실패 전까지의 분석 출력은 0.7.0 때와 같은 흐름 (natural 재계산 = DB, 28일 풍속 몫 natural 최악 10.24%p vs wind08 넘는 날 51/61)
  - `stage7/analyze.sh` (수정 후, 자연 재생 직후) 통과. 재학습 시험 16번 (이번 champion 이력 v1 → v4 기준이라 0.7.0 때와 숫자가 다르다. "더 나쁨" = 14일 NMAE가 champion보다 큼):

    | | 더 나쁜 challenger 13번 중 승격 | 더 나은 challenger 3번 중 승격 |
    |---|---|---|
    | 0.7.0 규칙 (4승) | **6번** (natural 11/15 plain·recent, 11/29 recent, wind08 11/15 plain·recent, 11/22 plain) | 1번 (natural 11/29 plain) |
    | 새 규칙 | **0번** | 1번 (같은 것: +1.02%p, p 0.031) |

    - 새 규칙이 놓친 더 나은 challenger 2번(natural 11/08 recent, 11/22 plain)은 대결 7일 개선폭이 −0.01·−0.00%p로, 7일로는 차이가 보이지 않던 경우다. 0.7.0 규칙도 놓쳤다
    - wind08(주입) 재학습 challenger 8번은 모두 더 나빴고 새 규칙은 모두 탈락시켰다 (0.7.0 규칙은 3번 승격). "재학습이 주입 드리프트를 못 고친다"는 7단계 결과와 맞다
    - 한계: 14일 NMAE가 대결 7일을 포함한다. 차이가 0.1%p 안팎인 경우(natural 11/15 plain 19.43 vs 19.52 등)는 "더 나쁨"도 잡음 수준이다
  - `stage7/verify.sh inject --reset` 통과 (16분 48초). 실행 기록 삭제: `decision-2018-11-05` 1개
    - 정지 주입 10/20~22 → "터빈"(6·8·8구간), 10월 판단 대기 없음 (max \|신호\| 8.26%p)
    - 11/05 판단 대기(−12.50%p) → 알림 66초 → "재학습" → v4(until 11/06) 대결 → **rejected** (0.7.0 규칙에서는 승격됐다). 분석 결과처럼 재학습 모델이 주입 드리프트를 고치지 못했고, 새 규칙이 그 모델을 막았다
    - champion이 v1로 남아 신호가 계속 기준을 넘어, 28일 억제가 끝난 뒤 **12/09 두 번째 판단 대기**(−12.44%p) → 알림 59초 → "안 함" → 판단 none, 파이프라인 재개. 0.7.0 호스트 검증에서는 실행되지 않았던 "안 함" 경로를 호스트에서 처음 확인했다
    - 원인: 터빈 13일, 풍속 예측 102일. max \|신호\| 16.33%p(11/20)
  - **판단 (2026-12-08)**: 승격 기준 0.5%p·p < 0.05를 유지한다. 재학습 시험에서 더 나쁜 모델 승격이 6 → 0번이고 더 나은 모델 승격은 같았다. 대가는 자연 재생 9~12월 NMAE +0.20%p(v2 탈락)로 나타났고, 7일로는 피할 수 없는 검정력 한계로 받아들인다
  - 추가: 검증 시작 때 **DAG가 쓰는 이미지**를 확인한다 (`stage4/common.sh` `check_dag_images`). 이전에는 DAG 소스 내용만 봐서, 머지가 git-sync에 반영되기 전이면 옛 이미지로 재생을 다 돈 뒤에야 알 수 있었다. 메타DB `serialized_dag.data`의 KubernetesPodOperator `image`를 읽는다 (로컬 Airflow 3.2.2로 직렬화 형식 확인: `"image": "localhost:5000/windfc:0.8.0"`, 압축 설정은 기본값 꺼짐). `stage5/verify.sh`는 windfc_feed·windfc_pipeline, `stage7/verify.sh`는 windfc_decision까지

---

## 6. 구현 단계

| 단계 | 내용 | 완료 확인 | 상태 |
|---|---|---|---|
| 0 | EDA, 타깃 정의, 시간 순서 기반 검증, LightGBM 베이스라인 | expanding NMAE%_all **< 18.81%** (GFS+풍향 경험곡선, 설비용량 3,619 기준. 7장 참고) | ✅ 완료 (LightGBM expanding 16.28%, 기준선 대비 -2.53%p. 3,600 기준(0.2.0)으로는 16.36% vs 18.91%) |
| 1 | k3s, 레지스트리, SeaweedFS, Postgres 설치 (`stage1/install.sh`) | `stage1/verify.sh` 통과: 노드 Ready, 호스트와 **파드 안**에서 S3 읽기·쓰기와 Postgres 접속, 파드가 로컬 레지스트리 이미지를 pull | ✅ 완료 (k3s v1.37.2+k3s1, containerd 2.3.7, Rocky 9.9. 설치 1분 30초) |
| 2 | k3s 위에 MLflow 서버 배포 (`stage2/install.sh`) | `stage2/verify.sh` 통과: 파드 안에서 run·모델 등록·alias 로드, run은 Postgres에, 모델은 SeaweedFS에 저장됨 | ✅ 완료 (MLflow 3.18.0. 첫 run `b7409470…`, 모델 `stage2-smoke` v1 → `champion`) |
| 3 | 코드를 전처리·학습·추론 모듈로 분리, 컨테이너 이미지 빌드 | 컨테이너 실행 결과가 0단계(`reports/lgbm/preds_3h.csv`)와 동일 | ✅ 완료 (`windfc:0.1.0`. 결과 6개 파일 바이트 동일 + 저장 모델의 12월 추론 = expanding 12월 fold) / 0.2.0: 판정 기준 상수화 + 설비용량 3,600, 검증 통과 |
| 4 | Airflow DAG: 수집 → 검증 → 학습 → 평가 → 레지스트리 등록 | 2018년 재생 후 `stage4/verify.sh` 통과: 누적 데이터·테이블이 정답과 같고, 4~12월용 모델 9개의 해당 월 예측이 정답 expanding과 같음. 데이터가 없는 날에도 날짜가 진행되고 누락이 기록됨 (5장 "4단계 설계 결정") | ✅ 완료 (2026-12-04. Airflow 3.2.2, 1년 재생 28분, 파이프라인 실행 10번 성공, MLflow `windfc-lgbm` v1~v10, 4~12월 평가 = 정답) |
| 5 | FastAPI 서빙(`champion` alias), 배치 예측(매일 D일 3시간 구간 8개) → Postgres → Grafana, 7일 대결 승격 규칙 (5장 "5단계 설계 결정") | `curl`로 예측 확인, 대시보드 표시. 2018년 재생 후 `stage5/verify.sh` 통과: 승격 판단에 시점 누수 없음, 기록으로 재계산 가능, 9/1~12/31 매일 예측 | ✅ 완료 (2026-12-07. windfc 0.6.0, `stage5/verify.sh --reset` 전 항목 통과: 재생 운영 구간 12분, `check_serving.py`·`check_api.py`(curl = DB, 롤백 8초)·`check_grafana.py`(Grafana 13.3.2, 표시 값 = DB). 5장 "5단계 호스트 검증") |
| 6 | 배포·롤백. (2026-12-07) CI/CD 자동화는 구현하지 않고 수동 배포 절차로 (필요성·사례·절차는 5장 "CI/CD 결정"). 승인 기준은 5단계로 앞당김 | alias를 되돌리면 이전 모델로 롤백 (5단계 `check_api.py` ④에서 확인) | ✅ 완료 (2026-12-07. 롤백: alias v4 → v1이 재배포 없이 API에 8초 안에 반영, 응답 = 그날 DB 예측. 배포는 수동 절차로, 0.6.0 배포에 적용) |
| 7 | Prometheus·Grafana, Evidently 드리프트 감지, **일별 오차 원인 분해 리포트** → 재학습 트리거 | 인위적으로 넣은 드리프트에 알림·재학습 동작. 인위적 정지는 리포트에서 "터빈"으로 분류되고 재학습은 안 일어남 | ✅ 완료 (2026-12-08. windfc 0.7.0, `stage7/verify.sh natural --reset`·`inject --reset` 통과: 자연 재생 판단 대기 0건(최대 10.15%p), 주입 재생 정지 3일 = "터빈"·판단 대기 없음, GFS ×0.8 → 11/05 알림(49초) → HITL 재학습 → challenger·7일 대결. 5장 "windfc 0.7.0") |
| 8 | ① 승격 규칙 보강: 승패 대신 7일 개선폭 ≥ 0.5%p 그리고 일별 순열 검정 p < 0.05 (5장 "8단계 설계 결정") ② 입력 보정: 최근 터빈 실측 풍속 대비 GFS 편향으로 예보를 보정 (① 뒤 설계) | ① 재생 후 `stage5/verify.sh`(새 규칙 재적용 = 결과)·`stage7/verify.sh` 통과, 재학습 시험에서 더 나쁜 challenger 승격이 0.7.0 규칙(16번 중 5번)보다 줄어듦 ② 분석으로 정함: 자연 재생을 망치지 않고 주입 드리프트를 줄이는 보정이 있으면 채택 | ✅ 완료 (2026-12-08) / ② 미채택: 보정 시험 10가지가 모두 자연 재생을 망치거나 주입 2달 전체에서 보정 없음보다 나쁨 (5장 "8단계 설계 결정" ② 호스트 분석 결과) / ① ✅ 완료 (2026-12-08. windfc 0.8.0, `stage5/verify.sh`·`stage7/verify.sh natural`·`inject` 통과, 재학습 시험에서 더 나쁜 challenger 승격 6/13 → 0/13, 주입 재생의 재학습 모델 탈락. 5장 "windfc 0.8.0") |

- 4단계부터는 2018년 데이터를 **하루치씩 흘려보내** 매일 새 데이터가 들어오는 상황을 흉내 낸다 (JD의 "데이터 수집·적재" 경험). 하루 단위 = GFS 1회차(D-1 12 UTC, D일 예보) + D-1일 SCADA 실측. 공급 방식(공급기 + manifest + 도착 트리거)은 5장 "4단계 설계 결정".
- 4단계 검증 규칙은 EDA에서 확인한 사실로 시작한다: 10분 격자, 출력 범위(최소 -2.5kW ~ 최대 3,618.7kW 관측), GFS 회차당 9스텝(lead 12~36h), GFS 결측 행 존재(2018-05-07 21 UTC).

### 7단계: 일별 오차 원인 분해 리포트
D일 실측이 다 모이는 D+1에 D일 3시간 구간 8개를 대상으로 만든다. 목적은 "오차가 커졌을 때 재학습으로 고칠 수 있는 원인인가"를 가르는 것이다.

기호: A = 실제 출력, P = 모델 예측, B = 기준선(GFS+풍향 경험곡선) 예측, C(w) = 학습 구간의 정상 데이터로 만든 풍속→출력 경험곡선, w = 터빈 실측 풍속 (모두 3시간 평균)

| 항목 | 계산 | 의미 |
|---|---|---|
| 전체 오차 | P − A | |
| 변환·터빈 오차 | C(w) − A | 바람을 정확히 알았어도 남는 오차. 비정상 구간이면 터빈 상태(정지·출력 저하) |
| 풍속 예측 오차 | P − C(w) | 날씨 예보 + 모델의 지점 보정 오차. 위 항목과 더하면 전체 오차가 된다 |
| 알고리즘 점검 | \|P − A\| 와 \|B − A\| 비교 | 모델이 단순 기준선보다 나쁘면 알고리즘 문제나 모델 드리프트 의심 |
| 예보 vs 대표성 (보조) | 풍속 단위로 GFS − ERA5, ERA5 − 터빈 | 격자 예보가 틀렸는지, 격자가 지점 바람을 못 담는지. ERA5는 며칠 늦게 공개되므로 실제 운영이라면 지연 리포트 |

- 터빈 실측 풍속과 ERA5는 사후 진단에만 쓴다. 예측 입력이 아니므로 누수가 아니다.
- 일 요약: 원인별 오차 비중을 Postgres에 저장하고 Grafana에 일별 누적 막대로 표시한다.
- 조치 규칙:
  - "터빈" 비중이 크면 정비 쪽 알림만 보낸다. 재학습해도 고쳐지지 않는다
  - "풍속 예측" 비중이 큰 날이 하루뿐이면 예보가 틀린 날로 보고 조치하지 않는다
  - 모델이 기준선보다 나쁜 날이 여러 날 이어지면 재학습 트리거 (Evidently 입력 드리프트 신호와 함께 판단)
  - (2026-12-07 수정) 실제 데이터 분석 결과 기준선 비교와 Evidently 점수로는 예보 쪽 변화를 잡지 못해, 재학습 신호를 "최근 28일 풍속 몫 평균 ≥ 12%p"로 바꿨다. 기준선 비교는 리포트 항목으로만 남긴다 (5장 "7단계 설계 결정")
- 참고 수치(EDA): 정상 구간에서 변환 오차는 NMAE 2~4% 수준이고, 나머지 대부분은 풍속 예측 쪽이다.
- **구현 결과 (2026-12-08, windfc 0.7.0, 5장 "windfc 0.7.0")**: 위 계획과 다른 점
  - 리포트는 틱 X(X일 실측 적재 직후)에 X일을 만든다. 원인 = 풍속 예측 몫·터빈 몫 중 절댓값 평균이 큰 쪽
  - 알고리즘 점검(\|P − A\| vs \|B − A\|)은 일별 NMAE·기준선 NMAE로 리포트에 남기고 트리거에는 쓰지 않는다
  - 예보 vs 대표성(GFS − ERA5, ERA5 − 터빈)은 구현하지 않았다. 대신 참고 드리프트로 (터빈 풍속 − GFS 풍속) 분포를 Evidently로 본다
  - Grafana는 풍속 몫·터빈 몫을 나란히 놓은 일별 막대 + NMAE 선 (`stage7/grafana/windfc-report.json`). 누적 막대가 아니라 두 몫의 크기를 비교하는 모양으로 했다
  - "터빈" 원인 날의 정비 알림은 만들지 않았다. 리포트·대시보드의 분류와 비정상 구간 수로만 남는다
  - "풍속 예측이 하루만 크면 조치하지 않는다"는 28일 평균 신호가 대신한다

### 미결정 사항
- [x] **예측 타깃(horizon)**: **하루 전(day-ahead) 예측**으로 확정. 근거와 정의는 7장 "문제 정의"
- [x] **GFS 회차**: D-1 12 UTC 회차로 유지. 토이 프로젝트라 국내 제출 시각 같은 운영 세부는 맞추지 않는다 (발표 시점 이후 정보를 쓰지 않는다는 원칙만 지킨다)
- [x] **타깃 시간 해상도**: **3시간 평균 출력**. GFS 아카이브가 3시간 간격이라 그 사이 값은 보간일 뿐이므로, 예보가 실제로 가진 해상도에 맞춘다. 실제 시장의 제출 단위(1시간)와는 다르지만 토이 프로젝트라 감수한다. 집계 규칙은 7장 "학습 테이블"
  - 15분 단위는 실시간시장(당일 계획 조정)의 단위다. 이것은 SCADA 최근값 중심의 초단기 예측이라 별도 문제로 보고 범위에서 제외한다 (10분 데이터와 15분 격자가 맞지 않는 점도 있음)
- [x] **SCADA 시각대**: **UTC로 확정**. CERRA·ECMWF IFS 100m 풍속과의 3시간 변화량 상관이 k=0에서 최대이고 +3h(터키 현지시각)에서는 거의 0이다 (7장). `SCADA_UTC_OFFSET_H = 0` 상수로 고정하고, 4단계부터는 자동 추정을 쓰지 않는다
- [x] **비정상 판정 기준 고정**: 2018년 전체로 계산한 값을 상수로 고정 (windfc 0.2.0, 5장). 함께 평가용 설비용량을 명판 3,600kW로 변경
- [x] **코드 관리·DAG 배포**: GitHub 저장소 + git-sync (5장 "4단계 설계 결정")
- [x] **재학습 주기**: 월 1회, 데이터 날짜 기준, 학습 최소 3개월 (5장 "4단계 설계 결정")
- [x] **데이터 저장 위치**: 파이프라인 데이터는 SeaweedFS CSV, Postgres는 5단계 예측·7단계 요약 (근거는 5장 "4단계 설계 결정")
- [x] **CI 환경**: (2026-12-07) CI/CD 자동화는 하지 않는다. 필요성과 겪은 사례, 러너 선택지, 대신 지키는 수동 배포 절차는 5장 "CI/CD 결정"
- [x] **누락 날짜·ERA5·S3 계정**: 프로젝트 시계는 날짜 단위, 없는 날은 넣지 않음 / ERA5는 즉시 공개 가정 / 1단계 S3 계정 재사용 (5장 "재생 규칙")
- [x] **4단계 설계**: 공급기 + manifest + 도착 트리거, 미처리 날짜 모두 처리, 처리 단위, 검증 실패 시 동작, 평가·`challenger` 범위, DAG 밖 정답 비교, KubernetesPodOperator, 메타DB, 원격 로깅, windfc 0.3.0 (5장 "4단계 설계 결정")
- [x] **4단계 설치**: git-sync(공개 저장소, 인증 없음), 저장소 구조, KubernetesExecutor, 래퍼로 파일 전달, 공급기 DAG + Asset + 수동 실행 (5장 "4단계 설계 결정" 설치 결정)
- [x] **8단계 ① 승격 규칙**: 7일 유지, 개선폭 ≥ 0.5%p 그리고 일별 차이 순열 검정 p < 0.05 (값은 재생 결과로 조절) (5장 "8단계 설계 결정"). (2026-12-08) 호스트 결과를 보고 값 유지 (5장 "windfc 0.8.0")
- [x] **8단계 ② 입력 보정**: 보정 방법(이동 비율, 칼만 필터 등)·창 길이·적용 위치(피처 전 GFS 보정 / 피처 추가)·사람 판단 선택지에 넣을지. (2026-12-08) 호스트 분석 결과 **미채택**: 시험한 보정이 모두 자연 재생을 망치거나 주입 2달 전체에서 보정 없음보다 나쁨. 판단 대기는 "재학습 / 안 함" 유지 (5장 "8단계 설계 결정" ②)
- [x] **5단계 설계**: 운영 시작 4/1(첫 champion v1 수동 지정), 1~3월 백필·4/1부터 하루 1회 실행, 7일 대결 승격 규칙, 기준선 = champion의 학습 데이터, API는 요청 시 계산·alias 주기 확인, Postgres 저장 범위, kube-prometheus-stack, 시점 기준 검증 (5장 "5단계 설계 결정")

---

## 7. 0단계: 데이터와 EDA

### 데이터셋 (확인 완료)
| 파일 (`archive/`) | 내용 | 용도 |
|---|---|---|
| `T1.csv` | Kaggle [Wind Turbine Scada Dataset](https://www.kaggle.com/datasets/berkerisen/wind-turbine-scada-dataset). 터키 터빈 1기, 2018-01-01 ~ 12-31, 10분 간격, 50,530행. 컬럼 5개: `Date/Time`, `LV ActivePower (kW)`, `Wind Speed (m/s)`, `Theoretical_Power_Curve (KWh)`, `Wind Direction (°)` | 타깃(출력), 분석 |
| `gfs_0p25_2018_dayahead.csv` | GFS 0.25° 하루 전 예보. 매일 12 UTC 회차 365개, lead 12~36h(3시간 간격) = 다음 날 00~24 UTC | **모델 입력** |
| `weather_2018_era5.csv` | ERA5 재분석, 1시간 간격 | 분석 전용 (예측 시점에는 없는 값) |
| `era5_neighbors_2018.csv`, `reanalysis_models_2018.csv` | Open-Meteo에서 받은 주변 ERA5 격자, ECMWF IFS·CERRA 재분석 (진단용 캐시) | 분석 전용 |
| `merged_2018_10min.csv` | 위 데이터를 10분 UTC 격자로 병합. 52,560행 × 21컬럼 | 다음 단계 학습 데이터의 원천 |

- 날씨 요청 좌표: (40.5855, 28.9903). 터빈 풍향과 100m 풍향 차이의 중앙값이 13~15°라 위치가 크게 틀리지는 않은 것으로 판단.

### 데이터 취득 방법
| 항목 | GFS (모델 입력) | ERA5 (분석 전용) |
|---|---|---|
| 출처 | NCAR GDEX `d084001` (NCEP GFS 0.25° 과거 예보 아카이브), THREDDS OPeNDAP. 회원가입 불필요 | Open-Meteo Historical Weather API (`archive-api.open-meteo.com/v1/archive`), `models=era5` |
| 받는 범위 | 회차 2017-12-31 12 UTC ~ 2018-12-30 12 UTC (매일 12 UTC), 스텝 f012~f036 (3시간 간격, 아카이브 자체가 3시간 간격) | 2018-01-01 ~ 12-31, 1시간 간격 |
| 변수 | u/v 10m·100m, 2m 기온, 지면 기압, 지면 돌풍 → 풍속·풍향(불어오는 방향)·°C·hPa로 변환해 ERA5와 같은 컬럼명으로 저장 | 100m·10m 풍속, 100m 풍향, 10m 돌풍, 2m 기온, 지면 기압, 2m 상대습도 |
| 공간 추출 | 터빈 좌표 ±0.5° 영역만 받아 **주변 4개 격자점 선형 보간** | Open-Meteo 기본값(`cell_selection=land`): 고도가 비슷한 격자 한 칸을 고름. 가장 가까운 칸이 아닐 수 있음 |
| 고도 | 보정 없음 (GFS 격자의 모델 지면 기준) | 요청 좌표의 90m DEM 고도(847m)에 맞춘 값으로 보임 (지면 기압 평균 917hPa ≈ 고도 850m) |
| 재실행 | 회차별 CSV를 `archive/gfs/`에 저장해 끊겨도 이어받음. 한 스텝이라도 실패한 회차는 저장하지 않고 다음 실행 때 재시도. 서버 동시 접속 제한으로 워커 2개 | API 한 번 호출 |
| 추가 패키지 | xarray, netCDF4, scipy | requests |

- GFS 다운로드 코드는 이미 **회차 단위 함수(`fetch_run`)**로 되어 있어서 4단계 Airflow "수집" 태스크(하루 1회차)로 거의 그대로 옮길 수 있다. ERA5 코드는 노트북 셀 형태라 스크립트 파일로 저장해 둔다.
- GFS 결측 행(회차 2018-05-06 12 UTC, f033의 100m 풍속·풍향): 추출 코드는 변수나 100m 높이를 찾지 못하면 오류 없이 NaN을 넣는다. 원본 파일에 실제로 값이 없는지 해당 파일 한 개를 열어 확인한다. 4단계 검증 태스크는 이런 NaN을 잡아내야 한다.
- 2018년 GFS는 연중 같은 모델 버전(v14)이다. GFS는 2019년 6월 FV3 기반 v15로 바뀌었으므로 기간을 늘리면 모델 교체로 인한 입력 분포 변화(드리프트)가 생긴다. 7단계 드리프트 감지의 현실적인 예시가 될 수 있다.

### SCADA 시각대 (확정: UTC)
- Kaggle 설명에 시간대가 없다. 중복 타임스탬프가 없고 서머타임 전환일(3/25, 10/28)에 공백·중복이 없으므로 후보는 UTC와 터키 현지시각(2016년부터 UTC+3 고정) 둘이다.
- 원값 상관은 봉우리가 완만해서 판별력이 약하다 (ERA5 k=0 0.594, +3h 0.563). 풍속 변동의 대부분이 며칠 단위로 느리기 때문이다.
- 느린 변동을 뺀 **3시간 변화량 상관**으로 판정했다. 터빈 풍속은 정시 중심 ±30분 평균으로 재분석의 정시 순간값과 맞췄다:

| 비교 대상 | 원값 k=0 / +3h | 3h 변화량 k=0 / +3h |
|---|---|---|
| CERRA (5km) | 0.815 / 0.745 | **0.419 / 0.111** |
| ECMWF IFS (9km) | 0.694 / 0.634 | **0.303 / 0.056** |

- 원값 상관의 최대는 k=-1h지만 시간대 오프셋으로는 나올 수 없는 값이다. 지점과 격자의 하루 주기 위상 차이로 보이며, 타이밍 판정은 변화량 상관을 따른다.
- 10분 시각은 구간 시작으로 간주한다(00:00 시작, 23:50 끝). 틀려도 3시간 구간에서 18스텝 중 1스텝 차이다.
- 운영 원칙: 내부 시각은 모두 UTC로 통일한다. 변환은 SCADA 수집 지점 한 곳에서 상수 오프셋으로만 하고, Postgres에는 `TIMESTAMPTZ`로 저장한다(5단계).
- 데이터별 기준: GFS는 UTC 순간값(파일명의 회차 시각 + lead), ERA5(Open-Meteo, `timezone=UTC`)는 UTC 정시 순간값이다. 단 ERA5 `wind_gusts_10m`은 직전 1시간 최댓값이다.

### 문제 정의 (확정)
**"D-1일 12 UTC GFS 회차와 그 시점까지의 SCADA로 D일 00~24 UTC의 3시간 평균 출력 8개(00-03, 03-06, …, 21-24)를 예측"**
- 프로젝트 범위는 **발전량 예측**으로 한정한다. 이 데이터에는 부품 채널(온도·진동 등)이 없어 고장 예측은 할 수 없다. 저성능 탐지(`abnormal`)는 학습 데이터 정제와 평가 구분에만 쓴다.
- 근거: 24시간 horizon에서 persistence(29.6%)가 climatology(28.6%)보다 나쁘다. 하루 전 예측은 SCADA 과거값만으로는 불가능하고 기상 예보가 필수다. 도메인(4-3장, 하루 전 예측 제도)과도 맞는다.
- **실측 풍속 함정**: `wind`, `theo`, `wdir`, `abnormal`, `era5_*`는 같은 시점의 실측·사후 값이므로 **입력으로 쓰지 않는다**. 같은 시점 풍속으로 출력을 맞히면 예측이 아니라 파워 커브 추정이 된다(시점 누수).
- SCADA 과거값(lag): 예측 대상과 12~36시간 떨어져 있어 효과가 작을 것으로 예상한다(12h persistence 24.5%). 넣어 보고 판단한다.

### 주요 결과
**데이터 품질**
- 결측 3.9% (32구간, 최장 104시간). 장기 공백 3개: 1/26~1/30, 9/28~10/3, 11/10~11/14
- 관측 최대 출력 3,618.7kW. 이론 출력 곡선 최대는 3,600kW(5,454스텝에서 평평), 이론 출력이 0보다 커지는 풍속은 3.0 m/s → 명판 정격 3,600kW, 사양상 cut-in 3.0 m/s로 판단 (2026-12-04 확인). 음수 출력 57건 (최소 -2.5kW)
- 아래 EDA 수치의 NMAE 분모는 관측 최대(3,618.7kW)다. 3시간 테이블 이후 수치(0.2.0)의 분모 3,600kW와 약 0.5% 차이가 나지만 결론에는 영향이 없다
- 정지·저출력(이하 '비정상') 4.8% (2,425건, 이벤트 247개). 장기 이벤트는 1~2월과 12월에 몰려 있음
- 월별 이용률 13%(7월) ~ 55%(8월). 1년 안에서도 월별 차이가 크다

**오차의 위치 (NMAE, 설비용량 기준)**
| 조건 | NMAE | EDA 섹션 |
|---|---|---|
| 실측 풍속을 안다고 할 때 (경험곡선) | 3.9% (정상 구간 2.1%) | 7 |
| GFS 100m 풍속 + 풍향 경험곡선, 월별 교차검증 | **19.6%** | 18 |
| GFS 100m 풍속 경험곡선, 월별 교차검증 | 21.9% | 18 |
| ERA5 100m 풍속 경험곡선, 월별 교차검증 | 22.7% | 18 |
| climatology (전체 데이터로 계산, 누수 있음) | 28.6% | 6 |
| persistence 24h | 29.6% | 6 |

→ 오차 대부분은 "풍속 → 출력" 변환이 아니라 **"예보 풍속 ↔ 터빈 지점 풍속"** 차이에서 생긴다.

**예보 풍속과 터빈 풍속이 어긋나는 이유: 격자 해상도(복잡 지형)**
- 같은 좌표의 100m 풍속과 터빈 풍속의 상관: ERA5 0.59 / GFS 0.62 / ECMWF IFS(9km) 0.69 / CERRA(5km) 0.80
- ERA5가 GFS보다도 낮다 → **ERA5는 "완벽한 예보 = 상한"으로 볼 수 없다.** 병목은 예보 정확도보다 격자의 지점 대표성이다. 단, 두 데이터는 공간 추출 방식이 달라서(GFS는 4점 보간, ERA5는 격자 한 칸) 이 차이의 일부는 추출 방식 때문일 수 있다.
- 터빈 풍속은 GFS보다 평균 1.44배 크고, 풍향 구간별로 1.07~2.61배까지 달라진다(남남동~남풍, 150~180° 구간에서 2.4~2.6배로 가장 큼) → **풍향이 핵심 피처**
- GFS 편차가 UTC 시각별로 -3.5m/s(00~06 UTC) ~ -1.3m/s(12~15 UTC)로 달라진다 → **시각 피처** 필요 (이 데이터로는 lead 시간 효과와 구분할 수 없음)
- GFS와 ERA5의 기온 차(+4.3°C)와 기압 차(+73hPa)는 두 데이터 지점의 고도 차이로 설명할 수 있다(기압 차와 기온 감률로 각각 계산하면 둘 다 약 600~650m). 예보 오차가 아니다. 다운로드 코드로도 확인된다: GFS는 고도 보정이 없고 ERA5(Open-Meteo)는 DEM 고도 847m 기준이다.

**피처**
- GFS 100m 풍속, 10m 풍속, 10m 돌풍은 서로 상관 0.99 → 사실상 같은 정보
- `gfs_wind_gusts_10m`은 이름과 달리 GFS의 **지면 돌풍**(`Wind_speed_gust_surface`)이다. ERA5 10m 돌풍과 정의가 달라서 두 값을 직접 비교하지 않는다 (12번 섹션 bias -1.67).
- 기온·기압·습도와 출력의 상관은 거의 없음 (|ρ| ≤ 0.12)

### 베이스라인 학습 방침
- **입력**: GFS 변수만 사용 (풍향은 sin/cos), 구간 번호(UTC 시각 0~7). 학습과 서빙 모두 GFS를 쓴다. ERA5로 학습하고 GFS로 서빙하면 고도 차이 등으로 학습·서빙 불일치(skew)가 생긴다.
- **월 피처는 넣지 않는다**: 1년치라 시간 순서로 검증하면 학습에 없던 달을 예측하게 된다.
- **학습 테이블 (3시간, `prep/make_table_3h.py` → `archive/table_3h.csv`)**: 출력·비정상은 10분 병합 데이터(`merged_2018_10min.csv`)에서 집계한다 (판정이 10분 단위라서). GFS 피처는 원본 GFS CSV에서 직접 읽는다. 마지막 구간(21-24)의 끝 값은 같은 회차의 lead 36인데, 병합 CSV의 다음 날 00시는 다음 회차 값이기 때문이다. 사후 진단용 `diag_*` 컬럼(터빈 실측 풍속, ERA5 풍속)도 함께 저장하지만 예측 입력으로는 쓰지 않는다.
  - 행 = 구간 [t, t+3h), t = 00, 03, …, 21 UTC. 하루 8행, 1년 약 2,900행
  - 타깃 = 구간 안 10분 출력 18개의 평균. **18개가 모두 있는 구간만** 학습·평가에 쓴다 (결측 대부분이 장기 공백이라 잃는 구간이 적음)
  - 비정상 = 구간 안에 비정상 스텝이 하나라도 있으면 True
  - GFS 입력 = 구간 시작(t)과 끝(t+3h)의 GFS 값을 둘 다 피처로 넣는다. 둘 다 같은 회차의 원래 스텝이라 보간이 없고, 받아 둔 9개 스텝(lead 12~36h)을 모두 쓴다
- **학습 / 평가 구간**: 학습은 정상 구간(비정상=False)만 쓴다. 평가는 전체 구간과 정상 구간을 둘 다 기록한다 (운영 평가는 전체 구간 기준이므로).
- **설비용량은 고정 상수**로 둔다. 재학습할 때마다 데이터 최대값으로 다시 계산하면 NMAE의 정의가 바뀐다. 0단계는 관측 최대를 반올림한 3,619kW를 썼고, windfc 0.2.0부터 명판 정격 3,600kW(이론 출력 곡선 최대)를 쓴다 (5장 "windfc 0.2.0 변경")
- **검증**: 데이터가 1년치뿐이라 시간 순서 검증으로는 1~3월을 평가할 수 없다.
  - 주 평가: expanding window. 매달 그 이전 전체로 학습하고 해당 월을 예측한다. 학습 최소 3개월 → 4~12월 평가
  - 참고: 월별 교차검증(한 달씩 빼기). EDA 수치와 비교하는 용도. 미래 달로 학습하므로 낙관적일 수 있다
  - 기준선도 같은 방식으로 학습 구간만 써서 다시 계산한다 (`baseline/baselines_3h.py` → `reports/baseline/`)
    - persistence: 발표 시점 직전 구간(D-1 09-12 UTC) 출력이 D일 내내 유지
    - climatology: 학습 구간의 구간(시각)별 평균
    - GFS 경험곡선: 100m 풍속(구간 시작·끝 평균)의 0.5m/s 구간 중앙값을 선형으로 이은 곡선
    - GFS+풍향 경험곡선: 위 곡선을 100m 풍향 30° 구간별로 따로 만든 것. 학습 표본 30개 미만인 풍향은 풍속 곡선으로 대체
    - 모든 방법의 예측이 있는 valid 구간에서 같은 표본으로 비교한다
- **평가 지표 (예측제도 방식에 맞춤)**: 전체 NMAE와 함께 다음을 기록한다
  - 이용률 10% 이상 구간만으로 계산한 NMAE (제도의 오차율 산정 대상을 흉내 냄)
  - 구간별 오차율 6% 이하·8% 이하인 구간의 비율
  - 정산금 시뮬레이션: 기준 이내 구간의 발전량 × 단가(4원/3원)의 합. 실제 제도는 1시간 단위라 근사치다. 모델 교체 승인 기준(6단계)에 쓸 수 있는 "돈 단위" 지표
  - 참고: 터빈 1기, 복잡 지형, 25km 격자 예보라 8% 이내 시간은 적을 것이다. 실제 사업자는 여러 발전소를 묶어(집합자원) 오차를 상쇄한다
- **LightGBM 설정 (`train/train_lgbm_3h.py` → `reports/lgbm/`, 단독 실행 파일. 기준선·지표 코드는 `baselines_3h.py`와 같은 내용을 복사해 두었다. 3단계에서 `windfc/evaluate.py`로 합침)**: 목적함수 L1(평가 지표와 같은 MAE), 타깃 = 출력/설비용량, 예측은 0~설비용량으로 자름. 하이퍼파라미터는 고정(트리 300개, 학습률 0.03, 잎 15개, 잎당 최소 20행)이고 평가 구간을 보고 고르지 않는다. scikit-learn 없이 LightGBM 자체 인터페이스(`lgb.train`)를 쓴다
  - 단조 제약(풍속↑ → 출력↓ 금지)은 LightGBM이 L1 목적함수에서 지원하지 않아 뺐다. 다시 해 보려면 L2 목적함수로 제약 있음·없음 두 모델을 함께 비교해야 한다 (목적함수와 제약 효과가 섞이지 않게)
  - 누수 점검: GFS 피처를 날짜끼리 섞으면 성능이 climatology 수준으로 떨어지는 것을 가짜 데이터로 확인함
  - 재현성: `deterministic=True, force_row_wise=True, num_threads=4`. LightGBM은 스레드 수가 바뀌면 결과가 미세하게 달라질 수 있는데, 컨테이너는 CPU 수가 달라 기본 스레드 수도 달라지므로 고정한다
- **완료 기준**: expanding 평가에서 **NMAE%_all < 18.81%** (GFS+풍향 경험곡선). hit8%·정산금도 함께 기록해 기준선(25.5%, 668만 원)과 비교한다. 이 숫자들은 0단계 당시 설비용량 3,619 기준이고, 3,600 기준으로는 18.91%, 25.3%, 661만 원이다

### 기준선 결과 (3시간 테이블)
- 아래 수치는 windfc 0.2.0(설비용량 3,600kW) 기준. 0단계 원래 수치(3,619 기준)와의 대응은 5장 "windfc 0.2.0 변경"
- 테이블: 2,920행 중 valid 2,779행(95%), 그중 정상 2,517행, 비정상 262행. 비정상 스텝은 4.8%지만 "하나라도 있으면 비정상" 규칙이라 구간 기준으로는 9.4%
- 평가 표본: 모든 방법의 예측이 있는 구간만 (expanding 2,001행, lomo 2,646행)

| 방법 | expanding NMAE%_all | expanding NMAE%_cf10 | expanding hit8% | 정산금(원, 4~12월) | lomo NMAE%_all |
|---|---|---|---|---|---|
| persistence | 25.46 | 32.05 | 16.43 | 4,161,514 | 29.50 |
| climatology | 31.16 | 27.32 | 17.29 | 3,416,852 | 31.72 |
| GFS 경험곡선 | 19.31 | 23.26 | 23.64 | 5,992,151 | 21.03 |
| **GFS+풍향 경험곡선** | **18.91** | **22.31** | **25.27** | **6,607,113** | **18.97** |

**해석**
- **풍향 효과는 데이터가 쌓여야 나타난다.** lomo(11개월로 학습)에서는 풍향이 2.1%p를 줄이는데, expanding에서는 0.4%p뿐이다. 월별로 보면 4·7·9월(학습 3~8개월)에는 풍향 곡선이 오히려 나쁘고, 10~12월에는 1.3~3.4%p 좋다. 풍향을 12구간으로 나누면 구간당 표본이 적기 때문이다. → 데이터가 쌓일수록 좋아지는 구조라 **주기적 재학습의 근거**가 된다. LightGBM은 풍향을 sin/cos 연속값으로 받아 구간끼리 정보를 공유하므로 초반 표본 부족에 덜 민감할 것으로 기대한다.
- **3시간 평균의 효과는 작다.** lomo 기준 GFS+풍향 곡선이 10분 단위 19.6%(EDA, 분모 3,618.7kW) → 3시간 19.0%(분모 3,600kW)로 1%p도 줄지 않았다. 오차 대부분이 3시간보다 긴 시간 규모(예보·지점 대표성)에서 생긴다는 뜻이다.
- **climatology가 persistence보다 나쁘다.** 1년치라 계절 정보 없이 시각별 평균만 쓰고, 과거 달로만 학습하기 때문이다(4월 예측에 바람이 강한 1~3월 평균을 씀 → 40%). EDA의 climatology 28.6%는 전체 데이터의 "월×시각" 평균이라 누수가 있었다.
- **바람이 약한 달은 persistence가 이긴다.** 7월(이용률 13%) persistence 12.3% < GFS 곡선 13.8%. 출력이 작으면 오차도 작고, 약풍은 오래 유지되기 때문이다. 12월이 가장 나쁘다(GFS+풍향 23.2%).
- **cf10 NMAE가 전체 NMAE보다 높다.** 오차가 작은 약풍 구간이 빠지기 때문이다. 제도식으로 평가하면 오차가 더 커 보인다.
- **정상 구간만 봐도 거의 같다**(18.74% vs 18.91%). 비정상 구간이 적어서 전체 오차에 주는 영향이 작다.

### LightGBM 결과 (0단계 완료, 수치는 windfc 0.2.0 기준)
| 방법 | expanding NMAE%_all | NMAE%_cf10 | hit8% | 정산금(원, 4~12월) | lomo NMAE%_all |
|---|---|---|---|---|---|
| GFS+풍향 경험곡선 (기준선) | 18.91 | 22.31 | 25.27 | 6,607,113 | 18.97 |
| **LightGBM** | **16.36** | **19.65** | **29.15** | **7,265,291** | **16.84** |

| 월 (expanding) | 4 | 5 | 6 | 7 | 8 | 9 | 10 | 11 | 12 |
|---|---|---|---|---|---|---|---|---|---|
| 학습 행 수 | 556 | 771 | 1,001 | 1,224 | 1,467 | 1,698 | 1,913 | 2,135 | 2,338 |
| 기준선 | 21.36 | 18.22 | 16.15 | 15.45 | 20.20 | 16.00 | 19.00 | 20.52 | 23.15 |
| LightGBM | 18.63 | 16.14 | 14.97 | 11.34 | 17.44 | 13.01 | 17.41 | 17.68 | 20.85 |

**해석**
- **완료 기준 통과**: 18.91% → 16.36% (-2.55%p). 오차율 8% 이내 구간 25.27% → 29.15%, 정산금 시뮬레이션 +10% (0단계 3,619 기준으로는 18.81% → 16.28%, -2.53%p, +9%)
- **9개월 모두 기준선보다 낫다.** 기준선에서 풍향 곡선이 오히려 나빴던 초반 달(4월 학습 556행)에서도 2.7%p 낫다 → 풍향을 sin/cos 연속값으로 받아 표본이 적어도 풍향 정보를 쓸 수 있다는 가설과 맞다. 기준선이 persistence에 졌던 7월도 이긴다(11.3% vs 12.3%)
- **피처 중요도**(1~11월 학습 모델): 100m 풍속 32%(시작·끝 합), 10m 돌풍 18%, 풍향 26%, 기온 11%, 기압 6%, 구간 번호 3%
  - 풍향은 cos 성분(남북 방향)이 sin보다 크다. EDA 15-1에서 남풍 계열(150~210°)의 터빈/GFS 풍속 비가 2.4~2.6배로 컸던 것과 맞다
  - 기온이 11%로 꽤 크다. 월 피처가 없으니 계절·대기 안정도를 대신 담는 것으로 보인다. 실제로 그런지는 확인하지 않았다
  - 구간 번호(시각)는 3%로 작다. EDA 16-1의 시각별 편차는 기온(하루 주기)이 일부 대신 설명하는 것으로 보인다
  - 10m 풍속은 시작·끝 합쳐 4%로 작다. 100m 풍속과 상관 0.99라 정보가 겹친다 (EDA 17-2)
- **lomo(16.84%)가 expanding(16.36%)보다 나쁜 것은 이상이 아니다.** 평가 표본이 다르다. lomo는 1~3월(강풍·장기 정지가 많은 달)까지 평가에 들어간다
- **남은 오차 16%의 대부분은 날씨·지점 대표성 쪽이다** (EDA: 실측 풍속을 알면 변환 오차 2~4%). 0단계 이후 정확도 개선은 하지 않고 MLOps 단계로 넘어간다. 개선 후보는 메모만: 고해상도 예보(ECMWF IFS 등), L2 + 단조 제약 비교, 하이퍼파라미터 탐색(평가 구간과 분리된 검증 구간 필요)

### 수치 읽는 법 (2026-12-04 정리)
**NMAE의 의미**: 3시간 구간마다 |실제 평균 출력 − 하루 전 예측| ÷ 설비용량(3,600kW)을 구해 평가 구간(4~12월 2,001개) 전체를 평균한 값

| | NMAE | 구간당 평균 오차 | 3시간 발전량으로 |
|---|---|---|---|
| 기준선 (GFS+풍향 곡선) | 18.91% | 약 681kW | 약 2,040kWh |
| LightGBM | 16.36% | 약 589kW | 약 1,770kWh |

- "정확도 84%"가 아니다. 분모가 실제 출력이 아니라 설비용량이라, 약풍 구간이 많으면 작게 나온다. 제도 평가 대상(출력 ≥ 360kW)만 보면 LightGBM 19.65%
- 평균이므로 구간마다 고르게 틀린다는 뜻도 아니다. 약풍 구간은 거의 맞고, 바람이 급변하는 구간에서 크게 틀린다

**이론값은 두 종류**

| | 곡선에 넣는 풍속 | 알 수 있는 때 | 프로젝트에서 |
|---|---|---|---|
| A. 예보 이론값 | GFS 예보 풍속 | 하루 전 | 기준선 GFS 곡선이 이것의 경험곡선 버전 (제조사 곡선 대신 "GFS 풍속 → 실제 출력"을 데이터로 만듦) |
| B. 실측 이론값 (`Theoretical_Power_Curve` 컬럼) | 그 시각 터빈 실측 풍속 | 사후 | 비정상 판정에만 사용. 예측 입력이 아님 |

**오차 분해**: 실제 − A = (B − A: 예보 풍속이 틀린 몫) + (실제 − B: 터빈 상태·곡선 몫)
- 실제 − B (노후화·정지·출력 제한·곡선 오차)는 작다: 실측 풍속을 알 때 남는 오차가 약 4% (EDA 7번, 정상 구간 2.1%)
- 오차의 대부분은 B − A, 즉 예보 풍속과 터빈 지점의 실제 풍속 차이다 (터빈 풍속이 GFS의 평균 1.44배, 풍향별 1.07~2.61배)
- ML이 기준선을 이기는 이유: 예보 풍속이 이 지점에서 체계적으로 틀리는 방식(풍향·기온별)을 학습해 보정한다. 천천히 진행되는 노후화는 재학습으로 따라가고, 갑작스러운 정지는 날씨로 예측할 수 없으므로 학습에서 빼고 7단계 리포트에서 "터빈"으로 분류한다

**기준선의 역할 = 넘어야 할 바닥선** (오차는 낮을수록 좋다)

| 수준 | NMAE | 의미 |
|---|---|---|
| climatology | 31.16% | 날씨 없이 시각별 평균 |
| persistence | 25.46% | 전날 09-12 UTC 출력이 계속된다고 봄 |
| 기준선 | 18.91% | ML이 이것보다 낮아야 쓸 이유가 있음 |
| LightGBM | 16.36% | 현재 |
| 하한 (실측 풍속을 알 때) | 약 4% | 예보가 완벽해도 남는 변환·터빈 오차 |

- 0단계 판단: 평균만 보지 않고 9개월 모두 기준선보다 낮은지, 제도 지표(cf10 22.31 → 19.65%, hit8 25.27 → 29.15%, 정산금 +10%)도 나은지 확인했다
- 운영(7단계): 매일 이길 필요는 없다. 하루치는 우연에 흔들리므로 "여러 날 연속 기준선보다 나쁨"을 재학습 신호로 쓴다 → (2026-12-07 분석 후 변경) 기준선도 같은 GFS를 써서 예보 쪽 변화를 못 잡으므로, 재학습 신호는 "최근 28일 풍속 몫 평균 ≥ 12%p" (5장 "7단계 설계 결정")
- 모델 교체(6단계): 기준선보다 낮은 것은 최소 조건이고, 실제 승인 기준은 현재 운영 모델(champion)보다 나은가다

**고정값 요약 (windfc 0.2.0)**: 사람이 정한 "정의"다. 바꿀 때만 바뀐다. 위 NMAE는 이 정의와 데이터로 학습·평가한 "결과"다 (데이터·피처·하이퍼파라미터가 바뀌면 같이 바뀜. 같은 입력이면 바이트까지 재현)

| 항목 | 값 | 출처 |
|---|---|---|
| 평가용 설비용량 `CAP_KW` | 3,600kW | 이론 출력 곡선의 정격 |
| 판정용 최대 출력 `ABN_CAP_KW` | 3,618.73291015625kW | 2018년 실측 출력 최대 |
| 판정용 cut-in `ABN_CUT_IN_MS` | 3.249346766471858 m/s | 출력 > 10kW 실측 풍속의 하위 1% |
| 정지 판정 | 풍속 ≥ 4.25 m/s 이고 출력 ≤ 0 | 위 cut-in + 1 |
| 저출력 판정 | 이론 출력 ≥ 361.87kW 이고 실제 < 이론의 50% | 판정용 최대 출력의 10% |
| 제도 평가 대상 (cf10) | 실제 출력 ≥ 360kW | 설비용량의 10% |
| 오차율 6% / 8% | 구간 오차 ≤ 216kW (4원/kWh) / ≤ 288kW (3원/kWh) | 설비용량 기준 |
| 사양상 cut-in | 3.0 m/s | 이론 출력 곡선. 기록만 함 |

- 기준선 후보 (미구현): 순수 예보 이론값 A (GFS 100m 풍속 → 데이터의 이론 곡선). 경험곡선이 흡수하는 1.44배 어긋남을 못 고쳐 크게 낮게 예측할 것으로 예상. 넣으면 "예보 이론값만 쓸 때 → 경험곡선 → LightGBM"이 오차를 각각 얼마나 줄이는지 한 표로 보인다

### 0단계 결과 고정
- ✅ LightGBM 재현성 설정(위 "LightGBM 설정")으로 두 번 실행 → `preds_3h.csv`가 바이트 단위로 같음(`cmp`). 숫자도 설정 전과 같아서 위 표는 그대로다
- ✅ 2026-12-03 개발 컨테이너에서 테이블·기준선·LightGBM 스크립트를 다시 실행 → 기존 결과와 바이트 단위로 같음. 백업은 개발 컨테이너 안 `~/stage0_ref`(호스트에서는 보이지 않음). 3단계 검증의 정답 파일은 `/data/mlops`의 `archive/`·`reports/`
- 패키지 버전은 3단계 이미지에서 고정했다 (5장 "3단계 구성 내역"). git은 4단계부터 쓴다 (GitHub 저장소, 5장 "4단계 설계 결정")
- 0.2.0부터 기준 결과는 `/data/mlops/ref/windfc-0.2.0/`(`reports/`, `evaluate.log`). `/data/mlops/reports/`는 0단계(설비용량 3,619) 결과로 그대로 둔다. 병합 CSV·테이블·기준선 예측은 두 버전이 같다

### 프로젝트 구조
0단계는 호스트 `/data/mlops`를 개발 컨테이너(Docker `python:3.13.9`, 이름 `eda`)의 `/workspace`에 마운트해 실행했다. 단계별 설치·검증 스크립트는 호스트 `/data/stage/`에 따로 있다.
```
/data/mlops/  (= 개발 컨테이너 /workspace)   # 0단계 스크립트의 상대 경로 기준
├── archive/
│   ├── T1.csv
│   ├── weather_2018_era5.csv
│   ├── gfs_0p25_2018_dayahead.csv
│   ├── gfs/                        # GFS 회차별 캐시 run_YYYYMMDDHH.csv (이어받기용, 현재 비어 있음)
│   ├── era5_neighbors_2018.csv     # 진단용 캐시 (없으면 실행 시 Open-Meteo에서 받음)
│   ├── reanalysis_models_2018.csv  # 진단용 캐시
│   ├── merged_2018_10min.csv       # eda.py 실행 시 생성 (3단계부터는 windfc merge)
│   └── table_3h.csv                # make_table_3h.py 실행 시 생성 (3단계부터는 windfc table)
├── train/eda.py
├── prep/make_table_3h.py
├── baseline/baselines_3h.py
├── train/train_lgbm_3h.py
├── data_collection.ipynb, data_eda.ipynb, data_merge.ipynb, train.ipynb   # 작업 노트북
├── reports/eda/                    # 실행 시 생성
├── reports/baseline/               # metrics_3h.csv, preds_3h.csv (실행 시 생성)
├── reports/lgbm/                   # metrics_3h.csv, preds_3h.csv (실행 시 생성, 0단계 = 설비용량 3,619 기준)
├── ref/windfc-0.2.0/               # 0.2.0 기준 결과 reports/, evaluate.log (stage3/verify.sh가 저장)
└── requirements.txt                # 개발 컨테이너 전체의 pip freeze (jupyter 등 포함)

/data/stage/                        # 호스트에서 root로 실행
├── stage1/                         # install.sh, verify.sh, quadlet/*.container, k8s/*.yaml
├── stage2/                         # install.sh, verify.sh, netdiag.sh, common.sh, Containerfile, smoke.py, s3tool.py, k8s/*.yaml
├── stage3/                         # build.sh, verify.sh, Containerfile, requirements.txt, windfc/*.py (0.2.0)
└── stage3-0.1.0/                   # 0.1.0 보관
```
4단계부터 코드는 GitHub 저장소 `DUYONG-BAEK/turbine-scada-mlops`(브랜치 `main`)에서 관리한다. 데이터는 위 호스트 폴더와 SeaweedFS에 그대로 둔다.
```
turbine-scada-mlops/
├── docs/mlops-plan.md
├── stage0/                         # train/eda.py, prep/make_table_3h.py, baseline/baselines_3h.py, train/train_lgbm_3h.py (기록용 사본, 실행은 /data/mlops에서)
├── stage1/  stage2/  stage3/       # /data/stage에서 옮김. stage3-0.1.0은 넣지 않음
├── stage4/                         # Airflow 설치·검증 스크립트, 재생 검증
├── stage5/                         # DB·API·Grafana(kube-prometheus-stack) 설치, schema.sql, 재생 검증(verify.sh, check_*.py), k8s/, grafana/
├── stage7/                         # 드리프트 서비스(monitor/, build-monitor.sh), 기준값 분석(analyze.*, 8단계 재학습·입력 보정 시험 포함), 설치·검증(install.sh, verify.sh, hitl.py), k8s/, grafana/, tests/
├── stage8/                         # sim_promotion.py (승격 규칙 검정 방법 비교 시뮬레이션)
└── dags/                           # git-sync가 Airflow에 연결하는 폴더: windfc_feed.py, windfc_pipeline.py, windfc_decision.py(7단계 사람 판단), windfc_tasks.py(공용), windfc_smoke.py(설치 확인용)
```

### 실행 방법
0단계 스크립트 (개발 컨테이너 안, `/workspace`에서. Python 3.13.9, venv 없이 컨테이너의 시스템 Python):
```bash
python train/eda.py               # EDA 출력 + archive/merged_2018_10min.csv
python prep/make_table_3h.py      # merged + GFS 원본 → archive/table_3h.csv
python baseline/baselines_3h.py   # 기준선 → reports/baseline/
python train/train_lgbm_3h.py     # LightGBM vs 기준선 → reports/lgbm/
```
3단계부터 (호스트에서 이미지로. 입력·출력 폴더를 `/work`에 마운트):
```bash
podman run --rm -v <작업 폴더>:/work:Z localhost:5000/windfc:0.2.0 merge     # table, evaluate, train, predict도 같은 방식
```
- 진단용 캐시 파일이 없으면 첫 실행 때 Open-Meteo에서 받으므로 인터넷이 필요하다. 호출 한도에 걸리면 자동으로 기다렸다가 다시 시도한다.

### EDA 출력 내용
| 섹션 | 내용 |
|---|---|
| 1~2 | 기본 정보, 결측 구간 상세 (`gaps.csv`) |
| 3~4 | 데이터 품질, 정지·저출력 이벤트 (`abnormal_events.csv`) |
| 5 | 월별 출력·풍속·이용률 |
| 6 | horizon별 persistence·climatology NMAE |
| 7 | 실측 풍속 기준 풍속→출력 변환 오차 (하한) |
| 8~9 | ERA5·GFS 파일 점검 |
| 10 | SCADA vs ERA5 시차별 상관 (진단. 보정은 고정값 `SCADA_UTC_OFFSET_H = 0`) |
| 11~14 | 풍속 일치도, GFS 예보 오차, 위치 검증, 해상도 비교 |
| 15~16 | 풍향 구간별·계절별 풍속 비, GFS 오차의 시각별·월별 패턴 |
| 17 | 출력과 변수의 상관, GFS 변수끼리의 상관 |
| 18 | 풍속 소스별 출력 오차 (경험곡선, 월별 교차검증) |
| 19 | 병합 CSV 저장 |

그래프 (`reports/eda/`): `power_curve.png`, `horizon_baselines.png`, `monthly.png`, `sample_week.png`, `missing_daily.png`, `scada_tz_lag.png`, `power_vs_wind_sources.png`

---

## 참고 자료
- Neptune 서비스 종료: https://docs.neptune.ai/transition_hub
- lakeFS의 DVC 인수: https://lakefs.io/blog/lakefs-acquires-dvc/
- MinIO 커뮤니티판 단종 경과: https://tuxcare.com/blog/minio-els/
- Prefect의 Dagster 인수: https://www.edgewisely.com/top-7-data-orchestration-and-workflow-platforms-in-2026/
- Langfuse 인수 및 LLM 관측성 도구 정리: https://llmtools.cc/blog/llm-observability-acquisitions-2026/
- 모델 모니터링 마인드셰어: https://www.peerspot.com/categories/model-monitoring
- Databricks의 Tecton·Fennel 인수: https://www.edgewisely.com/top-7-ml-feature-stores-2026/
- 오픈소스·관리형 MLOps 도구 비교: https://www.guideflow.com/blog/mlops-tools
- Airflow·Prefect·Dagster 비교: https://dataworkers.io/resources/airflow-vs-prefect-vs-dagster-2026/