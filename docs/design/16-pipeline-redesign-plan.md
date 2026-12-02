# 상품 데이터 파이프라인 재설계 전체 설계안

갱신일: 2026-10-23 · 상태: 구현 전 설계안

[파이프라인 재설계 결정](15-pipeline-redesign-decision.md)을 단계별 책임, 작업 순서, 완료 기준으로 정리한 설계다. 구현 전에 썼으며, 아래 "현재 v2"는 작성 시점의 초기 v2 코드를 가리킨다. 이 설계로 구현한 결과는 [`src/data_pipeline_v2/`](../../src/data_pipeline_v2/README.md)와 [성능 개선 이력](../../src/data_pipeline_v2/docs/performance-history.md)에 있다.

## 1. 설계의 핵심

**NiFi가 주기 크롤링을 조정하고, 내구성 있는 Outbox가 변경 이벤트를 Kafka에 전달한다. 크롤 완료 시 고정한 topic-partition offset 범위만 Spark batch가 Executor에서 병렬 처리해 Bronze·Silver·Gold를 만들고 MySQL에 게시한다. 상시 consumer나 Spark streaming query는 두지 않으며, 적체와 자원 여유가 확인될 때만 완료 batch 사이를 제한적으로 겹친다.**

- Kafka는 크롤과 Spark 사이의 durable buffer·재전달 원천이며, Spark는 분산 변환·검사·집계를 맡는다.
- `product_key`로 같은 상품 이벤트를 같은 Kafka partition에 기록한다. 최신값은 Kafka 도착 순서가 아니라 원천 버전과 업무 규칙으로 보호한다.
- 크롤 완료·Kafka 발행 완료 manifest로 입력 offset 범위를 고정한다. 재시도는 같은 event ID와 payload hash를 사용하고 중복을 멱등 처리한다.
- 관리자 승인·활성화·이를 위한 Silver/Gold 재실행은 제거한다.
- 정제와 필수 일관성 검사는 유지한다. 정상 처리마다 반복하는 상세 전수 감사는 별도로 실행한다.
- 원천 식별·업무 규칙·계보·멱등 복구는 보존하고 실행·읽기·저장 구조는 교체한다.
- [재설계 결정](15-pipeline-redesign-decision.md)의 확정 요구가 우선한다. 이전 설계의 승인·활성화 유지안은 적용하지 않는다.

## 2. 목표 구조와 책임

```mermaid
flowchart LR
    N[NiFi 주기 실행] --> C[크롤러]
    C --> SRC[(MongoDB 원천)]
    C --> O[내구성 Outbox]
    O --> K[Kafka 상품 키별 이벤트]
    K --> DM[크롤 batch 전달 manifest<br/>partition별 offset 범위]
    DM -->|crawl_batch_id + manifest_id| N
    N -->|유한 offset 범위| J[Spark batch 입력]
    K --> J
    J --> B[Bronze 입력 검사·저장]
    B --> S[Silver 분산 정제·관계 검사]
    S --> G[Gold 변경 상품 계산]
    G --> DB[MySQL 묶음 게시]
    B --> Q[허용된 불량 원문만 격리]
    S --> H[품질 보류·원천 참조]
    G --> H
    DB --> R[별도 추천 준비]
```

| 책임 | 처리 원칙 |
|---|---|
| 수집·기동 | NiFi가 주기 크롤을 시작하고 source 완료 및 Kafka 발행 완료 manifest를 확인한 뒤 batch 실행 요청 |
| 원천·이벤트 발행 | 크롤러가 원천을 보존하고 허용된 변경만 durable outbox에 기록. 발행 누락·응답 유실은 같은 event ID로 재전달 |
| Kafka 버퍼 | 상품 키별 파티션 순서, 내구성 있는 보관·재전달, 크롤 batch별 partition offset manifest 제공 |
| 입력·Bronze | 고정 offset 범위만 Spark batch로 읽고 batch ID·event ID·payload hash를 검증, 최소 검사·정상/격리 분기·중복 방지 |
| Silver | Spark batch Executor에서 형식·단위·분류 정제와 관계 검사 |
| Gold | 변경 상품의 필요한 근거만 결합해 현재값·계보 확정 |
| MySQL | 완료된 Gold를 묶음으로 읽고 짧은 트랜잭션으로 직접 게시 |
| 실행 제어·복구 | crawl/delivery/stage manifest·진행 상태·용량 예약·버전 보호. Kafka offset만으로 상품 최신성을 판단하지 않음 |
| 운영·감사 | 경량 상태 조회와 상세 검증 분리, offset backlog·처리량·지연·보존 여유 계측 |

크롤러는 MongoDB 원천을 보존하고 Kafka 발행 의도를 내구성 있는 Outbox에 남긴다. 이벤트 발행자는 Kafka 저장 확인 뒤 batch별 전달 manifest를 확정한다. manifest에는 `crawl_batch_id`, 입력 이벤트 집합 hash·건수, schema version, topic-partition별 시작 offset(포함)과 끝 offset(제외)을 기록한다. NiFi는 완료 manifest ID를 전달해 유한 Spark batch job을 시작·감시한다. 중복 기동은 같은 logical batch ID로 멱등 처리한다. offset 범위에 다른 batch 이벤트가 섞일 수 있으므로 Spark는 batch ID와 event ID로 범위를 다시 필터·검증한다. 상시 streaming query나 streaming checkpoint는 두지 않는다. 같은 저장 대상의 writer는 하나로 유지한다.

## 3. 현재 v2에서 더 바꿀 부분

현재 `src/data_pipeline_v2`에는 직접 게시·입력 고정·결과 재사용·영속 인계·시간 계측의 기반이 있다. 다만 **NiFi 완료 신호와 내구성 있는 Kafka 발행 원장, Kafka offset manifest를 이용한 유한 batch 입력, Spark Executor 분산 변환, 실제 단계 병행은 아직 부족하다.**

멱등성은 현재 **작업·단계 재실행 수준까지 고려**되어 있다. 고정 `job_id`·행 키·게시 receipt로 중복 결과와 MySQL 응답 유실을 복구하지만, NiFi 완료 crawl manifest 수신과 Kafka 이벤트 재전달·offset 범위 고정은 아직 연결되지 않았다. 목표 구조는 요청과 Kafka 발행을 at-least-once로 보고 `crawl_batch_id`·event ID·payload hash·규칙 버전으로 실행을 식별한다. 각 단계는 출력과 완료 manifest를 확정한 뒤 다음 단계로 넘기며, 같은 원천 키·hash는 재사용하고 내용 충돌은 덮어쓰지 않는다. Delta의 키 사전 조회 후 append는 동시 writer를 원자적으로 막지 못하므로 대상별 단일 writer 소유권을 강제하거나 실제 런타임에서 검증한 원자적 transaction/MERGE를 사용한다.

| 핵심 문제 | 변경 방향 |
|---|---|
| 기본 대기 상한 3개가 처리할 상품 수도 제한 | 처리 배치 크기와 게시 대기 용량 분리 |
| 원문을 읽은 뒤 재사용 판정, 반복 proof·상품별 Gold 조회 | 재사용 선판정, 배치별 조회·쓰기·게시 입력 재사용 |
| 변경 상품의 전체 관측 이력 재조회 | 신규 관측과 필요한 기존 상태만 결합 |
| NiFi 크롤 완료 신호·Kafka 유한 입력·Spark batch 경로 부재, Driver Python 중심 정제 | delivery manifest로 Kafka offset 범위를 고정하고 Spark DataFrame/SQL batch 경로 구현 |
| 게시와 정제가 전역 잠금 안에서 순차 실행 | 짧은 상태 잠금, 완료 배치별 제한 병행 |
| 전체 scope 상태 순회·행별 SQL·원격 lease 확인 반복 | 경량 상태 색인, 묶음 SQL, 소유권 보호를 유지한 왕복 축소 |

기존 100건 기록에서는 순수 Silver·Gold 계산이 합계 **1.673초**였고 읽기·저장·증명 비용이 컸다. 따라서 계산만 병렬화하거나 Worker만 늘리는 방식으로 해결하지 않는다. **v2의 실제 개선 배율은 아직 측정되지 않았다.**

## 4. 작업 순서

| 순서 | 작업 | 다음 단계로 넘어갈 기준 |
|---|---|---|
| 0 | Kafka 이벤트 계약·Outbox 복구·crawl/delivery manifest·목표 처리량·게시 계약 확인 | 발행 완료·offset 범위·재요청·복구·보존 기간 명확화. 미정 목표는 따로 표시 |
| 1 | 처리 배치와 게시 대기 용량 분리 | 3상품 강제 제한 제거, 바이트/메모리 상한과 포화 시 재개 검증 |
| 2 | 반복 I/O·proof·전체 이력 조회 축소 | 무변경 쓰기 0, 단일 변경 범위 제한, 실제 읽기·호출 감소 |
| 3 | NiFi 완료 신호·Kafka bounded batch input·Spark 분산 처리 구현 | manifest offset 범위만 읽고 Executor 변환·입출력·재시도·종단 정합성 확인 |
| 4 | 배치 병행 필요성과 효과 측정 | 이전 게시가 다음 완료 배치를 지연시킬 때만 실제 겹침·성능 이득을 확인하고, 포화 시 신규 예약 제한 |
| 5 | MySQL·lease 왕복 최적화 | 원자성·버전·소유권 보호를 유지하며 SQL·대기 감소 |
| 6 | 동일 조건 성능 비교 | 초기/증분 처리량·p95 지연·offset backlog·물리 I/O 개선 확인 |
| 7 | 제한 범위부터 운영 전환 | NiFi 재기동·Kafka 재전달·offset 만료 복구·중복 요청·미완료 batch 및 writer 충돌 복구 확인 |

현재 v2의 책임 분리는 활용하되 내부 계약과 처리 흐름은 교체한다. **로컬 구현·검증 → 변경 검토·커밋 → 서버 이전·동작 확인** 순서로 진행한다. 계측은 마지막에 붙이지 않고 각 변경부터 적용한다.

## 5. 지켜야 할 조건과 완료 기준

- 전역 exactly-once를 가정하지 않는다. 같은 crawl batch 재요청·Kafka 중복 발행·offset 범위 재실행·부분 저장·DB 응답 유실은 manifest·실행 원장·MySQL receipt의 경계별 멱등 재시도로 복구하고, 같은 원천 키에 서로 다른 payload가 오면 충돌로 처리한다.
- 전달 manifest는 모든 고유 outbox event의 Kafka 저장 확인 후에만 완료한다. 명시적 topic-partition offset 범위·이벤트 수·hash를 기록하고 Spark 입력은 batch ID로 필터링해 검증한다.
- 오래된 변경이 최신 값을 덮지 않고, 불량 관측 하나가 다른 정상 상품·기존 정상본을 훼손하지 않는다.
- 필수 검사는 작성 경계에 유지한다. Kafka·Lake 보관 불가 원문은 저장하지 않고, 허용된 격리 데이터는 접근·보존·삭제 정책을 적용한다.
- Kafka 보존 기간은 backlog 및 복구 SLA보다 길게 설정한다. offset 만료 시 durable outbox/Mongo 원천에서 같은 event ID·payload hash로 재발행하며, 완료 전에는 누락 없는 입력으로 취급하지 않는다.
- 상품 게시와 추천 준비를 구분한다. 기존 이미지·벡터·인덱스는 버전·완료 근거 확인과 프로젝트 재사용 절차 없이 재생성하지 않는다.
- 동일 입력·런타임·자원·누적 저장 조건에서 초기 적재, 무변경, 단일 변경, 크롤 완료 batch와 복구를 비교한다.
- 크롤 시작부터 MySQL 게시까지와 크롤 완료부터 파이프라인 게시까지를 분리 계측한다. Kafka 발행·manifest 대기, Spark 기동·offset read·실제 스캔 바이트·action/commit, SQL 왕복, 처리량, p95 지연과 backlog를 확인한다. 설치 성공·단일 상품 연결·로컬 대역 통과만으로 성능 완료를 선언하지 않는다.
