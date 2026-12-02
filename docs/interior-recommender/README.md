# interior_recommender 역할별 라우팅

2026-10-21: [로컬 시연 분리](local-demo.md). dev 원본은 `src/demo_sketchon/`, #34 시연은 `src/local_demo/`에서 별도 실행한다. 아래 기존 SketchOn 경로 설명은 dev 원본/과거 통합 기록이며, 시연 변경은 새 폴더에만 반영한다. 공유 MySQL·Garage·Delta 어댑터는 유지한다.

2026-10-18 SketchOn은 웹과 별도 SQLite 작업 워커로 실행한다. 상태·lease·재시도는 작업 원장, 추천 조정/규칙은 기존 application/domain, Gemini native async 통신은 adapters가 맡는다. [실행 책임·설정·후속 파이프라인 연결](execution.md)을 확인한다. 아래 독립 웹의 로컬 스레드풀과 구분한다.

2026-10-16 코드 기준. 패키지 이름은 `interior_recommender`다. 이 문서는 실제 로컬 호출과 담당 코드를 찾는 진입점이며, 서비스 설계 기준은 [직접 추천 계약](../design/12-direct-recommendation.md)이다.

## 문서 계층과 읽는 순서

`프로젝트 README → docs/README → 이 라우팅 → 호출 구조 → 담당 역할 → 상세 설계/코드/검증` 순서로 읽는다. 요구사항은 [BRD](../BRD_3차.md)·[PRD](../PRD_3차_초안.md), 서비스 전체 설계는 [설계 라우팅](../design/index.md), 실행 명령은 [패키지 안내](../../src/interior_recommender/README.md)에 둔다.

| 담당·작업 | 먼저 읽을 문서 | 함께 확인할 문서 | 구현 위치 |
|---|---|---|---|
| dev 원본·시연 실행 분리 | [로컬 시연 경계](local-demo.md) | [시연 README](../../src/local_demo/README.md), [서버 연결](server-catalog.md) | `src/local_demo/`, `scripts/Start-LocalDemo.ps1`; dev 원본은 `src/demo_sketchon/` |
| MySQL·Garage·Delta 상품 연결 | [서버 카탈로그](server-catalog.md) | [카탈로그](roles/catalog.md), [게시 계약](../design/13-gold-mysql-publication.md) | `catalog/server.py`, `catalog/server_embeddings.py`, `product_pipeline/embedding_{table,vectors}.py` |
| 임베딩 모델 교체·로컬 임베딩 실행 | [서버 카탈로그 · 로컬 임베딩 모델](server-catalog.md#로컬-임베딩-모델-open_clip-vit-b-32) | [호출 구조](call-structure.md) | 인프라: `adapters/open_clip.py`(로컬 모델), `adapters/router.py`(제공처 선택). 설정: `config.py`(모델·차원·전처리 기본값). 응용: `application/direct.py`(질의 조각·스타일 문구). 표현+응용: `catalog/local_embeddings.py`(snapshot 재임베딩). 해석 프롬프트 문구: `domain/recommendation.py::context_prompt`. 의존 방향: `application` → `adapters`·`domain`, 어댑터는 `domain`을 import하지 않는다 |
| 로컬 MySQL로 연결 경로 검증(시험 전용) | [서버 카탈로그 · 로컬 MySQL 연결](server-catalog.md#로컬-mysql-연결-시험-전용) | [실행·복구](execution.md) | 인프라: `catalog/server.py`(`LocalObjects`, 로컬 호스트 TLS 분기), `catalog/sql/local_service_schema.sql`(v2 스키마 생성본). 시드(표현+응용, 행 생성 함수+MySQL 쓰기): `catalog/local_seed.py`. 순위 규칙 `domain/`은 바꾸지 않는다. 의존 방향: `local_seed` → `server`(설정·접속) → `domain` |
| 서비스 상품 이미지 임베딩·인덱스 등록·활성화 | [서버 카탈로그 · 임베딩·인덱스 배치](server-catalog.md#상품-임베딩인덱스-배치-catalogindex_batch) | [데이터 사전 · 광고 서빙](../design/data-dictionary/06-ad-serving.md) | `catalog/index_batch.py` 한 모듈: 도메인(대상 선정·증분 계획·manifest·인덱스 ID 순수 함수), 인프라(`VectorStore` 버전 폴더, `MySQLIndexWriter` 한 트랜잭션), 응용(`run`), 표현(`main`). 읽기는 `catalog/server.py`(`connect`, `object_store`, `DeltaVectors`). 의존 방향: `index_batch` → `server`·`adapters/open_clip` → `domain` |
| 추천 이후 선택 상품 이미지 생성 | [상품 배치 미리보기](product-preview.md) | [웹](roles/web.md), [실행·복구](execution.md) | `application/preview.py`, `recommendations/preview_submissions.py`, worker/adapters |
| SketchOn 단일 서버 MVP | [SQLite 실행·복구](execution.md), [통합 설치·실행](../../src/demo_sketchon/docs/ver2/직접추천_통합_실행.md) | [웹 담당](roles/web.md), [호출 구조](call-structure.md) | `recommendations/{views,submissions,queue,worker}.py` → `application/direct.py`, `application/deferred.py` |
| 전체 호출·영향 분석 | [호출 구조](call-structure.md) | [전체 아키텍처](../design/00-architecture.md) | 아래 전체 계층 |
| 방 인테리어 특징·v3 점수·구버전 호환 | [방 특징 추천](interior-ranking.md) | [추천 규칙](roles/domain.md), [카탈로그](roles/catalog.md) | `domain/interior.py`, `domain/recommendation.py`, `application/direct.py` |
| 프런트엔드·HTTP·Canvas 연동 | [웹 진입과 연동](roles/web.md) | [Canvas 연결 계약](../../src/interior_recommender/web/INTEGRATION.md) | `web/` |
| 추천 실행·상태·재시도 | [실행 조정](roles/application.md) | [Application 설계](../design/04-application-ai.md), [복구](roles/operations.md) | `application/`, 공통 `pipeline.py` |
| AI 응답·조건·추천 순위·상품 링크 | [추천 규칙](roles/domain.md) | [직접 추천 계약](../design/12-direct-recommendation.md), [크기 정책](../design/11-scale-policy.md), [상품 연결](../design/09-product-links.md) | `domain/`, `adapters/` |
| 수집 원장·규격 정제·사전 벡터 | [카탈로그 준비](roles/catalog.md) | [데이터 파이프라인](../design/02-data-pipeline.md), [추천 서버](../design/07-ad-server.md) | `catalog/` |
| 설정·외부 API·보존·회귀 검증 | [운영과 검증](roles/operations.md) | [운영 설계](../design/06-operations-migration.md), [Kafka 설계](../design/05-kafka-jobs.md) | `config.py`, `assets.py`, `pipeline.py`, `adapters/`, `tests/` |
| 기존 생성 CLI·웹 유지 | [기존 생성 경로](roles/legacy.md) | [전환 경계](../design/08-template-generation.md) | `cli.py`, `web/workflow.py`, `pipeline.py` |

## 갱신 규칙

- 호출 순서·실행 모드·모듈 위치를 변경하면 [호출 구조](call-structure.md), 해당 역할 문서와 이 표를 함께 갱신한다.
- API·입출력·상태·복구 변경은 웹/실행/운영 담당 문서를 함께 확인한다. 스키마와 서비스 계약 변경은 기존 설계 라우팅으로 돌아가 관련 설계·속성 사전도 갱신한다.
- 구현의 기준 경로는 새 역할 패키지다. 기존 모듈은 외부 import와 명령 호환용으로 유지하고 신규 내부 호출은 새 경로를 사용한다.
- 기존 상세 설계 파일명과 앵커는 유지한다. 이 폴더에는 코드 책임·호출·검증 위치를 두고 서비스 정책 전문을 복제하지 않는다.
- 로컬 파일/스레드풀 구현과 서비스 DB·Kafka·Bronze·FAISS 운영 배포를 구분한다. 코드 이동으로 API 횟수나 처리량이 개선되었다고 표현하지 않는다.

이번 계층화는 Python 모듈 배치와 호출 경로를 정리한다. `Pipeline`·`Studio`에 남아 있는 공통 기반과 생성 전용 기능의 결합은 [호출 구조의 공통 경계](call-structure.md#공통-경계와-남은-결합)에 명시한다.
