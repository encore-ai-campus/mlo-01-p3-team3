# pipeline_v2.legacy

v2가 쓰는 v1 모듈의 복사본이다. v1(`src/data_pipeline`)은 v2 착수 전 상태로 보존하므로, v2는 v1 패키지를 import하지 않고 이 복사본만 쓴다.

- 출처: `src/data_pipeline/product_pipeline`의 커밋 `b8424ee` 상태. v2가 직접 쓰는 모듈, 서버 스크립트가 쓰는 `kafka_tls`·`spark_runtime`·`objects`, 이들이 import하는 모듈까지 43개를 바이트 그대로 옮겼다.
- 모듈 안의 import는 모두 상대 경로라서 수정하지 않았다. `silver/offer_identity.py`의 `repo://product_pipeline/...` 문자열은 출력 데이터에 들어가는 값이므로 Gold 결과가 같게 유지되도록 그대로 둔다.
- v2를 위해 바꿀 코드는 여기서 고친다. v1은 고치지 않는다.

## 수집 적재 사본 (2026-10-29 추가)

크롤 export를 봉인 스냅샷으로 만들고 Mongo 원천(`raw_products`·`ingestion_observations`)으로 적재하는 단계다. v2만으로 운영하기 위해 옮겼다. 명령은 `run_pipeline.py ingest-prepare|ingest-plan|ingest-rehearse|ingest-preflight|ingest`이며 `interfaces/ingest_cli.py`가 v1 `cli.py`의 같은 명령을 대신한다.

- 출처: `src/data_pipeline/product_pipeline`의 커밋 `2bf3095` 상태. 바이트 그대로 옮긴 13개: `snapshot`, `live`, `runner`, `ingestion/__init__`, `ingestion/observation`, `ingestion/attempts`, `infrastructure/ingestion_audit`, `journal`, `ports`, `retry`, `local`, `config`, `console`. `publisher`·`cli`·`bootstrap`은 옮기지 않았다.
- **이벤트 발행 제거**: v1 적재는 원천 확인 뒤 관측마다 Kafka `product.raw.collected`에 이벤트를 보냈다(v1 Bronze용). v2 배치는 Mongo에서 원천과 이미지 상태를 직접 내보내므로 이 발행을 뺐다. `runner.ingest`와 `ingestion.observation.process`에서 publisher 인자와 `replay_events`, `events_sent`·`events_reused` 보고 항목이 없다.
  - 새 관측의 마지막 단계는 `RAW_CONFIRMED`다. 등록 때 만드는 `event` 필드는 등록 대조(`check_registration`)와 감사 보관에 쓰이므로 그대로 만들고 보내지 않는다.
  - v1이 남긴 `EVENT_PENDING`·`EVENT_UNKNOWN`·`EVENT_CONFIRMED` 행은 원천이 이미 확인된 행으로 보고 재사용한다. 단계 값은 바꾸지 않고 `last_error`만 지운다. `--repair-raw`도 이 단계를 `RAW_CONFIRMED`로 되돌리지 않는다.
  - `Settings.kafka_topic`은 쓰지 않지만 대상 지문(`fingerprint`)에 들어가 기존 원장 행의 대조에 필요하므로 설정 항목을 그대로 둔다.
- **이미 저장된 이미지(stored)**: 크롤러가 이전 수집에서 올린 이미지를 다시 받지 않고 `status="stored"`로 넘기면 로컬 파일 없이 처리한다.
  - `snapshot.stored_image`는 `sha256`(소문자 hex 64)·`bytes`(20MB 이하)·`width`·`height`(양의 int)·`format`·`extension`(`EXTENSIONS[format]`)만 검사하고 다른 필드는 무시한다. 키는 `images/sha256/<sha[:2]>/<sha>.<extension>`으로 만들고 스냅샷에 복사하지 않는다.
  - `snapshot.verify`는 manifest 파일 목록에 없는 VERIFIED 이미지를 stored로 보고 메타데이터만 검사한다.
  - 적재는 스냅샷에 파일이 없으면 `objects.verify_stored`로 객체 전체 sha256을 읽어 확인한다(쓰기 없음). 없으면 `OBJECT_NOT_STORED`, 다르면 `OBJECT_CONTENT_CONFLICT`로 그 slot을 FAILED로 두고 `image_errors`에 남긴다. `ports.ImageStore`·`local.FileObjects`에도 같은 메서드를 추가했다.
- 같은 입력의 스냅샷 행(원천 문서·`observation_key`·이미지 projection)은 v1 `prepare`와 바이트가 같다(`tests/test_ingest_unit.py`).
- **손상 객체 집계**: 적재 보고에 `object_conflicts`(이번 적재에서 `OBJECT_CONTENT_CONFLICT`로 FAILED가 된 slot 수)를 더했다. `ingest_cli`는 이 값이 0이어야 `loaded`를 참으로 낸다. 같은 키의 객체가 손상된 경우는 다시 내려받아도 고쳐지지 않으므로 운영자 확인 전까지 수집 실행을 적재 완료로 표시하지 않는다.
- **실행 소유(writer.lock)**: `snapshot.prepare`에 `writer_held` 인자를 더했다. `ingest_cli.prepare_run`이 수집기의 `writer.lock`과 사진 폴더의 `.image-download.lock`을 완료 검사부터 봉인까지 쥐고 부르므로, 같은 잠금을 다시 확인만 하던 v1의 검사(잡자마자 놓음)는 이때 건너뛴다. 이 인자 없이 부르면 v1과 같다.

## Silver 변경

- `silver/normalize.py`: 크롤러가 목록만으로 충분하다고 판단해 상세를 일부러 받지 않은 관측(`detail_status="not_needed"`)은 상세 필드 상태를 `EXTRACTION_FAILED`가 아니라 `NOT_COLLECTED`로 기록한다(`dimension_status` 포함). 값 선택은 상세 실패와 같다(목록 값만 사용). 다나와 수집기의 `needs_detail`은 지금까지 항상 참이어서 기존 원천에는 `not_needed`가 없다. 그래서 기존 입력의 Silver 출력은 바이트가 같고 `domain.transform.VERSION`은 올리지 않았다.
