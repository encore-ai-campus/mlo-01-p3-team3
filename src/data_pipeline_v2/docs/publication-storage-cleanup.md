# 게시 사본 정리와 가격 이력의 Silver 단일 보관 설계 (2026-11-03)

상태: 구현했다(§7에 설계와 달라진 점). 아래 2장의 줄 번호는 설계 당시 `feature/#42` 작업 트리 기준이다.

## 1. 배경

v2 게시기(`pipeline_v2/adapters/publication.py`)는 상품을 하나 게시할 때마다 서비스 DB에 행 두 종류를 남긴다. 이 두 종류는 서비스 화면도, Gold 계산도 읽지 않는다.

- **게시 사본 `pipeline_publication_staging`**
  - 게시할 상품 묶음 전체를 `body_json`에 그대로 저장한다. 묶음에는 상품·이미지·판매처·가격 관측·링크가 들어간다(`publication.py:151-154`, `:203-208`).
  - 게시가 끝나도 지우지 않는다. 같은 상품을 다시 게시하면 새 plan ID로 한 벌이 더 쌓인다.
- **가격 이력 `offer_snapshots`**
  - 선택된 판매처의 확인된 KRW 가격 관측을 관측마다 1행씩 남긴다(`publication.py:420-429`).
  - 게시 후 대조(`sql_audit.py:34-37`, `:60-64`, `:105-107`)도 이 행을 다시 읽는다.

사용자 결정(2026-11-03)은 다음과 같다.

- 게시가 끝난 사본은 정리한다.
- 가격 이력은 서비스에서 쓸 계획이 없으므로 MySQL에 두지 않고 Silver(Delta)에만 보관한다.

`AGENTS.md`의 v2 속도 우선 방침에 따라 쓰기량과 공간을 줄이는 방향으로 설계를 바꾼다. 결과 동등성과 복구 가능성은 아래에서 따로 확인한다.

## 2. 코드로 확인한 사실

| 항목 | 근거 | 내용 |
|---|---|---|
| 사본 쓰기 순서 | `publication.py:146-155`, `:190-210` | 첫 트랜잭션이 `pipeline_publications`를 `STAGED`로 만들고 사본을 넣는다. 완료(`COMPLETED`) 여부는 두 번째 트랜잭션에서야 본다(`:158-161`, `:233-240`). 이 순서라면 사본을 지운 뒤 같은 작업을 다시 실행할 때 사본이 다시 생긴다. |
| 사본의 역할 | `publication.py:150-152` | 같은 plan ID에 다른 내용이 오면 거부한다. 그런데 `pipeline_publications.plan_hash`도 같은 묶음 해시(`digest(group)`)이고, `PUBLICATION_PLAN_CONFLICT`가 같은 경우를 먼저 막는다. 그래서 충돌 검사로는 사본이 중복이다. |
| 사본을 읽는 곳 | `publication.py:471-473` | 감사(`audit`)가 사본이 있는지, `body_hash`가 맞는지, `body_json` 해시가 맞는지를 확인한다. 이 감사는 같은 작업을 다시 실행할 때(`:161`, `:238`)와 `batch-audit`(`application/batch.py:417-447`)가 부른다. 사본을 지우면 지금 코드는 `SQL_PUBLICATION_AUDIT_FAILED`로 멈춘다. |
| 가격 이력을 읽는 곳 | `publication.py:227`, `:427-429`, `sql_audit.py` | 게시 전 미리 읽기, 중복 키 확인, 게시 후 대조에서만 읽는다. 추천기(`interior_recommender`)는 읽지 않는다. v1 `src/data_pipeline`은 쓰지만 v1 처리기는 정지 상태다. |
| 완료 증거의 대조 목록 | `publication.py:171`, `:261`, `sql_audit.py:114-117` | `gold_versions_json.service_rows`에 행별 해시가 들어가고, 여기에는 `offer_snapshots`도 포함된다. 현재 상품의 감사는 이 목록을 그대로 다시 읽는다(`publication.py:489-490`). 그래서 `offer_snapshots` 행을 지우면 이미 완료된 게시의 감사가 `SQL_SERVICE_READBACK_CHANGED`로 실패한다. |
| 스키마 사전 검사 | `adapters/mysql.py:10-11`, `:259-289` | `USED` 10개 테이블의 열·키·FK를 확인한다. 두 테이블이 여기에 들어 있다. |
| Silver의 가격 관측 | `legacy/silver/normalize.py:62-66`, `:193-201` | Silver `price_observations` 행에는 `raw_document_id`, `observed_at`, `amount`, `currency`, `condition_json`, `condition_fingerprint`, `offer_key`, `price_kind`, `numeric_status`가 있다. `offer_snapshots`의 업무 열(가격, 통화, 관측 시각, 원천 문서, 조건 JSON)은 모두 여기서 나온다. MySQL에만 있는 것은 대리키 `offer_id`와 게시 참조 `gold_snapshot_ref_json`뿐이며, 둘 다 `offer_key`와 Gold proof로 대신할 수 있다. Silver에는 선택되지 않은 판매처와 확인되지 않은 가격까지 있어 MySQL 이력보다 범위가 넓다. |
| Silver의 보존 성격 | `adapters/spark_batch.py:386-397`, `:579-602`, `adapters/batch_delta.py:237` | `normalized_history`는 키 기준 추가 전용 테이블이다. 다만 코드 주석은 이 테이블을 "정규화 캐시"로 부르고, 게시 뒤 `finalize()`로 추가를 미룬다. 추가에 실패하면 job은 열린 채 남는다. 그러나 캐시가 없는 다른 프로세스가 재시도하면 원문 커밋만 마치고 `COMPLETED`가 된다(`:597-602`). 이때 그 관측의 Silver 행은 같은 상품이 다음 배치에 다시 나올 때까지 비어 있다. Silver manifest에도 `normalized_history` proof가 없다(`:405-407`). 원문은 Mongo `pj3_products_raw`와 Delta `input_raw`에 남는다. |

## 3. 설계

### 3.1 게시 사본: 쓰지 않는다 (권고안 B)

두 가지 안을 비교했다.

- **A안: 완료 트랜잭션에서 지운다.**
  - 두 번째 트랜잭션이 `COMPLETED`로 바꾸면서 같은 트랜잭션에서 사본을 지운다.
  - 첫 트랜잭션은 `pipeline_publications`가 이미 `COMPLETED`이면 사본을 넣지 않도록 순서를 바꾼다.
  - 그래도 상품마다 큰 JSON을 한 번 쓰고 지우므로 쓰기량과 binlog는 그대로다.
- **B안 (권고): 사본을 쓰지 않는다.**
  - 첫 트랜잭션은 `pipeline_publications`의 `STAGED` 행과 `plan_hash` 확인만 한다.
  - 내용 충돌은 지금처럼 `PUBLICATION_PLAN_CONFLICT`가 막는다. 사본이 하던 충돌 검사와 같은 역할이다.
  - 상품마다 사본 JSON 쓰기 1회가 없어진다. 최대 100개를 묶어 읽던 사본 미리 읽기(`:195`)도 없어진다.

B안에서 바뀌는 곳은 다음과 같다.

1. `publish`(`:151-154`)와 `publish_many`(`:195`, `:203-208`)에서 사본을 읽고 쓰는 코드를 지운다.
2. 감사(`:471-473`)에서 사본 조건을 지우고 다음으로 대신한다.
   - `saved['plan_hash']==digest(delivery['product'])`를 확인한다. 이미 `receipt['product_hash']`와의 비교로 사실상 들어 있다.
   - Gold proof가 같은지 확인한다(`:476`). 이 검사는 그대로 둔다.
   - 대체된 과거 게시의 내용은 `batch-audit`가 Gold에서 delivery를 다시 만들어 대조한다(`batch.py:436-445`). 그래서 불변 근거가 MySQL 사본에서 고정 버전의 Gold Delta로 옮겨 간다.
3. `adapters/mysql.py`의 `USED`에서 `pipeline_publication_staging`을 뺀다. 테이블과 FK는 DB에 남겨도 사전 검사가 막지 않는다.
4. `architecture.md`의 실행 단위 7번과 "이후 게시로 대체된 과거 완료는 불변 staging/proof를 검사" 문장을 고친다.
5. 불변 근거가 Gold Delta로 옮겨 가므로, 감사 대상 Gold 버전의 파일과 로그를 보존해야 한다. 지금은 VACUUM을 실행하지 않아 문제가 없다. 앞으로 VACUUM이나 로그 보존 기간을 바꿀 때는 감사할 수 있는 기간을 먼저 정하고 그만큼 보존하는 조건을 붙인다.

`legacy/publication/schema.py:140-153`의 `dispositions()`가 출처 경로로 `pipeline_publication_staging.body_json...`을 적는 부분은 legacy 계약 기록이다. 직접 게시 경로(`adapters/`)는 이 함수를 부르지 않는다. 표기만 Gold Delta 경로로 바꾸거나 legacy 쪽 변경 범위로 남긴다.

### 3.2 가격 이력: MySQL에서 빼고 Silver만 기록으로 삼는다

1. **게시 코드**
   - `_offers`의 이력 루프(`:420-429`), 미리 읽기(`:227`), `offer_prices`·`price_snapshot_key`(`:100-109`)를 지운다.
   - `offers`(현재가) 쓰기와 동시각 충돌 검사(`:405-419`)는 그대로 둔다.
2. **게시 후 대조**
   - `sql_audit.service_rows`(`:32-37`)와 `service_rows_many`(`:60-73`, `:105-107`)에서 `offer_snapshots`를 지운다. 새 완료 증거에는 이 행이 들어가지 않는다.
   - `verify_service`(`:114-117`)는 퇴역 테이블 목록(`RETIRED={'offer_snapshots'}`)에 속한 기록을 건너뛰게 한다. 기존 완료 증거에는 `offer_snapshots` 기록이 있으므로, 이 처리가 없으면 행을 지운 뒤 감사가 실패한다(2장 표).
3. **스키마**
   - `USED`에서 `offer_snapshots`를 뺀다. §3.1과 합치면 사전 검사 대상은 10개에서 8개 테이블이 된다.
   - `TABLES` 정의는 legacy 계약과 v1 참조 때문에 남긴다. 사전 검사 결과의 `contract_hash`(`mysql.py:289`)는 `USED` 기준이라 자동으로 바뀐다. 이 값을 보관해 대조하는 곳은 없다.
4. **Silver의 보존 보장 (필수 변경)**: Silver가 유일한 보관 위치가 되므로, 캐시처럼 늦게 채워져도 되는 상태를 없앤다.
   - **보존 완료 기록을 따로 만든다.**
     - Silver manifest는 Gold와 함께 이미 확정되어 저장된다(`spark_batch.py:419`). 같은 키로 다른 내용을 다시 쓰면 불변 기록 충돌이 난다(`batch_store.py:138`). 그래서 manifest에 덧붙이지 않는다.
     - 대신 job마다 불변 기록 `stage[job,'silver_retention']`을 새로 둔다.
     - 이 기록에는 그 job의 Gold가 기댄 정규화 identity 전부와 각 `record_hash`를 담는다. 새로 추가한 것과 재사용한 것(`:331`)을 모두 포함한다. 많으면 identity 목록의 해시와 행 수만 담고 목록은 청크로 저장한다.
     - 형식 버전 필드(`retention_contract=1`)를 함께 둔다.
   - **완료 조건에 추가한다.**
     - job을 `COMPLETED`로 만들기 전에, 위 identity가 모두 `normalized_history`에 같은 해시로 있는지 키 조회로 확인한다.
     - 확인한 결과를 기록으로 남긴다. 단순히 키 수가 맞는지만 보지 않는다.
   - **복구 경로를 넓힌다.**
     - 확인에 실패하면 process writer가 정규화를 다시 계산해 채운다.
     - 다시 계산할 범위는 그 job의 `input_pin`(앞선 Bronze job 목록과 철회 목록)과 당시 정규화 정책 전체다. 정책이 바뀌면 이전 job의 관측까지 다시 정규화하기(`spark_batch.py:351`) 때문에, 현재 job 원문만으로는 부족하다.
     - 지금 재시도 경로는 원문만 마친다(`complete_raw()`, `batch.py:242`). 쓰기 권한이 없는 게시 전용 프로세스는 `RAW_COMMIT_PENDING`으로 멈춘다(`spark_batch.py:525`). 정규화 복구도 같은 방식을 따르게 한다. 게시 전용 프로세스는 멈추고, process writer가 원문과 Silver 보존을 함께 마무리한다.
   - **감사에 넣는다.** `batch-audit`가 보존 완료 기록과 `normalized_history`를 대조한다.
     - `retention_contract`가 없는 job은 전환 이전 job 목록(전환 시점의 완료 job 키 집합을 한 번 고정해 둔다)에 있을 때만 구형으로 통과시킨다.
     - 신형인데 기록이 없으면 실패한다.
   - **주석을 고친다.** `normalized_history`를 캐시라고 적은 주석(`spark_batch.py:389-393`)을 "가격 이력을 포함한 Silver 보관 테이블"로 고친다.
   - **복원 범위를 구분한다.** 복원은 원문에서 정규화를 다시 계산하는 것이고, 현재값을 다시 만드는 `batch-repair`와는 다르다. 철회한 관측은 정규화 전에 빠지는데(`spark_product.py:264`), 철회 증거를 이력에서 빼는 것은 의도한 업무 규칙이다. 이미 저장된 Silver 행은 철회해도 지우지 않는다.
   - 보관 기간 정리(`retention_purge`)는 격리 원문만 대상으로 하므로 정상 이력은 건드리지 않는다. 이 점을 유지한다.
   - Delta VACUUM은 현재 실행하지 않는다. 앞으로 도입하더라도 최신 버전의 행은 남으므로 이력이 사라지지 않는다.
5. **보강할 필드**: 없다.
   - `offer_snapshots` 열 가운데 `purchase_url=NULL`, `availability='UNKNOWN'`은 고정값이라 옮길 내용이 없다.
   - 판매처 대리키는 `offer_key`로 대신한다.
   - 가격 이력을 다시 서비스에 노출할 일이 생기면 Silver를 읽는 별도 투영으로 만든다.

### 3.3 기존 행 정리 순서

10-26에 측정용 DB 2.7GB를 DELETE 한 번으로 지우다 실패한 일이 있다. ROW 형식 binlog 캐시가 MySQL01 tmpdir(1.7GB tmpfs)를 넘었다. 그래서 행 단위 DELETE 대신 **TRUNCATE**를 쓴다.

- TRUNCATE는 binlog에 문장 하나로 기록된다. 그래서 binlog 양이 행 수에 비례해 늘지 않는다.
- 테이블이 자기 tablespace 파일을 갖고 있으면 디스크 공간을 바로 돌려준다. 전역 설정 `@@innodb_file_per_table`만으로는 기존 테이블이 어디에 있는지 알 수 없다. 실행 전에 `information_schema.INNODB_TABLES`에서 두 테이블의 tablespace를 확인한다.
- B안은 사본 전체가 필요 없어지므로 진행 중 행만 골라 지울 이유가 없다.

순서는 다음과 같다.

1. **새 코드를 배포하고 측정용 DB에서 확인한다.**
   - 측정용 DB(`pj3_products_validation`)에서 두 테이블을 TRUNCATE한다.
   - 1000건 적재(`start publish`)를 돌리고 감사를 실행해 `AUDIT_OK`를 확인한다.
   - 이 단계는 새 게시만 검증한다. 기존 완료 증거가 바뀐 규칙에서 통과하는지는 2~3단계에서 따로 확인한다.
2. **모든 게시 writer를 막는다.**
   - `pj3-publish.service`와 timer를 멈춘다.
   - 진행 중 load, 수동 CLI, `batch-serve`가 없는지 확인한다.
   - 서비스 DB에 쓸 수 있는 모든 호스트의 release가 새 코드인지 확인한다. 옛 코드는 재실행할 때 사본을 다시 만들고, 지운 가격 이력 때문에 감사가 실패하기 때문이다.
   - 이 차단은 8단계가 끝날 때까지 유지한다.
3. **옛 코드로 감사하고 결과를 보관한다.**
   - 정리하기 전에 옛 코드 기준으로 서비스 DB 전체를 감사한다(`batch-audit`, 10-30 기준 33/33).
   - 그 결과를 운영 기록에 남긴다. 이후 감사는 퇴역한 두 테이블을 대상에서 뺀다고 기록에 밝힌다.
4. **점검한다.**
   - 두 테이블의 크기와 행 수, tablespace를 확인한다.
   - 실제 DB에서 두 테이블을 참조하는 다른 FK가 있는지 확인한다.
   - 실행 계정에 TRUNCATE에 필요한 DROP 권한이 있는지 확인한다. 권한이 없으면 10-24 때처럼 root로 잠시 부여하고 회수한다.
   - 오래 열린 트랜잭션이 없는지 확인한다.
   - `/var/backups`의 여유 공간을 확인한다.
   - 복제 상태(오류, 지연)와 MySQL02의 여유 공간을 확인한다.
5. **백업하고 복원되는지 확인한다.**
   - `offer_snapshots`와 `offers`의 `id`·`offer_key` 대응을 함께 `mysqldump --single-transaction`으로 받아 gzip으로 저장한다. dump하는 동안 DDL은 하지 않는다.
   - `pipeline_publication_staging`은 Gold Delta에서 다시 만들 수 있다. 공간이 허락하면 같은 방식으로 받고, 모자라면 plan ID와 `body_hash` 목록만 남긴다.
   - gzip 무결성(`gzip -t`)을 확인하고, 측정용 DB나 임시 스키마에 복원해 행 수가 맞는지 본다.
6. **Silver와 전체를 대조한다.**
   - `offer_snapshots` 전체 행을 키 `(offer_key, raw_document_id, amount, currency, observed_at, condition_json)`로 바꾼다.
   - Spark 한 번으로 Silver `price_observations`와 anti-join해 Silver에 없는 행을 찾는다.
   - 없는 행이 하나라도 나오면 멈추고 원인을 본다. 10-30 초기화 뒤에 재적재한 행은 `finite-v3` Silver에서 나왔으므로 모두 있어야 한다. 다만 §3.2-4의 미뤄진 정규화 추가가 유실된 job은 예외일 수 있다. 그런 job은 먼저 원문에서 정규화를 다시 계산해 채운다.
7. **TRUNCATE한다.** MySQL01에서 `TRUNCATE offer_snapshots`, `TRUNCATE pipeline_publication_staging`을 차례로 실행한다.
   - 각 문장은 따로 즉시 커밋된다. 그래서 두 번째에서 실패하면 첫 번째만 적용된 상태에서 원인을 해결하고 두 번째만 다시 실행한다.
   - 테이블은 DROP하지 않는다. v1 코드와 reset 스크립트(`reset_measurement.sh`, `reset_mysql.sh`)가 테이블 이름을 참조하기 때문이다.
8. **복제와 감사를 확인한다.**
   - 두 TRUNCATE의 GTID를 기록하고, MySQL02가 그 GTID까지 적용했는지와 실제 행 수가 0인지 확인한다.
   - MySQL03은 10-24부터 복제가 멈춰 있었다. 서버가 복구된 뒤 상태를 다시 판정하고, 필요하면 다시 시드하고 복제를 설정한 뒤 따라잡았는지 확인한다.
   - 새 코드로 `batch-audit`를 한 번 돌려 퇴역 테이블을 건너뛰는 처리가 동작하는지 본다. 그 뒤 게시 차단을 푼다.
9. **롤백 조건을 지킨다.** 정리 뒤에 옛 코드로 되돌리려면 데이터도 5단계 백업에서 복원해야 한다. 코드만 되돌리면 감사가 실패한다.

## 4. 적용 시점: c4f2de7c 전체 적재(66,822개)와의 관계

| 안 | 장점 | 단점 |
|---|---|---|
| 적재 전에 적용 | 상품마다 사본 JSON 1벌, 가격 이력 행, 그만큼의 binlog와 쓰기 왕복이 없어진다. 적재 중 MySQL 디스크 최대치가 낮아지고 게시도 빨라진다. 적재 뒤 TRUNCATE할 양도 줄어든다. | 구현, 단위 테스트, 리뷰, 릴리스 교체를 적재 재시작 전에 끝내야 한다. 적재 경로가 바뀌므로 측정용 DB 확인을 한 번 더 해야 한다. |
| `bf76cfa8` 그대로 적재 후 정리 | 지금 준비된 상태로 바로 재개할 수 있다. | 적재하는 동안 사본과 이력이 66,822개만큼 쌓인다. ROW binlog가 1일 동안 남아 MySQL VM 디스크 최대치가 커진다. 정리는 나중에 TRUNCATE 한 번이라 싸다. |

**권고**: 지금 Master가 내려가 적재가 멈춰 있으니, 그동안 구현을 끝낼 수 있으면 적재 전에 적용한다.

- 변경은 둘로 나뉜다.
  - 게시 계층: `publication.py`, `sql_audit.py`, `USED`
  - Silver 보존 보장: `spark_batch.py`·`application/batch.py`의 보존 완료 기록, 완료 조건, 복구 경로, 감사
  - 둘 다 단위 테스트로 닫힌다.
- 시간이 모자라면 나눠서 적용한다.
  - 사본 미저장(§3.1)은 Silver와 무관하므로 먼저 넣는다.
  - 가격 이력 제거(§3.2)는 Silver 보존 보장이 들어간 뒤에만 넣는다. 그 전까지는 MySQL에 계속 쓴다.
- Master가 먼저 살아나면 적재를 미루지 않는다. `bf76cfa8`로 적재하고 이후에 정리한다.
- 어느 쪽이든 적재 전에 MySQL01~03의 여유 디스크를 확인한다.

## 5. 테스트 계획

AGENTS.md의 계층별 단위 테스트 방침을 따른다. MySQL은 가짜 DB로 대신하고 Spark·Delta·Mongo는 띄우지 않는다. 대상은 `tests/test_publication_direct.py`와 `tests/test_adapters.py`의 해당 메서드다.

- 단건 게시와 묶음 게시에서 `pipeline_publication_staging`과 `offer_snapshots`에 쓰지도 읽지도 않는다.
- 같은 작업을 다시 실행하면(완료 상태) 영수증이 같고 감사를 통과한다. 사본 없이 통과해야 한다.
- 같은 plan ID에 다른 내용이 오면 여전히 `PUBLICATION_PLAN_CONFLICT`다.
- 기존 완료 증거에 `offer_snapshots` 기록이 있고 그 행이 없어도 `verify_service`가 통과한다. 그 밖의 테이블 행이 바뀌면 지금처럼 `SQL_SERVICE_READBACK_CHANGED`다.
- 사전 검사가 두 테이블 없이도 통과한다. 테이블이 남아 있어도 통과한다.
- 결과 동등성:
  - 같은 입력으로 게시했을 때 `products`, `offers`, `assets`, `product_images`, `product_link_observations`, `pipeline_product_versions`의 대조 해시가 변경 전과 같아야 한다.
  - 기존 테스트의 기대 `service_rows`에서 `offer_snapshots` 기록만 빠져야 한다.
- 장애 경로는 단건 `publish`와 묶음 `publish_many` 각각에 대해 확인한다.
  - 첫 커밋 직후 중단된 뒤 재실행
  - 서비스 커밋은 성공했는데 응답이 유실된 뒤 재실행
  - `MYSQL_CONCURRENT_INSERT` 재시도
  - `LAST_GOOD_RETAINED`(이전 입력)
  - 일부 철회와 전체 철회
  - 단건 경로에는 묶음 경로의 철회와 stale 처리가 없다(`publication.py:163-167`, `:243-251`). 이 차이는 기존 범위 그대로 두고, 테스트에 지원 범위를 밝힌다.
- Silver 보존(§3.2-4)을 가짜 Delta로 확인한다.
  - 미룬 정규화 추가가 실패하면, 캐시가 없는 별도 process writer가 `input_pin` 범위를 다시 정규화해 채운 뒤에 완료한다.
  - 정책이 바뀐 이전 job의 관측도 이 범위에 들어간다.
  - 게시 전용 프로세스는 멈춘다.
  - 같은 버킷의 다른 행으로 수만 맞는 경우와 재사용 identity가 빠진 경우는 실패해야 한다.
  - 감사에서 신형 기록이 없으면 실패하고, 전환 이전 목록에 있는 구형만 통과한다.
- 원문 대조는 서버 측정이 맡는다. 측정용 DB에서 1000건 적재와 `AUDIT_OK`를 확인한다.

## 6. 남은 쟁점

- **`pipeline_publications.gold_versions_json` 크기**
  - 게시마다 Gold proof와 서비스 행 해시 목록이 들어간다.
  - 가격 이력 기록이 빠지면 줄어들지만, 대체된 과거 게시 행은 계속 쌓인다.
  - 추천기가 `COMPLETED` 존재 여부와 plan ID를 읽으므로(`interior_recommender/catalog/server.py:142`, `:195`) 행은 남긴다. 오래된 행의 JSON을 줄일지는 테이블 크기를 측정한 뒤 정한다.
- **`product_link_observations`의 이전 평가**
  - Gold 평가(`gold_evaluation_key`)마다 행이 쌓인다.
  - 추천기가 `evidence_json`을 읽으므로(`server.py:281`), 최신 평가만 남길지는 추천기 조회 조건을 확인한 뒤 따로 정한다.
- **같은 내용, 다른 Gold proof 재게시 (기존 결함 후보, 이번 범위 밖)**
  - plan ID는 상품 키와 내용 해시로만 정해진다(`application/batch.py:291-295`). delivery의 Gold proof는 배치마다 다르다.
  - 그래서 같은 내용이 다른 배치에서 다시 오면 기존 `COMPLETED` plan을 재사용한다. 이때 감사의 proof 비교(`publication.py:476`)에서 실패할 수 있다.
  - 이번 설계와는 무관하게 지금 코드에도 있는 문제다. 재게시 테스트로 먼저 재현한 뒤 따로 정한다.
- **Silver 보존 변경의 비용**
  - §3.2-4의 재시도 경로 재정규화는 드문 장애 경로에서만 돈다. 그래서 평소 처리 시간에는 영향이 없다.
  - 평소 경로에는 보존 확인 키 조회가 하나 늘어난다. 측정해서 비용을 기록한다.
  - 기존 완료 job은 전환 이전 목록으로 구분한다(§3.2-4).
- **실제 크기**: 두 테이블이 서비스 DB에서 차지하는 실제 크기는 서버가 복구되면 측정해 이 문서에 덧붙인다.

## 7. 구현 (2026-11-03)

세 단계로 나눠 구현했다. 단계마다 따로 배포할 수 있다.

| 단계 | 바뀐 곳 | 배포 조건 |
|---|---|---|
| A. 게시 사본 미저장 (§3.1) | `adapters/publication.py`(사본 쓰기·미리 읽기·감사 조건 제거, 감사는 `plan_hash`와 Gold proof 대조), `adapters/mysql.py`(`USED`에서 제외) | 단독 배포 가능 |
| B. Silver 보존 확인 (§3.2-4) | `adapters/spark_product.py`, `adapters/spark_batch.py`, `adapters/batch_delta.py`, `application/batch.py` | 단독 배포 가능. 배포할 때 `GOLD_COMMITTED` job이 없어야 한다(아래 4) |
| C. 가격 이력 제거 (§3.2-1~3) | `adapters/publication.py`(`offer_snapshots` 쓰기·미리 읽기 제거), `adapters/sql_audit.py`(대조 목록에서 제외, `RETIRED` 건너뛰기), `adapters/mysql.py`(`USED`에서 제외) | B와 함께 또는 B 뒤에만 |

설계와 달라진 점은 다음과 같다.

1. **보존 목록은 Delta 단계 스냅샷이다.** 저장소 기록을 청크로 나누는 대신, Gold를 쓸 때 함께 `runs/<job>/silver_retention`(행: 정규화 identity, 상품 키, record hash)을 쓴다. 그 proof는 Gold 단계 기록의 `silver.retention`(`retention_contract=1`, 행 수, proof)에 들어간다. Gold 기록과 같은 시점에 확정되므로 불변 기록을 덧붙이지 않는다. 확인 기록 `stage[job,'silver_retention']`은 이 proof와 행 수, 확인 방식을 담는다.
2. **목록의 범위는 Gold가 실제로 기댄 행이다.** 상품 패스가 Gold 계산에 고른 정규화 행(원천 문서마다 최신 이미지 revision의 `VALID` 행)이며, 새로 만든 행과 재사용한 행을 모두 포함한다. 상품 패스의 `silver` 행이 그 행의 record hash를 함께 내보내도록 바꿨다(이전에는 빈 값). 품질 보류 행과 대체된 revision 행은 Gold와 가격 이력 어느 쪽에도 쓰이지 않아 넣지 않았다.
3. **같은 프로세스가 행을 직접 추가한 job은 조회하지 않는다.** 게시 뒤 미룬 추가가 성공했거나 상품 패스와 함께 추가했으면 `IN_PROCESS`로 기록한다. 재사용 행은 그 패스가 표에서 읽은 행이므로 이미 저장돼 있다. 다른 프로세스가 마무리하면 보존 목록 버킷의 키 두 열(`row_key`, `record_hash`)만 읽어 대조한다(`KEY_LOOKUP`). 평소 경로의 추가 비용은 보존 목록 스냅샷 쓰기 한 번(Gold 커밋과 동시에 실행)뿐이다. `batch-audit`는 언제나 키 조회로 대조한다.
4. **전환 이전 job은 Gold 기록 형식으로 구분한다.** 별도의 전환 이전 job 목록을 두지 않았다. Gold 단계 기록은 봉인된 불변 기록이고 새 코드는 언제나 `silver.retention`을 쓰므로, 이 필드가 없는 Gold는 이전 코드가 쓴 것이다. 그래서 이전 코드로 Gold까지 만들고 새 코드로 마무리하는 job은 확인 없이 닫힌다. B를 배포할 때 `GOLD_COMMITTED`·`PUBLISHING` job이 없게 하거나, 있으면 그 job의 정규화 행이 있는지 따로 확인한다.
5. **복구 경로.** 빠진 행이 있으면 writer가 해당 상품만 job의 `input_pin`(앞선 Bronze job과 철회 목록)과 현재 정책(runner가 job의 정책과 같은지 이미 확인)으로 상품 패스를 다시 돌려 정규화 행을 채운다. 원문은 이 job의 파티션을 먼저 읽고, 패스가 부족하다고 알린 원문만 그 job 파티션에서 더 읽는다. 추가는 저장 키 대조를 거친다. 복구는 정규화 행을 추가하므로 처리 writer만, 처리 lock 아래에서 한다. 게시 lock 아래에서 도는 `finalize()`가 그 자리에서 추가하면, 같은 상품을 처리하는 다른 job의 추가(저장 키 대조를 건너뛰는 absent 추가)와 겹쳐 같은 identity가 두 번 저장될 수 있기 때문이다(Codex 검토 지적). 그래서 `finalize()`는 확인만 하고 빠지면 `SILVER_RETENTION_PENDING`으로 멈춘다. job은 `RECOVERY_REQUIRED`가 되고, `batch-recover` 뒤 `batch-work`(`all`·`process`)가 처리 lock 아래 `complete_retention`으로 이 프로세스의 미룬 추가를 먼저 마치고, 원문을 채운 뒤 복구한다. 쓰기 권한이 없는 프로세스는 거기서도 멈춘다.
6. **Python 단일 프로세스 경로(`LocalBatchProcessor`)는 바꾸지 않았다.** 이 경로는 정규화 결과를 Gold보다 먼저 원장에 저장하므로 미룬 추가가 없다. 보존 목록도 없어 확인 대상이 아니다.
7. **legacy 계약 기록(`legacy/publication/schema.py`의 `TABLES`·`dispositions()`)은 그대로 두었다.** 직접 게시 경로는 이 정의를 쓰지 않는다.

테스트는 다음과 같다.

- A: `test_publication_direct.DirectSQLTests.test_publication_stores_no_body_copy_and_a_rerun_audits_without_one`(사본 없음, 재실행 영수증 동일, 같은 plan ID 다른 내용 거부, `plan_hash` 변조 감사 실패), `test_batch_redesign`의 MySQL 묶음 경로 2개(사본 없이 감사 통과), `test_adapters`(사전 검사 대상에서 제외).
- B: `test_spark_finalize_unit.RetentionTests`·`RunnerRetentionAuditTests`(가짜 저장소·Delta: 같은 프로세스 확인, 다른 프로세스 조회, `finalize()`는 추가하지 않고 writer가 복구, writer가 자기 미룬 추가를 먼저 실행, 게시 전용 중단, 복구 뒤에도 빠짐, 미룬 추가 실패 후 writer 복구, 계약 이전 Gold, 수리 job, 감사 조건), `test_spark_pipeline`(로컬 Spark와 메모리 Delta: 미룬 추가 유실 → 복구 뒤 완료·감사 통과, 보존 행 삭제 시 감사 실패, 같은 프로세스 확인).
- C: `test_publication_direct`의 판매처 현재가만 쓰고 가격 이력 행이 없는지, 이전 완료 증거의 `offer_snapshots` 기록 건너뛰기와 다른 행 변조 검출, `test_adapters`.
- 실제 Delta에서의 `retention_missing`(버킷 필터와 두 열 대조)은 `test_spark_delta`(delta-spark 필요)에서 확인하지 못했다. 서버 측정에서 1000건 적재 뒤 `batch-audit`로 확인한다.
