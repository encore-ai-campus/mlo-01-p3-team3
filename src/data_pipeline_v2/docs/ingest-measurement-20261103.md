# 원천 적재 계측과 개선 2026-11-03: 작업자 동시 처리·원천 확인 묶음·스냅샷 하드링크

수집기 실행 결과를 Master 원천 저장소(`pj3_products_raw`, Garage `images/sha256/…`)에 넣는 단계(`ingest`)의 속도 문제와 개선 기록이다. 이 단계는 v1 적재 모듈을 v2로 복사한 [`pipeline_v2/legacy`](../pipeline_v2/legacy/README.md)를 쓰며, [성능 개선 이력](performance-history.md)의 v2 유한 배치 개선(10/23~26)에서 측정·최적화 대상이 아니었다. 그 측정은 상품이 이미 원천 저장소에 들어 있는 상태에서 시작했다([10/25~26 기록](server-measurement-20261025.md)의 환경 절).

## 배경

- 수집 실행 `c4f2de7c-b82c-4b5a-afc6-80e077df658a`가 completed로 끝났다. 상품 66,822개, 상세 실패 0, 고유 사진 117,318개(4.48GB). 사라진 카테고리 1개(15343352)는 `run_report.removed_categories`에 기록됐다.
- 2026-11-03 05:55 KST(11-02 20:55Z) nifi-01에서 `ingest-handoff`를 수동 실행했다. 스냅샷 봉인(8.0GB)과 Master 전송 뒤 06:16 KST에 Master `ingest`가 시작됐다.
- 처리 속도는 분당 약 120상품(1000건 약 500초)이었다. 이 속도면 6.7만 건에 9시간이 넘고, handoff의 원격 대기 제한(`timeout_seconds` 21600, 6시간)에 먼저 걸린다.
- 원천 5,158개(사진 객체 7,122개, 실패 0)를 넣은 시점에 사용자 지시로 Master `ingest`를 SIGTERM으로 멈췄다. handoff는 `REMOTE_RESULT_MISSING`(시도 1회, 재시도 가능)으로 기록됐다. 적재는 멱등이라 이어서 재개할 수 있다.

## 원인

**서버 근거(읽기 전용).**
- 등록 기록 5,159건이 2,591초에 걸쳐 생겼다. 상품당 평균 0.50초, 중앙값 0.38초, p90 1.09초.
- Master에서 Mongo·Garage까지 ping 1.5~2.7ms. Master는 2코어이고 부하 평균 0.1이었다.
- 즉 CPU나 대역폭(사진 4.48GB는 VM 링크 ~10MB/s로 약 8분)이 아니라 차례로 기다리는 왕복이 병목이었다.

**상품 1건의 왕복(약 34회, 순차).** Mongo 쓰기는 모두 `w=majority, j=True`다.

| 단계 | 왕복 |
|---|---:|
| 등록 | 4 |
| lease 획득·재확인, 외부 단계 전마다 갱신 | 약 7 |
| 단계별 시도 기록 insert | 6 |
| 사진 1장당 상태 읽기·갱신, Garage GET(404)·PUT·전체 다시 읽기 | 약 5 × 평균 2장 |
| 원천 문서 find·insert·find | 3 |
| 단계 표시·lease 반납 | 3 |

여기에 등록 파일과 실행 보고 파일을 상품마다 쓰고 fsync했다.

## 바꾼 내용

### 작업자 동시 처리 (develop `73f4438`)

- `legacy/runner.py`: 관측을 스레드 풀(`workers`, 기본 8)로 동시에 처리한다. 관측마다 자기 lease로 격리되는 구조는 그대로다.
  - 관측별 집계·오류·진행 줄을 따로 모아 스냅샷 순서로 합친다. 보고와 진행 출력은 직렬 실행과 같다.
  - 같은 사진 키는 한 번에 하나만 처리한다. 두 상품이 같은 사진을 쓰면 뒤 상품은 이미 저장된 객체로 보고, `objects_written`이 직렬 실행과 같다.
  - 동시에 띄우는 관측은 작업자 수의 2배까지다.
  - 실행 보고 저장은 상품마다가 아니라 1초에 한 번이다. 보고는 진행 증거일 뿐이고 복구는 원장을 읽는다.
- `interfaces/ingest_cli.py`: `ingest`·`ingest-rehearse`에 `--workers`(기본 8). Master `pj3-ingest-run`은 옵션을 넘기지 않으므로 운영 스크립트 변경 없이 8이 적용된다.
- `legacy/mongo.py`: wire 압축(zstd, 없으면 zlib). v2 배치 원장과 같은 선택이며 저장 문서는 바뀌지 않는다.
- `legacy/objects.py`: S3 연결 풀 32(botocore 기본 10).
- `legacy/local.py`(리허설 파일 어댑터): Windows 스레드 경로 경합을 막도록 원장 폴더를 미리 만들고 객체 저장을 직렬화.
- 바꾸지 않은 것: lease fencing, majority·journal 쓰기, 객체 sha256 전체 확인, 원장 지문, `loaded` 판정. 이미 넣은 5,158개는 기존 재개 경로(등록 기록, `raw_confirmed` 재사용)로 다시 쓴다.

**로컬 재현.** 원장·객체 저장소를 왕복 14ms로 흉내 낸 가짜와 실제 감사 파일로 160상품을 돌렸다. CPU는 상품당 약 4~6ms였다.

| 작업자 | 분당 상품 |
|---:|---:|
| 1 | 82 |
| 4 | 320 |
| 8 | 639 |
| 16 | 1,216 |

16작업자는 VM 링크(상품당 wire 약 320KB)와 Python 스레드 잠금에 가까워져 기본값을 8로 뒀다. 서버 추정은 분당 약 500~900상품이다(Mongo 동시 쓰기 지연이 가장 큰 불확실성).

### 원천 확인 묶음과 게시 겹치기 (develop `73f4438`, 상위 `72f7202`, `pj3-ops-private/publish`)

원천 적재가 끝나야 게시가 시작되던 구조를 바꿔, 적재가 도는 동안 원천이 확인된 관측부터 게시한다.

- **기록(ingest).** `<state>/confirmed/<snapshot_id>/<seq 6자리>.json`과 `.keys.json`. keys는 정렬된 `[source_product_id, observation_key]` 목록이고, 표지에 seq·키 개수·`keys_sha256`·target·run id·`created_at`을 둔다.
  - 키 파일을 먼저, 표지를 마지막에 원자적으로 쓴다. 표지가 있으면 완성된 묶음이다.
  - 기본 1000개마다 쓰고, 실패·중단으로 끝나도 남은 키를 마지막 묶음으로 쓴다.
  - 원천이 확인됐고 오류·객체 충돌·실패가 없는 관측만 넣는다. 그런 관측은 `loaded`를 막으므로 먼저 게시하지 않고, 해결한 뒤의 실행에서 묶음에 들어간다.
  - 한 키는 여러 실행을 거쳐도 한 묶음에만 들어간다. 잠금(`confirmed.lock`) 아래에서 새로 생긴 묶음을 다시 읽고 번호를 정한다.
  - `loaded` 기록도 같은 `confirmed.lock` 아래 쓴다. 그 뒤로는 묶음이 생기지 않는다. `loaded` 판정과 실행 폴더 정리(prune)는 지금처럼 스냅샷 전체 기준이다.
  - 작업자 수와 묶음 크기: `<state>/ingest-options.json`의 `{"workers": n, "confirmed_batch": n}` 또는 `--workers`·`--confirmed-batch`(옵션 > 파일 > 기본 8·1000).
- **게시(드라이버).** `V2_LOAD_PART=<seq>`는 묶음 하나, `final`은 적재 완료 뒤 "적재된 키 − 모든 묶음 키"를 게시한다. `final`은 모든 묶음이 같은 `keys_sha256`로 게시 완료(무효화 안 됨)된 뒤에만 계획한다(`CONFIRMED_PARTS_UNPUBLISHED`).
- **게시 실행기(`pj3-publish-tick`).** ingest가 돌아도 쉬지 않는다(기존 `INGEST_RUNNING` 대기 제거). 스냅샷은 게시할 수 있게 된 시각(첫 묶음 `created_at`, 묶음 없는 스냅샷은 `finished_at`, UTC 비교) 순, 스냅샷 안에서는 묶음 seq 순으로 `snap-<id 앞 24자>-c<seq>`, 마지막에 남은 키가 있으면 `snap-<id 앞 24자>-final`. 묶음 없는 예전 스냅샷은 `snap-<id 앞 32자>` 하나다. `run --follow`는 ingest가 도는 동안 60초마다 새 묶음을 보고, ingest가 끝난 뒤 할 일이 없으면 끝난다(드라이버 바쁨·차단·3시간 시작 창에서도 끝남). systemd service의 ExecStart가 이 모드다.
- **같은 관측을 두 번 게시해도 결과가 같다는 근거(설계, 실측 안 함).** 스냅샷 모드 확인은 게시 수 증가 0~전달 수를 허용하고, 본문이 같은 게시는 기존 영수증을 유지하며, Gold는 전체 이력으로 다시 계산한다.

### 스냅샷 하드링크 (develop `0cb0cbd`, `a81b660`)

nifi-01 디스크(여유 9.7GB)에서 c4f2de7c 스냅샷 약 8GB(입력 사본 2.2 + 사진 4.48 + 봉인 행 약 1.5)가 빠듯했다.

- 사진: 읽어 검증한 inode(장치·inode·크기·mtime)와 같은 링크만 받고 Linux에서 fsync한 뒤 제자리에 둔다. 링크 실패나 파일 교체 시 검증한 바이트를 쓴다. 봉인 직전 사진 해시가 키와 다르면 `IMAGE_CHANGED_DURING_PREPARE`.
- 실행 입력 5개(`product_raw.jsonl`, `products.jsonl`, `run_report.json`, `gallery_report.json`, 사진 목록 jsonl): 링크하고 기존 해시 비교를 그대로 거친다. 해시와 링크 사이에 교체된 입력은 `INPUT_CHANGED_DURING_COPY`. 덧붙이기 파일(`checkpoint_events.jsonl` 등)은 대상이 아니다.
- 전제: 수집기는 이 파일들을 tmp에 쓴 뒤 replace(새 inode)하고 제자리 수정하지 않으며, prune은 unlink만 한다(크롤러 세션 확인, 설계 상위 `crawler-optimization/run-storage.md` 안 3). v2도 봉인한 파일의 바이트·모드를 제자리에서 바꾸지 않는다. 전송 rsync에 `-H`가 없어 Master에는 링크 1개짜리 일반 파일로 도착한다.
- snapshot id와 봉인 내용은 복사 때와 같다. 예상 효과: nifi-01 스냅샷 약 8GB → 약 1.5GB(봉인 행). 실측: {측정 중}

## 검토와 시험

- 단위 시험(가짜 이웃): 작업자 1 대 4의 원장 행·원천 문서·객체·등록 기록·보고·진행 줄 동일, 같은 객체 키 비중첩, 실패 뒤 재실행 동일 상태, 묶음 기록(한 키 한 묶음, 재개, 동시 기록자, loaded 뒤 묶음 없음, 객체 충돌 관측 제외), 드라이버 묶음·final 계획과 거부, 게시 실행기 순서·final 차분·차단, 하드링크(링크·대체 복사·교체 경합·삭제 독립).
- Codex 지적과 반영:
  - 같은 상태 폴더 동시 기록 시 묶음 번호 겹침 → 잠금 아래 재확인.
  - 잠금 즉시 실패 → 최대 60초 대기.
  - 오류·객체 충돌 관측이 묶음에 들어감 → 깨끗한 관측만.
  - loaded와 묶음 기록의 잠금이 달라 loaded 뒤 묶음이 생길 수 있음 → 같은 잠금.
  - final이 묶음 게시 완료를 확인하지 않음 → `CONFIRMED_PARTS_UNPUBLISHED`.
  - 앞 스냅샷의 남은 묶음을 뒤 스냅샷이 앞지름 → 첫 묶음 시각 순, 시각은 UTC 시점 비교(`TIME_INVALID`).
  - final 생략 전 묶음 키 겹침·범위 밖 키 → `QUEUE_BROKEN`.
  - 반영하지 않음: 묶음 소비자가 저장소에 없다(다른 저장소에 구현), 빈 final(실행기가 호출하지 않음), 다른 target 묶음(상태 폴더가 `mode.json`으로 target 지문에 묶여 먼저 거부).

## 서버 반영과 재개 (2026-11-03)

- 릴리스 `bf76cfa8…`(develop `73f4438`, 커밋 안 된 변경 없이 깨끗한 사본에서 빌드)를 Master와 nifi-01에 설치. 드라이버(상위 `72f7202`)와 `pj3-publish-tick`·service 설치(timer는 disabled).
- 재봉인 스냅샷이 Master로 다시 전송되므로, Master 여유 5.7GB를 확보하려고 지난 `accepted/<snapshot_id>`(8GB)를 지웠다. 적재 진행 상태는 원장에 있어 영향이 없다.
- 08:10 KST(11-02 23:10Z) handoff 재시작. Master `ingest`가 시작되면 `pj3-publish.service`(`run --follow`)를 띄워 묶음부터 서비스 DB에 게시한다.

| 항목 | 결과 |
|---|---|
| nifi-01 재봉인 스냅샷 크기 | {측정 중} |
| 원천 적재 분당 상품 수(개선 전 약 120) | {측정 중} |
| 원천 적재 완료 시각·`loaded` | {측정 중} |
| 묶음 수·게시 load 수 | {측정 중} |
| 게시 완료 시각, 서비스 DB 상품 수 | {측정 중} |
| 적재·게시 겹침의 상호 지연 | {측정 중} |

## 남은 쟁점

- 강제 종료 뒤 처리 중이던 관측(최대 8개)의 lease가 120초 남는다. 2분 안에 재시작하면 `LEASE_BUSY`로 partial이 되고, 다음 재시도에서 풀린다.
- 적재와 게시가 같은 Mongo와 VM 링크를 쓴다. 서로 느려지면 `ingest-options.json`으로 작업자 수를 낮춘다.
- 한 상품의 관측이 여러 묶음에 나뉘고 스냅샷 간 게시 순서가 바뀐다. Gold가 전체 이력으로 계산해 결과가 같다고 보지만 실측하지 않았다.
