# MySQL·Garage·Delta 추천 연결

## 파이프라인 완료 전 로컬 시연

MVP 구현 당시 데이터 파이프라인 구축과 서비스 연동 준비가 완료되지 않아 실제 파이프라인과 연동하지 못했다. #34 시연은 `src/local_demo/`에 분리하고 기존 dev의 `src/demo_sketchon/` 및 MySQL·Garage·Delta 연결 코드는 보존한다. [분리 배경·현재 실행](local-demo.md)을 따른다.

`feature/#34`의 `catalog.local_snapshot`은 검증한 기존 로컬 배치와 고정 Delta 완료분을 파일 카탈로그로 결합한다. 외부 API를 호출하지 않으며 기존 결과를 덮어쓰지 않는다. 서버 추출 자료와 최종 카탈로그는 Git에서 제외된 `data/local-demo/`에 보존한다.

서버 벡터는 Delta version 43의 READY 994개를 고정했다. 모델은 `gemini-embedding-2`, 차원은 768, 전처리는 `exif-rgb-fit1024-png-l2-v1`이다. Mongo 원천과 Garage 인계 스냅샷의 상품·이미지 관계를 사용한다. Garage 인계의 transport/snapshot/file/image checksum을 검사하고 원본 SHA256·전처리 PNG 또는 검증된 RGB 픽셀 대응을 확인한다. 벡터가 있어도 대응 원장이 없으면 임의 상품에 연결하지 않는다.

2026-10-19 실제 추출: Mongo에서 205개 이미지·290개 관계, Garage 인계 127개에서 추가 789개 이미지·878개 관계를 확인해 서버 완료분 994개 모두 대응했다. 로컬 290개 벡터와 서버의 중복 6개를 정리한 최종 스냅샷은 **1,421개 상품·1,278개 고유 이미지·1,457개 상품-이미지 관계**다. 상품 이미지 임베딩 API 호출은 0회다. 카테고리를 확정하지 못한 241개 관계는 UNKNOWN으로 보존한다.

출력은 `products.json`, `vectors.npy`, `images/`, 출처·행 대응·파일 checksum을 기록한 `manifest.json`이다. 한 이미지가 여러 상품에 연결되면 이미지 파일은 공유하고 벡터 행은 상품-이미지 관계별로 유지한다. 같은 상품의 메타데이터는 최신 관측을 사용하고 결측 속성은 기존 정제 규칙으로 UNKNOWN을 유지한다. `test_only=true`, `bronze_verified=false`인 로컬 시연 자료이며 MySQL 게시·승인·활성 인덱스 완료를 뜻하지 않는다.

저장소 루트에서 카탈로그를 재결합해야 할 경우 기존 산출물을 먼저 검사하고 프로젝트의 재사용 승인 규칙을 따른다. 서버 완료분 export와 추가 인계 자료는 이미 추출된 파일을 입력으로 사용하며 Spark나 상품 임베딩을 다시 실행하지 않는다.

```powershell
$env:PYTHONPATH = (Resolve-Path src).Path
..\.venv\Scripts\python.exe -m interior_recommender.catalog.local_snapshot --local-products src/interior_recommender/sample/crawl_test/full/catalog-with-links/products.json --server-archive data/local-demo/server-delta-v43.zip --server-inventory data/local-demo/server-delta-v43-inventory.json --supplement data/local-demo/server-delta-v43-handoff.zip --output data/local-demo/NEW-SNAPSHOT
```

준비된 `data/local-demo/snapshot-v43`로 실행한다. `-Python`과 `-Snapshot`으로 설치 환경과 다른 스냅샷을 명시할 수도 있다.

```powershell
.\scripts\Start-LocalDemo.ps1 -Mode Init
.\scripts\Start-LocalDemo.ps1 -Mode Check
.\scripts\Start-LocalDemo.ps1 -Mode Worker
```

다른 터미널에서 `.\scripts\Start-LocalDemo.ps1 -Mode Web`을 실행하고 `http://127.0.0.1:8005/`에 접속한다. 두 프로세스는 `outputs/local-demo-v43/`의 독립 SQLite·미디어·원천·추천 결과와 같은 카탈로그를 사용한다. 기존 `src/interior_recommender/.env`를 읽으며 새 입력의 해석·질의 임베딩과 선택형 배치 미리보기는 외부 API를 사용한다. 갱신한 `.env`는 Git에 포함하지 않고, 후속 서버 배포 때 보호 설정으로 함께 전송한 뒤 웹·워커를 재시작한다. 로컬 시연 준비는 VMware 웹 배포가 아니다.

2026-10-19. 연결 코드와 Garage 임베딩 실행기를 준비했다. 업무 상품 게시·MySQL 등록/활성화와 임베딩 실행기 배포는 별도 단계다. 기존 로컬 카탈로그와 SketchOn SQLite 작업 원장은 유지한다.

## 로컬 임베딩 모델 (open_clip ViT-B-32)

2026-11-03 결정. 상품 이미지와 검색 질의 임베딩은 외부 API(`gemini-embedding-2`) 대신 공개 모델 open_clip ViT-B-32(`laion2b_s34b_b79k`, MIT)를 CPU에서 실행한다. 기존 Gemini 벡터(768차원)는 폐기했다. 입력 해석·생성은 계속 외부 API를 쓴다.

- 계약: `embedding_model=open_clip:ViT-B-32/laion2b_s34b_b79k`, `dimension=512`, `preprocessing_version=exif-rgb-fit1024-openclip-default-l2-v1`(EXIF 회전 → RGB → 긴 변 1024 이하로 축소(API 경로와 같음) → open_clip 기본 전처리 → L2). `config.py` 기본값이다. Gemini는 `AI_EMBEDDING_MODEL`·`AI_EMBEDDING_DIMENSION`·`AI_EMBEDDING_PREPROCESSING`(`config.GEMINI_EMBEDDING` 값)으로 다시 고를 수 있다. 카탈로그·질의·서버 설정의 세 값이 다르면 기존 검사가 거부한다.
- 코드(계층): 인프라 `adapters/open_clip.py`(프로세스당 한 번 지연 로드·잠금 공유, `embed`·`embed_text`·`embed_batch`), `adapters/router.py::provider_for`가 모델 이름으로 제공처를 고른다. 응용 `application/direct.py`는 로컬 모델에 Gemini 접두어를 붙이지 않고 질의 조각을 넘긴다. 표현+응용 `catalog/local_embeddings.py`는 파일 snapshot을 API 없이 다시 임베딩한다. 순위 규칙(`domain/`)은 바꾸지 않았다.
- 질의: 텍스트 인코더는 영어 전용이고 77토큰까지 읽는다. 해석 프롬프트가 `search_terms`·`room_context`를 영어로 내게 했고 SketchOn 스타일 색상 문구도 영어다. 어댑터는 한글이 든 조각(원문 그대로인 재질 `source_quote` 등)을 빼고, 77토큰을 넘으면 뒤쪽 조각(방 특징 → 방 묘사 순)부터 뺀다. 첫 조각(카테고리·검색어)은 남긴다. 로컬 모델일 때 스타일 색상 문구는 검색어 바로 뒤에 둔다. 실제 사용한 문장·뺀 조각·토큰 수는 질의 receipt에 남는다. 한글 조각을 빼도 재질·색상 조건은 순위의 조건 대조에 그대로 쓰인다. 템플릿 검색 경로(`web/workflow.py`)도 같은 규칙이다. 로컬 모델이면 요구 조건(카테고리·색상·재질·형태·검색어)을 조각으로 넘겨 한글 조각만 빠지게 하고, 해석 프롬프트가 `search_terms`를 영어로 내게 한다. `plan.json`의 `search_text`(공백 연결)는 그대로다.
- 의존성: `src/interior_recommender/requirements-local-embedding.lock.txt`(torch 2.15 CPU, open_clip_torch 3.3.0, PyTorch CPU 색인 사용)에 고정했고 `requirements-mvp.lock.txt`(따라서 `requirements-server.lock.txt`)와 SketchOn `requirements.txt`가 포함한다. `pyproject.toml`에는 CUDA 휠을 피하려고 선택 항목 `local-embedding`으로만 둔다. 가중치는 처음 로드할 때 Hugging Face에서 받아 `HF_HOME`에 캐시한다. 미설치면 설치 안내 오류로 실패한다.
- 자원(이 PC i5-1340P, 2스레드): 모델 로드 후 프로세스 약 1.1GB, 로드 중 최대 약 1.6GB. 질의 1건 약 37ms. 이미지 처리량은 경로마다 다르다. `local_embeddings`(파일 읽기·디코딩·전처리 포함)는 초당 약 4.3장(1,278장 300초)이고, [임베딩·인덱스 배치](#상품-임베딩인덱스-배치-catalogindex_batch)는 32장 묶음으로 초당 약 16장(1,278장 78.5초)이다. 1만 장이면 배치 기준 약 11분이다. 2 vCPU VM 실측은 서버 복구 후 하고, 그 전까지는 파이프라인과 겹치지 않는 시간에 돌린다.

### 모델 선정 근거

2026-11-03 비교. 기존 Gemini 벡터는 폐기하기로 했으므로 재사용 여부는 기준에 넣지 않았다.

- **후보 조건**
  - 이미지와 텍스트를 같은 공간에 넣는 멀티모달 모델이어야 한다. 사진으로 상품을, 문장으로 사진을 찾는다. 텍스트 전용 모델(예: multilingual-e5-small)은 상품 이미지를 임베딩할 수 없어 제외했다. 상품명 텍스트 보강용으로만 필요할 때 다시 본다.
  - GPU가 없는 VM에서 CPU로 돌아야 한다. 대상 VM은 2 vCPU이고, Spark Worker 기준 여유 메모리가 약 2.6GB다. 그래서 base급 모델만 후보로 했다.
  - 라이선스가 공개 이용을 허용해야 한다.
- **후보 선정 방식:** 공개 모델 전체를 조사하지 않았다. 위 조건에 맞는 모델을 계열별로 하나씩 골랐다.
  - 영어 CLIP 기준선: ViT-B-32 laion2b. 가장 널리 쓰이고 가볍다.
  - 다국어 텍스트 인코더 CLIP: xlm-roberta B-32. 한국어 질의를 그대로 처리하면 나아지는지 보려고 넣었다.
  - 다른 학습 방식: SigLIP2 base. CLIP보다 최근 계열이 나은지 보려고 넣었다.
  - 처음 비교하지 않은 후보는 아래 "추가 비교"에서 라이선스를 확인한 뒤 일부를 비교했다.
- **비교 방법**
  - 상품은 `snapshot-v43`의 이미지 1,457행(고유 1,278장)이다.
  - 질의는 기존 실행 18건이다. 저장된 해석 결과를 그대로 썼고, Gemini로 18건을 다시 실행해 기존 결과와 같음을 먼저 확인했다.
  - 각 모델의 상위 5·10개가 Gemini 상위 5·10개와 몇 개 겹치는지(overlap@5·@10) 비교했다. Gemini가 정답은 아니므로, 질의별 상위 결과를 눈으로도 비교했다.
  - 질의 문장은 두 가지로 쟀다. 전체 문장(full)과 카테고리·검색어만(short)이다.
  - 처리량은 이 PC의 모든 스레드로 쟀다. 그래서 위 2스레드 수치와 다르다.

| 모델 | 라이선스 | 차원 | overlap@5/@10 (full) | overlap@5/@10 (short) | 눈으로 본 결과 | 이미지/초 | 질의 지연 | 로드 후 / 최대 메모리 |
|---|---|---|---|---|---|---|---|---|
| **open_clip ViT-B-32 laion2b_s34b_b79k** (151M) | MIT | 512 | 0.69/0.72 | 0.68/0.79 | Gemini와 비슷하거나 낫다. 원목 의자 질의에서 가장 정확 | 20.2 | 37ms | 1.09GB / 1.64GB |
| open_clip xlm-roberta-base-ViT-B-32 (366M, 다국어) | MIT | 512 | 0.66/0.77 | 0.73/0.75 | Gemini와 비슷. 책상 질의(short)가 좋다 | 16.8 | 94ms | 2.20GB / 3.61GB |
| google/siglip2-base-patch16-224 (375M, 다국어) | Apache-2.0 | 768 | 0.70/0.74 | 0.74/0.80 | 가장 나쁘다. 원목 의자 질의에 가죽·게이밍 의자를 올리고, 원단 확대·부분 사진을 상위에 둔다 | 4.1 | 67ms | 2.13GB / 2.42GB |

- **결정: ViT-B-32**
  - 겹침 수치는 세 모델이 비슷했다. 그래서 눈으로 본 결과와 자원으로 골랐다.
  - SigLIP2는 겹침은 비슷하지만 엉뚱한 상품을 상위에 올렸고 가장 느리다.
  - xlm-roberta CLIP은 한국어를 이해하지만 최대 메모리 3.6GB가 VM 여유를 넘는다.
  - ViT-B-32는 메모리가 가장 작고 가장 빠르다.
- **감수한 점**
  - **영어 전용이다.** 18건 중 6건에 한국어가 있었다(`원목 의자`, `2인용 침대`, 스타일 색상 문구). 그래서 해석 단계가 검색어를 영어로 내게 했다(위 질의 규칙).
  - **상위 결과 사이의 유사도 차이가 작다.** 1위 유사도는 약 0.30으로 Gemini의 약 0.63보다 낮다. 그래서 순위 가중치를 다시 평가해 조정했다([방 특징 추천](interior-ranking.md#점수와-결측)).
  - **모델 카드 권고가 있다.** LAION·OpenAI CLIP 모델 카드에는 "배포 용도는 상업이든 아니든 범위 밖"이라는 권고가 있다. MIT 라이선스 조항은 아니다. 이 프로젝트는 팀 시연 서비스로만 쓰고, 외부 공개나 상업 이용으로 바뀌면 다시 검토한다.

#### 추가 비교 (2026-11-04)

후보를 넓혀 비교했다. 다운로드 전에 Hugging Face 모델 정보와 README에서 라이선스를 먼저 확인했고, 허용형 라이선스만 실행했다.

| 모델 | 라이선스 | 실행 여부 |
|---|---|---|
| laion CLIP B-32 DataComp.XL | MIT | 실행 |
| laion CLIP B-16 laion2b | MIT | 실행 |
| Bingsu/clip-vit-base-patch32-ko (한국어) | MIT | 실행 |
| MetaCLIP B-32·B-16 | CC-BY-NC-4.0 | 제외. 비상업 전용 |
| jina-clip-v2 | CC-BY-NC-4.0 | 제외. 비상업 전용이고 가중치 1.73GB |
| DFN2B B-16, MobileCLIP S1·S2·B | apple-amlr | 제외. Apple 별도 사용 약관 |
| OpenAI CLIP B/32 | HF 표기 없음 | 제외. 가중치 라이선스 불명 |
| koclip-base-pt | OpenRAIL | 제외. 이용 제한 약관 |
| SigLIP B-16 | Apache-2.0 | 실행 안 함. 같은 계열 SigLIP2가 앞선 비교에서 가장 나빴다 |

품질은 [가중치 평가](interior-ranking.md#점수와-결측)의 판정(14건, 0/1/2점)으로 쟀다. 순위는 현재 기본 정책과 실제 `rank()`로 매겼다. 판정이 없던 상품은 같은 판정 기준으로 추가 판정했다. B-16과 한국어 모델은 일부 상품이 판정되지 않아 범위로 적었다. 자원은 2스레드, 32장 묶음으로 쟀다.

| 모델 | nDCG@5 | 상위 5개 중 2점 | 이미지/초 | 로드 후 / 최대 메모리 |
|---|---|---|---|---|
| **B-32 laion2b (현재)** | 0.849 | 58/70 | 17.2 | 1.05 / 1.59GB |
| B-32 DataComp.XL | 0.884 | 57/70 | 13.2 (같은 구조, 측정 때 PC 부하 차이로 보임) | 1.07 / 1.61GB |
| B-16 laion2b | 0.73~0.86 | 46/70 이상 | 2.2 | 1.06 / 1.59GB |
| 한국어 B-32, 영어 질의 | 0.52~0.76 | 32/70 이상 | 12.6 | 1.02 / 1.22GB |
| 한국어 B-32, 한국어 질의 | 0.41~0.80 | 25/70 이상 | 12.6 | 1.02 / 1.22GB |

- **현재 모델을 유지한다.**
  - DataComp는 nDCG가 0.035 높지만 2점 상품 수는 1개 적다. 14건 표본에서 0.01~0.03은 잡음 수준이라 이 차이와 겹친다.
  - 실행별로도 엇갈린다. 2인용 침대·책상·흰색 테이블은 나아졌고, 요청 문장이 없는 침대·소파 일부는 낮아졌다.
  - 바꾸려면 다시 임베딩하고 가중치를 다시 평가해야 한다. 판정 데이터가 늘면 DataComp를 같은 방법으로 다시 비교한다.
- **B-16은 제외한다.** 이미지 처리량이 약 1/8로 줄고 품질도 나아지지 않았다.
- **한국어 CLIP은 제외한다.** 품질이 가장 나빴다. 2인용 침대 요청에 키즈·가드형 침대를 올렸다.
- 스레드: `AI_EMBEDDING_THREADS`, 없으면 워커의 `RECOMMENDATION_BLAS_THREADS`, 기본 1. 로컬 모델 호출은 워커 사이 API 한도(provider gate)를 잡지 않는다.
- 데모: `INTERIOR_RECOMMENDER_DEMO=1`은 고정 해석·가짜 임베딩을 쓴다. `INTERIOR_DEMO_REAL_EMBEDDING=1`을 더하면 질의·이미지 임베딩만 실제 로컬 모델을 쓴다(외부 요청 없음).

```powershell
$env:PYTHONPATH = (Resolve-Path src).Path
$env:AI_EMBEDDING_THREADS = "2"
<venv>\Scripts\python.exe -m interior_recommender.catalog.local_embeddings --source <develop>\data\local-demo\snapshot-v43 --output data\local-mysql\snapshot-clip-v1
```

출력 폴더나 `<출력>.partial`이 이미 있으면 거부한다(남은 `.partial`은 지우지 않으니 확인 후 직접 정리).

## 로컬 MySQL 연결 (시험 전용)

2026-11-03. 서버 없이 `MySQL → export → demo_sketchon 워커·웹 → LiveGuard 재조회·링크` 경로를 검증한다. 서비스 데이터 연결이 아니며, 승인 값은 모두 `test-only://` 근거를 가진 시험 표시다.

- DB: 이 PC의 MySQL80 `pj3_products_local`. 스키마는 `src/interior_recommender/catalog/sql/local_service_schema.sql`로 만든다. 이 파일은 v2 게시가 검사하는 `pipeline_v2/legacy/publication/schema.py`의 `reference_ddl()` 생성본이고 계약 hash를 머리말에 적었다. 직접 고치지 않고, 서비스 스키마가 바뀌면 다시 생성한다.
- 접속 설정: Git 제외 `sample/server_connection/local-mysql.catalog.json`. `ssl_ca: null`은 host가 `127.0.0.1`·`localhost`·`::1`일 때만 허용하고 원격 호스트는 거부한다. `objects: {kind: local, bucket, root}`가 있으면 Garage 대신 로컬 폴더(`LocalObjects`)에서 원본을 읽고, 없으면 기존 Garage를 쓴다.
- 시드: `catalog.local_seed`가 파일 스냅샷(`products.json`·`vectors.npy`·`images/`)을 서비스 스키마의 행과 고정 벡터 export로 옮긴다. 대상은 같은 PC의 `*_local` DB만 허용하고, 시드가 아닌 행이 있으면 거부한다. 재실행하면 같은 행으로 바뀐다. 다만 링크 관측의 `expires_at`은 실행 시각 기준으로 갱신한다(`--link-days`, 기본 30). 모델·차원·전처리는 설정에서 받고 스냅샷과 다르면 거부한다. 다른 모델의 벡터로 이름만 바꾸지 않는다. 미분류(UNKNOWN) 상품은 `recognition_enabled=0`이라 추천 대상에서 빠진다.

```powershell
$env:PYTHONPATH = (Resolve-Path src).Path
$cfg = "<develop>\src\interior_recommender\sample\server_connection\local-mysql.catalog.json"
<venv>\Scripts\python.exe -m interior_recommender.catalog.local_seed --config $cfg --snapshot data\local-mysql\snapshot-clip-v1 --vector-output data\local-mysql\vector-export-clip-v1
<venv>\Scripts\python.exe -m interior_recommender.catalog.server check --config $cfg
<venv>\Scripts\python.exe -m interior_recommender.catalog.server export --config $cfg --vectors data\local-mysql\vector-export-clip-v1\manifest.json --output data\local-mysql\catalog-clip-v1
```

위 시드·export는 처음 한 번의 절차다. 지금 로컬 DB는 [임베딩·인덱스 배치](#상품-임베딩인덱스-배치-catalogindex_batch)로 인덱스를 다시 활성화했으므로 `catalog-clip-v1`은 LiveGuard가 거부한다. `src/demo_sketchon`의 웹·워커는 배치 뒤 export한 `INTERIOR_RECOMMENDER_PRODUCTS=data\local-mysql\catalog-index-v1\products.json`, `INTERIOR_CATALOG_SERVER_CONFIG=$cfg`로 실행한다. 배치로 인덱스가 바뀔 때마다 다시 export하고 웹·워커를 재시작한다. 추천 결과·링크 클릭마다 LiveGuard가 로컬 MySQL을 다시 조회한다. 서버가 복구되면 접속 설정만 서비스 DB(TLS)로 바꾼다. 다만 아래 v2 게시 간극이 해소되기 전에는 서비스 DB에서 추천 후보가 0개다.

v2 게시와의 간극(2026-11-03 코드 기준): 서비스 스키마에는 추천기가 읽는 컬럼이 모두 있다. 그러나 v2 게시는 `recommendation_ready=0`, `gold_recommendation_approved=0`으로 쓰고, 이용 승인 JSON에 `decision=APPROVED`·`evidence_ref`가 없다. `product_embeddings`·`search_index_versions`도 채우지 않는다. 링크 관측 `evidence_json`의 `expires_at`도 확인이 필요하다. 상품 이미지 `object_key`가 Garage 어댑터가 요구하는 `images/sha256/<2>/<sha>.<ext>` 형식인지도 서버에서 확인해야 한다.

## 상품 임베딩·인덱스 배치 (`catalog.index_batch`)

2026-11-04. 설계상 광고 서버의 "상품 임베딩 준비 Consumer"와 "인덱스 관리 프로세스"가 할 일을, 광고 서버 배포 전까지 추천 쪽 배치 명령 하나로 한다. Kafka Consumer로 감싸는 것은 후속이다. 외부 API를 부르지 않는다.

1. 읽기(읽기 전용 snapshot): 상품 ACTIVE·`catalog_ready`·이미지 active·자산 AVAILABLE이고 `usage_review_json`과 `usage_policy_json`이 **둘 다** EMBEDDING 범위 승인인 연결, 같은 모델 계약의 `product_embeddings`, scope의 ACTIVE 인덱스. 승인된 연결이 하나라도 있는 자산을 한 번만 임베딩한다. `recommendation_ready`는 요구하지 않는다(위 운영 전 조건 3).
2. 계획: 벡터 ID는 `sha256(canonical([checksum, 모델, 전처리, 차원]))`(`local_seed`와 같다). ACTIVE 인덱스가 같은 벡터 저장소의 버전이면 그 벡터를 재사용하고 새 이미지만 임베딩한다. 아니면 전부 임베딩한다. 대상 집합과 등록 행이 그대로면 `UP_TO_DATE`로 아무것도 쓰지 않는다.
3. 벡터 파일: 설정 `vector_store: {root, uri}`의 `root/v000001/`처럼 버전 폴더를 새로 만든다. 형식은 `DeltaVectors`가 읽는 `delta-image-vectors-export-v1`이고 `delta_path`는 `uri`다. 임시 폴더에 다 쓴 뒤 이름을 바꾸므로 반쯤 쓴 버전은 보이지 않는다. 저장소는 추가만 한다. 벡터는 처음 쓰인 버전을 mapping의 `written_version`과 `vector_ref_json.version`에 남기고 이후 버전에도 그대로 들어간다. `DeltaVectors`는 이 값이 같을 때만 받는다(`written_version`이 없는 단일 버전 export는 종전처럼 export 버전과 같아야 한다).
4. 쓰기(한 트랜잭션): scope의 ACTIVE 행을 `FOR UPDATE`로 잠그고 계획 때와 같은지 확인한다. 이어 `product_embeddings`를 INSERT 또는 UPDATE(같은 자산의 기존 행은 새 저장소를 가리키게 갱신)한다. 새 `search_index_versions` 행을 넣고 기존 ACTIVE를 RETIRED, 새 행을 ACTIVE로 바꾼다. 다른 테이블은 쓰지 않는다. 인덱스 ID는 벡터 export manifest의 checksum으로 정해진다.
5. 중단·재실행: 임베딩 중 끊기면 DB와 저장소는 그대로다. 파일을 쓴 뒤 커밋 전에 끊기면 다음 실행이 같은 버전 폴더를 검증해 그대로 쓰고 커밋만 한다. 다른 내용의 같은 버전 폴더는 `VECTOR_STORE_VERSION_CONFLICT`로 거부한다. 강제 종료로 남은 `.build-*` 임시 폴더는 쓰이지 않으므로 지워도 된다.

전용 쓰기 계정(설계 07-ad-server의 별도 계정 원칙). 비밀번호는 보호 설정 파일에만 둔다.

```sql
CREATE USER 'pj3_index_batch'@'<배치 실행 호스트>' IDENTIFIED BY '<보호 설정에만 기록>' REQUIRE SSL;
GRANT SELECT ON pj3_products.* TO 'pj3_index_batch'@'<배치 실행 호스트>';
GRANT INSERT, UPDATE ON pj3_products.product_embeddings TO 'pj3_index_batch'@'<배치 실행 호스트>';
GRANT INSERT, UPDATE ON pj3_products.search_index_versions TO 'pj3_index_batch'@'<배치 실행 호스트>';
```

```powershell
$env:PYTHONPATH = (Resolve-Path src).Path; $env:HF_HUB_OFFLINE = "1"; $env:AI_EMBEDDING_THREADS = "2"
<venv>\Scripts\python.exe -m interior_recommender.catalog.index_batch --config <쓰기 계정 설정> --dry-run
<venv>\Scripts\python.exe -m interior_recommender.catalog.index_batch --config <쓰기 계정 설정> --batch-size 32
<venv>\Scripts\python.exe -m interior_recommender.catalog.server export --config <읽기 설정> --vectors <root>\v<버전>\manifest.json --output <새 카탈로그 폴더>
```

처리량(이 PC, 2스레드, `--batch-size 32`, 원본 최대 변 550px): 1,278장 78.5초(초당 약 16장). 단건 처리 기준으로 앞서 적은 초당 4.3장보다 빠르다. 2 vCPU VM은 측정 전이며, 서비스 상품 이미지 1만 장이면 이 PC 기준 약 11분, 초당 4.3장이면 약 40분이다. 모델 가중치는 `HF_HOME`에서 읽으며 오프라인 VM은 `HF_HUB_OFFLINE=1`로 실행한다. 메모리는 묶음 크기에 비례하므로 RAM이 부족하면 `--batch-size`를 줄인다.

로컬 검증(2026-11-04, `pj3_products_local`, 위 권한만 가진 `pj3_index_local` 계정): 90초 강제 종료 후 DB·저장소 무변경 → 전체 실행 `ACTIVATED`(1,278 등록 갱신, 기존 seed 인덱스 RETIRED) → 재실행 `UP_TO_DATE` → 벡터가 기존 스냅샷과 최대 2.7e-7 차이 → check·export(1,216개 상품) → 순위·LiveGuard·링크 확인. 기존 `catalog-clip-v1`은 인덱스가 바뀌어 LiveGuard가 거부하므로 새 export `data/local-mysql/catalog-index-v1`을 쓴다. 배치가 쓴 행에는 seed 표시가 없어서 `local_seed` 재실행은 거부된다(로컬 DB를 비운 뒤 다시 시드).

남은 것: Spark가 이 저장소를 Delta `silver.product_image_vectors`로 적재하는 경로(현재 `vector_ref_json.table` 이름만 같고 실제 Delta가 아니다), 승인에서 빠진 이미지의 등록 행 정리(새 export에서 빠져 추천되지 않지만 행은 READY로 남는다), Gold `recommendation_ready` 재평가(파이프라인 담당).

## 적재와 동시 운영

2026-11-04. v2 게시는 상품 하나(게시 계획 하나)의 서비스 행과 `pipeline_publications.status=COMPLETED`를 한 트랜잭션으로 커밋한다. 그래서 배치·export는 반쯤 쓰인 상품을 보지 않고, 시작 시점의 일관된 상태를 읽는다. 그 뒤에 들어온 상품은 다음 실행 때 들어간다.

- **반환 시 재확인(binding v2):** export는 상품마다 binding을 남긴다. 이미지 행 ID가 아니라 상품 UUID와 내용 주소 asset으로 현재 active 연결을 찾는다. 그리고 카탈로그에 노출·순위에 쓰는 내용만 비교한다. 비교 대상은 상품명·카테고리·치수·가격·비교 URL·속성·이미지 checksum이다. 수집 메타(`updated_at`, `gold_snapshot_ref_json`, `source_refs_json`, `field_lineage_json`, 이미지 행 ID·`raw_document_id`·`linked_at` 등)는 비교하지 않는다. 그래서 같은 사진·같은 내용이 새로 수집돼 새 이미지 행이 생겨도 통과한다.
- **바뀐 상품만 빼고 채움:** 내용이 바뀌었거나, 새 이미지 행이 아직 승인·준비되지 않았거나, 사진이 바뀌어 asset이 다르면 그 항목만 결과에서 빼고 다음 후보로 채운다. 한 요청에서 최대 2번 조회하며, 빈 자리 하나당 1회차 2개, 2회차 3개 후보까지 본다. 뺀 항목 수와 사유는 결과의 `guard_excluded`에 남는다(`CURRENT_CONTENT_CHANGED`, `CURRENT_IMAGE_NOT_ELIGIBLE`, `CURRENT_PRODUCT_OR_IMAGE_UNAVAILABLE`, `PUBLICATION_NOT_COMPLETE`). 활성 인덱스가 바뀌었으면(`CURRENT_INDEX_CHANGED`) 카탈로그 전체가 낡은 것이므로 지금처럼 요청이 실패한다. 링크 클릭과 미리보기 검사는 한 항목만 보므로 실패하면 지금처럼 오류다.
- **이전 형식 binding:** 이 변경 전에 export한 카탈로그와 저장된 실행 결과의 binding(`row_hash`)은 이전 방식대로 이미지 행 ID와 행 전체 해시로 확인한다. 새 수집 뒤에는 거부되므로 카탈로그를 다시 export하면 새 형식이 된다. 저장된 결과의 링크는 이전 방식으로 확인된다.
- **새 수집 뒤 순서:** 새 수집으로 생긴 이미지 행은 승인 자리표시값, `gold_recommendation_approved=false`로 시작한다. 그래서 파이프라인의 일괄 승인 작업([이미지 이용 승인](../design/14-product-image-usage.md))과 추천 준비 재평가가 먼저 돌아야 자격을 얻는다. 그다음 임베딩 배치 → export → 웹·워커 재시작 순서로 돌린다. 그 전까지 해당 상품은 반환 때 빠지고 다른 상품으로 채워진다.
- **완료 표시:** 적재 묶음(스냅샷) 단위 완료는 MySQL에 표시되지 않는다. 지금은 Spark Master의 게시 실행기 상태 파일에만 있다. 추천 쪽이 읽을 완료 표시는 파이프라인과 별도로 정하기로 했다(미정).

로컬 검증(2026-11-04, `pj3_products_local`): 새 형식으로 export한 카탈로그에서 1위 상품의 수집 메타(`field_lineage_json`, `updated_at`)만 바꾸면 순위가 그대로였다. 가격을 바꾸면 그 상품만 `CURRENT_CONTENT_CHANGED`로 빠지고 다음 상품으로 6개가 채워졌다. 바꾼 행은 원래 값으로 되돌렸다.

## 확인한 상태와 구현 범위

- Spark 서비스 계정에서 Garage를 조회하고 `s3a://pj3-data/silver/product_image_vectors`를 생성했다. 2026-10-19 03:00 KST 별도 Spark 재조회에서 신규 이미지 1개의 768차원 벡터와 Delta version 1을 검증했다. 실제 API 호출 1회, 신규 적재 1행이다. 기존 검증 Delta를 운영 입력으로 바꾸지 않았다.
- 2026-10-19 02:27 KST, 새 MySQL 어댑터로 TLS 서버 인증과 읽기 전용 트랜잭션을 실제 검증했다. Primary `pj3_products`의 상품·게시·임베딩은 없었고 활성 인덱스는 `INDEX_NOT_READY`였다. 빈 DB에서 실제 추천 성공을 확인한 것은 아니다.
- 기존 full 배치의 완료 벡터 290개를 검증하고 사용자 승인 후 재사용 JSONL로 변환했다(API 0회). smoke 10개는 full에 포함된다. 최초 실행에서 같은 원본 이미지의 PNG 바이트 checksum이 로컬과 서버 간 달라 재사용 검증이 중단됐지만 RGB 픽셀은 같았다. 픽셀 checksum 보강 후 2026-10-19 09:07 KST 계획 검사에서 기존 Delta 192개, 기존 벡터 재사용 후보 66개, 신규 이미지 후보 32,880개를 확인했다. Garage 업로드 중이라 건수는 조회마다 달라진다.
- 신규 1개 검증 후 Spark Master의 별도 `embedding-service`에 임베딩 실행기를 배포했다. 실행 중인 파이프라인·웹 서버를 교체하거나 대량 작업을 자동 시작하지 않았다. 공통 SSH/sudo 자격과 DB 계정은 별개다. 공유 DB 문서에서 확인한 게시 계정은 Spark Master 전용이며 추천 서버 전용 계정이 아니다.

## 데이터 경로

```mermaid
flowchart TD
    M["MySQL: 게시 상품·현재 이미지·이용 상태"] --> P["prepare-images: 승인된 원본 준비"]
    S["Garage: 원본 바이트"] --> P
    P --> B["기존 embed-directory: 필요분만 외부 API"]
    R["검증한 기존 배치 결과"] --> C["server_embeddings: 승인 후 JSONL 변환"]
    B --> C
    C --> D["Delta product_image_vectors: insert-only 적재"]
    D --> V["고정 Delta version: NPY·매핑·manifest export"]
    V --> RP["registration-plan: MySQL 등록안 출력만"]
    RP --> O["담당자 승인 등록·활성화 / Gold 재평가·게시"]
    O --> E["server export: MySQL + 벡터 + Garage 검증"]
    V --> E
    E --> I["불변 products.json·NPY·이미지"]
    I --> W["기존 추천기: CPU scikit-learn 순위"]
    M --> L["추천 반환·링크 클릭·선택 생성 시 현재 상태 재조회"]
    W --> L
```

상품 준비는 요청 전에 수행한다. 사용자 요청에서 Spark를 시작하거나 Delta 전체를 읽지 않는다. NPY는 mmap으로 로드하고 기존 2,048행 청크 순위 계산을 유지한다. 이미지 다운로드 전에 MySQL 메타데이터 snapshot을 확정·종료해 긴 이미지 작업 동안 InnoDB 트랜잭션을 유지하지 않는다.

## 코드와 실행 경계

| 구현 | 역할 |
|---|---|
| `interior_recommender.catalog.server` | MySQL 읽기 전용 조회, Garage 원본 체크섬 검증, 이미지 준비·등록안·추천 카탈로그 export, 현재 상태 재검증 |
| `interior_recommender.catalog.server_embeddings` | 배치 manifest/input hash·완료 stage·출력 checksum·원본/전처리 checksum·모델/차원 검사, 승인 후 Delta 입력 변환 |
| `product_pipeline.embedding_table`, `run_embedding_table.py` | 독립 임베딩 테이블 조회/생성, 명시적 import/export CLI |
| `product_pipeline.embedding_vectors` | float32/L2·결정적 ID·내용 hash 검증, 100행 insert-only MERGE, 고정 version NPY export |
| `product_pipeline.garage_embeddings`, `run_garage_embeddings.py` | Garage 원본 검사, 승인한 기존 결과 재사용, 단일 키 REST 임베딩, 성공 응답 보존, 짧은 Spark 배치 적재, 첫 429에서 중단 |
| `interior_recommender.catalog.index_batch` | 승인 이미지 로컬 임베딩, 버전 벡터 저장소, `product_embeddings` 등록과 ACTIVE 인덱스 전환(한 트랜잭션) |
| `ProductIndex.load/rank`, `LiveGuard` | 반환 때 현재 상품/이미지/임베딩/활성 인덱스를 재조회. 내용이 바뀐 항목만 빼고 다음 후보로 채우며(`guard_excluded`에 기록) 인덱스가 바뀌면 실패 |

Delta 테이블은 기존 Silver 8개 테이블·Gold 고정 입력 집합과 분리한다. 기존 공통 Silver 스키마에 vector 컬럼을 추가하지 않는다. 쓰기는 같은 `pipeline_ops.pipeline_writer_leases`와 **정확히 같은 Silver root URI**를 잠그는 MongoLease를 사용한다. 다른 Driver와 잠금 namespace를 분리해 우회하지 않는다. Spark 종료를 확인하지 못하면 잠금을 자동 회수하지 않는다.

Delta 행은 `embedding_id`, 선택적 `asset_id`, `image_checksum`, `preprocessed_checksum`, `model_version`, `preprocessing_version`, `dimension`, `vector:array<float>`, `status`, `record_hash`, `created_at` 11개 필드다. `created_at`은 이 저장 계약에 결과를 등록한 시각이며 공급자의 실제 추론 완료 시각으로 가장하지 않는다. checksum·차원/배열 길이·READY 제약과 append-only를 사용한다. 유한값/L2·ID/hash 검증과 중복/내용 충돌 검사는 importer가 수행한다. Delta 자체에 UNIQUE/FK가 생긴 것은 아니다.

벡터 ID는 원본 checksum·모델·전처리·차원의 조합이다. MySQL `product_embeddings.id`는 자산별 등록 ID이고 `vector_ref_json.embedding_id`는 Delta 벡터 ID다. 같은 바이트 벡터를 여러 자산에서 참조할 수 있으므로 둘을 같다고 가정하지 않는다. importer는 기존 같은 ID의 다른 벡터를 갱신하지 않는다. 고정 export는 NPY와 mapping 파일의 checksum, Delta 경로/version을 기록한다.

## 접속 설정

선택 의존성은 `src/interior_recommender/requirements-server.lock.txt`에 고정했다. 파이프라인과 동일한 PyMySQL/boto3 버전을 사용한다. 실제 JSON은 Git 밖에 두고 Linux에서는 실행 계정 소유 0600이어야 한다. 공개 형식은 `src/interior_recommender/examples/server-catalog.example.json`이다.

현재 PC에는 기존 공유 정보를 이용한 실제 파일을 **Git 제외된** `src/interior_recommender/sample/server_connection/`에 만들었다. NTFS 권한은 현재 사용자와 SYSTEM으로 제한했다.

- `spark.catalog.json`: Spark Master 실행용. 기존 게시 계정과 서비스의 S3 자격 파일 **경로**를 사용한다. 이 파일에 S3 키나 SSH 비밀번호를 복사하지 않았다. Spark에 복사할 때 실행 계정 소유/0600을 적용해야 하며 이번에는 배포하지 않았다.
- `local-tunnel.catalog.json`, `ca.pem`: 기존 SSH 키의 Spark Master 터널을 통한 로컬 조회용. Garage export는 Spark 쪽 설정을 사용한다.

실제 비밀번호는 공개 문서·예시·로그에 기록하지 않는다. `INTERIOR_CATALOG_SERVER_CONFIG`는 서버 카탈로그의 현재 상태 조회에 쓰는 보호 JSON 경로다. 로컬 sample 카탈로그는 이 설정을 요구하지 않는다.

추천 서버가 MySQL에 직접 접속하려면 해당 출발지에서 접속 가능한 별도 계정이 필요하다. 필요한 권한은 `categories`, `products`, `assets`, `product_images`, `product_embeddings`, `search_index_versions`, `pipeline_publications`, `product_link_observations`의 SELECT다. 코드가 계정·권한·테이블을 생성하지 않는다. Django default SQLite DB를 이 상품 DB로 바꾸거나 공용 상품 DB에 `manage.py migrate`를 실행하지 않는다.

## 실제 운영 전 조건

1. 업무 상품·카테고리·이미지·게시 이력이 MySQL에 있어야 한다. 미게시 원천 Mongo/검증 Delta를 서비스 상품으로 대신 사용하지 않는다.
2. 현재 상품 ACTIVE, 파일 AVAILABLE, 서비스 이미지 active, 범위별 이용 승인과 근거를 확인한다. `OWNER_REVIEW_REQUIRED`는 승인이 아니다. 신규 게시 이미지 inactive를 코드로 활성화하지 않는다.
3. 이미지 준비/벡터 등록은 **EMBEDDING** 범위 승인을 요구한다. 초기 대상에는 `recommendation_ready`를 요구하지 않는다. 해당 값은 임베딩/인덱스가 없으면 false일 수 있다.
4. 추천 노출에는 **RECOMMENDATION** 범위의 현재 이미지 검수와 자산 이용 승인을 모두 요구한다. `scope` 또는 `scopes` + `decision=APPROVED` + `evidence_ref`, 선택적 valid_from/expires_at 형식을 명시적으로 검사한다. 다른 형식은 자동 승인하지 않고 어댑터 계약을 인수해야 한다.
5. `registration-plan`은 `product_embeddings` READY 행과 `search_index_versions` READY 후보를 **출력만** 한다. 실제 등록·scope별 단일 ACTIVE 전환은 전용 쓰기 계정으로 [임베딩·인덱스 배치](#상품-임베딩인덱스-배치-catalogindex_batch)가 한다. 이어 Gold의 기존 담당 embeddings 입력에 확인한 참조/활성 인덱스 근거를 공급해 재평가·게시해야 한다. `recommendation_ready`를 임의 UPDATE하지 않는다.
6. 추천 export는 현재 추천 준비·활성·승인과 완료 게시, 활성 인덱스 manifest의 `vector_export_checksum`을 확인한다. 이 checksum은 벡터 export manifest를 `catalog.server.canonical`로 직렬화한 SHA256이다. MySQL의 vector_ref는 논리 table, 물리 path, 고정 version, Delta embedding_id를 포함한다.
7. 반환 후보는 현재 내용 hash·자산/상품/벡터 대응과 활성 인덱스를 다시 확인한다([적재와 동시 운영](#적재와-동시-운영)). 내용이 달라진 항목은 결과에서 빼고 다음 후보로 채우며, 활성 인덱스가 바뀌었으면 실패하고 새 snapshot을 준비한다. 클릭은 저장 URL로 바로 이동하지 않고 현재 URL·Gold 링크 준비 상태·마지막 COMPARISON 관측의 만료도 확인한다. 실시간 외부 페이지 존재/판매처 구매 검증을 대신한 것은 아니다.
8. 선택형 미리보기는 **GENERATION_REFERENCE** 범위도 별도로 요구한다. 선택 시점과 외부 생성 요청 준비 시점에 현재 상태를 검사한다. 추천 승인으로 생성 이용 범위를 대신하지 않는다.

## 실행 순서

아래 Windows 명령의 기준 위치는 현재 PC의 `develop` 저장소다. 모두 한 줄이며, 데이터 준비·변환·export는 기존 비용 큰 산출물을 먼저 대조하고 사용자 재사용/생성 승인을 받은 뒤에만 실행한다. 아직 업무 데이터가 없어 실제 운영 카탈로그를 만들지는 않았다.

실제 로컬 MySQL 조회는 첫 터미널의 터널을 유지하고 두 번째 터미널에서 실행한다. Spark 전용 계정을 추천 서버 직접 접속 계정으로 바꾸는 명령이 아니다.

```powershell
ssh -N -o ExitOnForwardFailure=yes -L 127.0.0.1:13306:192.168.0.131:3306 pj3-spark-master
```

```powershell
..\.venv\Scripts\python.exe -m interior_recommender.catalog.server check --config .\src\interior_recommender\sample\server_connection\local-tunnel.catalog.json
```

기존 배치 점검은 API 호출/변환이 없다. 실제 재사용 가능 여부는 업무 이미지 원본 checksum과도 대조한다.

```powershell
..\.venv\Scripts\python.exe -m interior_recommender.catalog.server_embeddings inspect --batch-index .\src\interior_recommender\sample\crawl_test\full\embeddings\index.json
```

재사용 승인 후의 변환 예시다. 기존 경로를 덮어쓰지 않는다. 출력 파일의 created_at은 변환 등록 시각이다.

```powershell
..\.venv\Scripts\python.exe -m interior_recommender.catalog.server_embeddings convert --batch-index .\src\interior_recommender\sample\crawl_test\full\embeddings\index.json --output .\src\interior_recommender\sample\server_connection\approved-vectors.jsonl --approved-reuse
```

새 이미지의 경우 `catalog.server prepare-images --config CONFIG --output NEW_DIRECTORY`로 승인 원본을 준비하고 기존 `embed-directory` 명령을 사용한다. WebP도 원본 checksum을 유지한 채 동일 EXIF/RGB/fit1024/PNG/L2 전처리를 지원한다. 임베딩 모델은 `gemini-embedding-2`, 768차원, 기존 전처리 버전을 유지한다. 기존 완료 결과를 다시 호출하지 않도록 먼저 manifest를 비교한다. 무료 계정 한도·다중 프로젝트 우회 정책은 바꾸지 않았다.

Spark 실행은 기존 배포 환경의 `EMBEDDING_SPARK_OPTIONS`, `EMBEDDING_LEASE_MONGO_URI`, Garage profile·보호 자격 파일·CA·고정 JAR을 주입한다. URI/비밀번호를 명령행에 쓰지 않는다. 경로는 사용자 PC가 아니라 실행 서버에서 읽을 수 있어야 한다. 다음은 `src/data_pipeline`에서 실행하는 인자 형식이다.

```bash
python run_embedding_table.py --environment-id pj3-danawa --silver-root s3a://pj3-data/silver --checkpoint-path s3a://pj3-data/checkpoints/product-image-embeddings --import-jsonl /srv/private/approved-vectors.jsonl
```

```bash
python run_embedding_table.py --environment-id pj3-danawa --silver-root s3a://pj3-data/silver --checkpoint-path s3a://pj3-data/checkpoints/product-image-embeddings --delta-version 1 --export-dir /srv/catalog/vector-export-v1
```

`--delta-version 1`은 예시다. 빈 테이블 version 0에서 벡터가 존재한다고 가정하지 않으며 실제 완료 적재의 고정 버전을 지정한다. 출력은 요청한 보존 산출물이며 기존 export를 조용히 갱신하지 않는다.

MySQL 등록안 작성은 DB 쓰기가 아니다.

```bash
python -m interior_recommender.catalog.server registration-plan --config /srv/private/catalog.json --vectors /srv/catalog/vector-export-v1/manifest.json
```

등록·활성화·Gold 재게시 이후에 실제 추천 snapshot을 만든다.

```bash
python -m interior_recommender.catalog.server export --config /srv/private/catalog.json --vectors /srv/catalog/vector-export-v1/manifest.json --output /srv/catalog/product-snapshot-v1
```

카탈로그 파일은 현재 추천 서버/워커에 이미지·NPY와 함께 같은 상대 경로로 배포한다. 기존 `INTERIOR_RECOMMENDER_PRODUCTS` 또는 독립 웹 `--products`에 새 `products.json` 경로를 지정하고 `INTERIOR_CATALOG_SERVER_CONFIG`도 설정한다. 서버 JSON에 이 설정이 없으면 로컬 파일처럼 상태 검사를 생략하지 않고 실패한다. 인덱스는 요청별 고정이고 교체는 웹/워커 설정을 함께 확인해 재시작한다.

## 검증과 남은 경계

### 서버 임베딩 실행기

실행기는 `images/sha256/`의 내용 주소 이미지와 원본 SHA256을 대조한다. MySQL 게시 이전의 벡터 준비에 사용하며 상품 추천·이용 승인·게시 상태를 새로 부여하지 않는다. 기존 JSONL은 모델·768차원·전처리 버전·벡터를 검사한다. 원본 SHA256이 일치하고, 전처리 PNG 바이트 checksum 또는 보강된 RGB 크기/픽셀 checksum이 일치할 때만 재사용한다. PNG 압축 바이트가 플랫폼별로 달라도 동일한 RGB 이미지임을 검사하며, 픽셀 내용이 다르면 중단한다. 같은 Delta 벡터가 있으면 API 호출을 생략한다.

서버 보호 설정은 `garage-embedding-worker-v1`, 모델 `gemini-embedding-2`, 전처리 `exif-rgb-fit1024-png-l2-v1`, 차원 768과 기존 S3/Mongo/JAR/CA 파일 경로를 지정한다. `api_key_file`은 서비스 계정 소유 0600 파일을 가리킨다. 실제 키·비밀번호는 명령행·Git·로그에 넣지 않는다. 실행 디렉터리는 0700이며 Linux CLI는 umask 077을 적용한다.

성공한 API 응답은 Delta 작업 전에 `work/receipts/`에 원자적으로 저장한다. 적재 실패 후 같은 work 디렉터리로 재실행하면 응답을 재사용한다. 기존 full 290개와 새 성공 응답은 유료 호출을 줄이는 재현 입력이므로 삭제하지 않는다. 공급자가 처리한 뒤 응답 수신 전에 연결이 끊기는 경우까지 중복 과금 방지를 보장하지는 않는다.

Spark는 시작 시 고정 버전 재고 검사와 기본 25개 단위 적재에만 사용하고 API 대기 동안 종료한다. 적재에는 기존 Silver root MongoLease를 사용한다. 실행기 work 잠금은 같은 작업의 중복 실행을 차단하며 분산 Delta 쓰기 잠금을 대신하지 않는다. 고정 JAR의 SHA256도 실행 전에 확인한다.

`--max-api-calls 1`은 신규 호출 1회 검증용, 생략 또는 0은 시작 시 확인한 이미지 목록의 완료 또는 첫 429까지 처리한다. 기본 속도는 분당 10회이고 토큰량에 따른 TPM 충족을 보장하지 않는다. 첫 429에서 자동 재시도·키 교체를 하지 않고 앞선 성공분을 적재한 뒤 종료 코드 75를 반환한다. `Retry-After`가 있으면 다음 실행도 해당 시간을 존중한다. 429는 RPM·TPM·RPD 중 하나의 제한일 수 있어 하루 한도 소진으로 단정하지 않는다.

`--plan`은 API 키를 읽거나 API를 호출하지 않고 현재 Delta 완료 수·Garage 원본 수·기존 결과와 원본 체크섬 일치 수를 보여준다. 계획의 일치 수는 전처리 대조 전 후보 수이며 실행 시 최종 확인한다. 업로드 중인 새 이미지는 다음 실행의 목록에서 처리한다. 실행 종료가 MySQL 등록·인덱스 활성화·웹 추천 배포 완료를 의미하지 않는다.

2026-10-19 배포 위치는 Spark Master의 `/var/lib/pj3/product-pipeline/spark/embedding-service`다. 소스 72파일의 개별 SHA256 manifest를 만들고 release `e7117955497d6684d010321d2ed51144980010c9d3d00a4ebfbf07c2a9605c88`에 고정했다. `current`는 해당 release를 가리키며 기존 Spark venv를 사용한다. 이전 release·재사용 JSONL은 보존했다. 별도 패키지 설치·GPU·MySQL 변경은 없었다. 실제 접속 설정과 API 키는 Git에 포함하지 않는다.

API 호출 없는 상태 확인:

```powershell
ssh -t pj3-spark-master 'sudo -u pj3-spark -- /var/lib/pj3/product-pipeline/spark/embedding-service/run --plan'
```

현재 이미지 목록 완료 또는 첫 429까지 실행한다. 성공분과 재사용 입력을 같은 work 디렉터리에서 이어가며, SSH 터미널을 유지한다. 일일 한도 소진까지 자동 재시도하는 명령은 아니다.

```powershell
ssh -t pj3-spark-master 'sudo -u pj3-spark -- /var/lib/pj3/product-pipeline/spark/embedding-service/run --requests-per-minute 10 --commit-every 25'
```

실제 신규 시험 원본 checksum은 `0001f8751b56ab8ec3b1153bd8c6b8a1ec45bb53d25f2b1d3581e202c4c0ea6c`이다. 별도 Spark 재조회에서 행의 ID/hash·차원·L2를 검사했다. 이 시험은 MySQL 상품 대응과 추천 준비 상태를 승인한 시험이 아니다.

합성 데이터로 MySQL session read-only/rollback/TLS 설정, Delta ID/hash·유한값/L2, 이미지 원본 checksum·고정 벡터 참조, 초기 준비의 순환 의존 방지, 승인/만료/철회·인덱스 변경 차단, 기존 CPU 추천 실행과 현재 링크 연결을 검증한다. 실패 build의 mmap도 닫고 임시 디렉터리를 정리한다.

입력 해석/질의 임베딩/선택 생성 제공처는 기존 API를 유지한다. 새 광고 서버 HTTP 서비스 분리, 운영 계정 생성·DB 등록/활성화, Kafka 임베딩 완료 이벤트 자동 연계, 업무 Gold 재평가 입력 공급, 대량 인덱스의 Garage 업로드·배포 자동화, 운영 추천 부하 검증까지 완료한 것은 아니다. 현재 코드는 배치 snapshot 인계와 기존 웹/워커 연결 경로를 준비한 단계다.
