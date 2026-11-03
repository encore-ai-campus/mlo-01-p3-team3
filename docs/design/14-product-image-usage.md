# 상품 이미지 이용 승인

2026-11-04 결정. 결정자는 프로젝트 담당(사용자)이다. 이 문서는 프로젝트 안에서 이미지를 어디까지 쓸지 정한 내부 결정이다. 저작권·약관상 허용 여부를 법적으로 판단한 것이 아니다.

## 결정

- **대상:** 다나와 수집기가 수집·검증해 상품 이미지 저장소에 저장하고, v2 게시가 `assets`·`product_images`로 연결한 상품 이미지. 사용자 업로드 이미지는 대상이 아니다.
- **승인 범위:**
  - `RECOMMENDATION`: 추천 결과에 상품 이미지를 표시하고 다나와 상품 페이지로 연결한다.
  - `EMBEDDING`: 로컬 open_clip 벡터를 만들고 검색 인덱스에 등록한다.
- **제외:** `GENERATION_REFERENCE`(생성 이미지의 참조 입력). 필요해지면 별도로 결정한다.
- **이용 조건:** 팀 프로젝트 시연 서비스 안에서만 쓴다. 이미지는 출처 상품 페이지 링크와 함께 표시한다. 이미지 변형, 재배포, 학습 데이터셋 공개는 하지 않는다.
- **재검토:** 프로젝트가 끝나거나 서비스 공개 범위가 바뀌면 다시 결정한다. 외부 공개나 상업 이용이 여기에 해당한다. 기한(`expires_at`)은 두지 않으므로 재검토는 사람이 챙긴다.

## 기록 방식

추천 어댑터는 `product_images.usage_review_json`과 `assets.usage_policy_json`이 **둘 다** 해당 범위를 승인해야 이미지를 쓴다([`approved()`](../../src/interior_recommender/catalog/server.py)). 승인 조건은 세 가지다.
- `scopes`에 해당 범위가 들어 있다.
- `decision`이 `APPROVED`다.
- `evidence_ref`가 비어 있지 않다.

`valid_from`·`expires_at`을 쓰면 시간대가 있어야 한다.

일괄 승인 값은 다음과 같다. 두 칸에 같은 형식으로 쓴다.

```json
{"workflow": "DIRECT_ETL", "review_mode": "BULK_POLICY", "policy_version": "product-image-usage-2026-11-04",
 "scopes": ["RECOMMENDATION", "EMBEDDING"], "decision": "APPROVED",
 "evidence_ref": "docs/design/14-product-image-usage.md@<이 문서를 넣은 커밋>#결정",
 "valid_from": "2026-11-04T00:00:00+09:00"}
```

### 적용 주체

v2 게시는 승인 JSON을 행을 처음 만들 때만 쓴다. 완료한 게시 계획은 다시 실행해도 건너뛴다. 그래서 게시 코드로는 기존 행을 갱신할 수 없다. 일괄 승인은 게시와 분리한 **이미지 이용 정책 적용 작업**이 쓴다. 이 작업은 서비스 담당의 결정을 대신 적용한다는 예외다. 게시가 사용자·검수 원장을 수정하지 않는다는 원칙([게시 필드 계약](13-gold-mysql-publication.md))은 그대로 유지한다.

- **갱신 대상:** 현재 값이 게시 자리표시값(`review_required:false`, `policy_version:direct-catalog-1`)이거나 `review_mode=BULK_POLICY`이면서 `decision=APPROVED`인 행만 갱신한다. 현재 값을 조건에 넣은 조건부 UPDATE로 처리한다.
- **보존 대상:** `review_mode=OPERATOR`인 행과 `decision`이 `REVOKED`·`REJECTED`인 행은 건드리지 않는다.
- **철회 승계:** 같은 asset의 어느 연결에든 철회 기록이 있으면, 새 원천 버전의 연결에도 승인하지 않는다.
- **선행 조건:** 게시 감사 해시에서 운영자 소유 필드를 분리해야 한다. 대상은 `usage_review_json`, `usage_policy_json`, `active`, `gold_recommendation_approved`, `recommendation_ready`다. 그래야 이 작업이 값을 바꿔도 같은 게시를 재확인할 때 `SQL_SERVICE_READBACK_CHANGED`가 나지 않는다.
- **담당:** 파이프라인 v2. 2026-11-04 요청했고 수락 여부는 확정 전이다.

승인만으로 추천 후보가 생기지는 않는다. 추천 쪽 임베딩 배치가 벡터를 등록하고 인덱스를 활성화해야 한다([서버 카탈로그](../interior-recommender/server-catalog.md)). 그다음 파이프라인이 `recommendation_ready`·`gold_recommendation_approved`를 다시 평가해야 한다.

## 철회

- **개별 철회:** 운영자가 해당 행을 `review_mode=OPERATOR`, `decision=REVOKED`로 바꾸고 근거(`evidence_ref`)를 남긴다. `product_images`와 `assets` 중 철회할 단위에 맞는 쪽을 바꾼다.
- **전체 철회:** 이 문서에 철회 결정을 추가한다. 그리고 실제 행의 `decision`을 일괄 UPDATE로 `REVOKED`로 바꾼다. 문서나 `policy_version`만 바꾸면 효력이 없다. 어댑터는 JSON 값만 보기 때문이다.
- **반영 시점:** 추천 결과를 반환하거나 링크를 클릭할 때 LiveGuard가 서비스 DB를 다시 조회하면서 반영된다. 이미 사용자 화면에 나간 결과를 거슬러 지우지는 않는다. 카탈로그를 다시 export하기 전에는 철회한 이미지가 순위 계산에 들어갈 수 있고, 그 이미지가 뽑히면 해당 요청이 실패한다. 철회 뒤에는 카탈로그를 다시 export한다. 검증에 실패한 항목만 빼고 다시 순위를 매기는 처리는 추천 쪽 후속 과제다.
