# 수집기 설치와 정책 4 전환 (NiFi 호스트)

`collector_deploy.py`는 NiFi 호스트(`pj3-nifi`)에서 root로 실행하는 단일 스크립트다. 크롤러 릴리스를 설치하고, 기존 v1 제어 파일(contract_version 1)로 도는 수집기를 크롤러 정책 4 실행기(contract_version 2, `collector_launcher.py tick`)로 옮긴다. 바꾸는 명령(`install`, `swap`, `nifi-update`, `rollback`, `set-enabled`)은 `config/.deploy.lock`으로 한 번에 하나만 돈다(`DEPLOY_BUSY`). 하위 명령마다 JSON 한 줄을 출력하고, 거부는 `status: REFUSED`와 `reason`, 종료 코드 2로 알린다. 같은 명령을 다시 실행해도 안전하다.

## 출처

v1 `src/data_pipeline/docs/server_setup/`(기준 커밋 `710c54a`, 두 파일의 마지막 변경 `fd4813d`)에서 옮겼다. v1 파일은 고치지 않았다.

| v1 파일 | 옮긴 곳 |
| --- | --- |
| `pipeline_collector_install.py` (AnsibleModule) | `install`: sha256 확인, 아카이브 경로 검사, `releases/<sha256>` 추출과 권한, venv와 pip, `--check` |
| `pipeline_nifi_collector.py` | `Nifi`: 같은 mTLS 인증서(`/etc/pj3-secrets/nifi/`), 프록시 없음, 버전 2.12.0 확인, `danawa-collector` 그룹에서 처리기 찾기 |
| `danawa_collector_launcher.py` | 옮기지 않았다. 새 실행기는 릴리스의 `commerce_crawler/deploy/collector_launcher.py`다. 되돌리기용 v1 실행기는 서버 파일을 `swap`이 백업해 쓴다 |

v1과 다른 점: 아카이브 최상위 폴더가 `commerce_crawler/`(기본값, `--prefix`로 변경)이고, 실행기를 릴리스에서 설치하며, 제어 파일은 contract 2다. 기존 v2 제어 파일은 설치 경로 키(`source`, `source_commit`, `python`, `categories`)만 바꾸고 운영자 값을 유지한다. 제어 파일이 이미 있으면 수집 잠금을 모두 쥔 채로 설치하고, 누가 쥐고 있으면 venv를 건드리기 전에 `INSTALL_WHILE_COLLECTING:<잠금>`으로 멈춘다.

## 경로

| 항목 | 경로 |
| --- | --- |
| 아카이브 | `/var/tmp/pj3-collector-source.tar` |
| 릴리스 | `/opt/pj3/danawa-collector/releases/<sha256>/commerce_crawler` |
| 실행기 | `/opt/pj3/danawa-collector/collector_launcher.py` |
| 제어 파일 | `/var/lib/pj3/product-pipeline/nifi/collector/config/collector-control.json` |
| 전환 준비·백업 | `.../collector/config/transition/` (`collector-control.next.json`, `collector_launcher.next.py`, `*.v1.*`, `nifi-processor.v1.json`) |
| 멈춤 표시 | `.../collector/HOLD` (크롤러 실행기가 새 실행과 재개를 하지 않음) |

## 전환 절차 (v1 → v2)

먼저 손으로 할 일: 페이지네이션 템플릿(`config/danawa_pagination.local.json`, v1에서 이어받는 경우 v1 제어 파일의 `pagination_template` 경로)은 릴리스에 들어 있지 않다. 기존 호스트에서 복사하거나 운영자가 브라우저에서 캡처해 `pj3-nifi` 소유 0600으로 둔다. 없으면 `install`과 `swap`은 아무 파일도 쓰지 않고 `PAGINATION_TEMPLATE_MISSING`으로 멈춘다.

제어 노드에서 `ansible pj3-nifi -b -m script -a "collector_deploy.py <명령>"` 형식으로 한 단계씩 실행하고, 각 줄의 `status`를 확인한 뒤 다음으로 넘어간다.

1. `plan`으로 처리기 상태를 보고, 돌고 있으면 `nifi-stop`으로 멈춘다(아래 3의 이유). 아카이브를 `/var/tmp/pj3-collector-source.tar`로 올리고 `install --sha256 <sha256> --commit <커밋>`을 실행한다. v1 제어 파일이 있으면 운영 파일은 그대로 두고 `transition/`에 v2 제어 파일과 실행기를 준비한 뒤 `--check`로 확인한다. 기대값은 `TRANSITION_PENDING`이다. 새 제어 파일은 `enabled: false`, `image_store_config: null`이고, v1의 `output`, `workers`, `listing_interval`, `interval`, `pagination_template`을 이어받는다.
2. `plan`: 읽기만 한다. 제어 파일 버전, HOLD, 잠금, 준비 파일, 처리기 설정을 본다.
3. `hold`: `HOLD_SET` 또는 `HOLD_EXISTS`. 처리기는 1에서 멈춘 상태여야 한다(`nifi-stop`은 `STOP_REQUESTED` 뒤 `plan`에서 STOPPED·활성 스레드 0 확인). v1 실행기는 HOLD를 보지 않고 제어 파일을 읽은 뒤에 잠금을 잡으므로, `swap`과 기존 수집기 위의 `install`은 처리기가 멈춰 있어야 진행한다(`NIFI_PROCESSOR_RUNNING`).
4. `check-idle`: `IDLE`이어야 한다. `COLLECTOR_BUSY:<잠금>`이면 수집이 끝나거나 멈출 때까지 기다린다. v1 수집은 `<output>/../collector.lock`(기본 `<root>/collector.lock`), v2는 `launcher/supervisor.lock`, `launcher/tick.lock`, `<runs>/.collection.lock`을 본다.
5. `swap`: HOLD를 확인하고 위 네 잠금을 모두 쥔 채로(HOLD를 보지 않는 v1 실행기도 그동안 시작하지 못한다), v1 제어 파일과 실행기를 한 번만 백업한 뒤 v2 파일로 원자적으로 바꾼다. 이전 전환·되돌리기에서 남은 백업이 현재 v1과 다르면 `V1_BACKUP_DIFFERS`로 멈추므로, `transition/`의 `*.v1.*`을 다른 곳으로 옮긴 뒤 다시 실행한다. 실행기만 바뀌고 멈춘 경우(제어 파일은 아직 v1 백업과 같음)는 다시 실행하면 남은 교체만 마친다. `SWAPPED`, 다시 실행하면 `ALREADY_SWAPPED`.
6. `nifi-update`: 처리기가 STOPPED이고 활성 스레드가 0이어야 한다. 현재 설정이 v1 등록값(1440 min, venv python, `collector_launcher.py`)과 정확히 같을 때만 그 값을 `nifi-processor.v1.json`에 남기고, 읽은 revision으로 `PUT /processors/{id}`를 보내 `60 min`, `/opt/pj3/danawa-collector/collector_launcher.py;tick`으로 바꾼다. 처리기는 시작하지 않는다. `UPDATED_STOPPED`, 다시 실행하면 `EXISTING_MATCH`. 그사이 누가 바꿨으면 `NIFI_REVISION_CONFLICT`이므로 `plan`으로 확인하고 다시 실행한다.
7. `verify`: 설치된 실행기의 `--check`가 `CONFIGURED`, `status`가 `OK`이고 감독·수집 프로세스가 없으며 처리기 설정이 계획과 같아야 한다.
8. `release-hold`: `verify`를 다시 통과한 뒤 HOLD를 지운다. `HOLD_RELEASED`.
9. 수집을 켤 때: `set-enabled true`, 처리기 시작을 요청받았을 때만 `nifi-start`(HOLD가 없고 처리기 설정이 계획과 같으며 VALID여야 한다).

이후 tick 결과는 실행기 `status`와 `launcher/last.json`, `logs/`에서 본다.

## 되돌리기

1. `hold`, 수집 중이면 `stop`(크롤러 실행기 명령) 뒤 `check-idle`.
2. `rollback`: 수집 잠금을 모두 쥐고 처리기가 STOPPED·활성 스레드 0인지 확인한 뒤(이미 v1 값이어도), 제어 파일과 실행기가 각각 이번 전환이 설치한 v2(제어 파일은 `enabled`만 달라도 됨)이거나 이미 백업과 같을 때만 진행한다. 그 뒤 누가 고쳤으면 `ROLLBACK_TARGET_CHANGED:<control|launcher>`로 멈춘다. 그다음 먼저 처리기가 v2 설정이면 `nifi-processor.v1.json`의 값으로 revision을 확인해 되돌리고, 그다음 백업한 v1 제어 파일과 실행기를 원자적으로 되돌린다. 처리기 id가 백업과 다르거나(`NIFI_PROCESSOR_REPLACED`), v1도 v2도 아닌 값이거나 revision이 어긋나면 파일을 건드리지 않고 멈춘다(`NIFI_EXISTING_FLOW_DIFFERS`, `NIFI_REVISION_CONFLICT`). `ROLLED_BACK`, 다시 실행하면 `ALREADY_V1`.
3. HOLD는 남는다. v1 실행기는 HOLD를 보지 않으므로 v1 상태를 확인한 뒤 손으로 지운다.

## 새 릴리스 설치 (전환 이후)

`install`만 실행한다. 제어 파일이 v2면 설치 경로 키만 바꾸고 `--check`로 확인한다. `categories`는 새 릴리스의 `commerce_crawler/config/danawa_categories_71.json`을 가리킨다. 크롤러는 이 고정 옵션을 파일 내용의 sha256으로 비교하므로, 내용이 같으면 경로만 바뀌어도 `fixed_options_changed`가 되지 않는다.

## 시험

```powershell
python -B -m unittest src/data_pipeline_v2/tests/test_collector_deploy_unit.py -v
```

임시 폴더, 가짜 실행기 호출, 가짜 NiFi REST만 쓴다. venv·pip·서버·네트워크를 쓰지 않는다.
