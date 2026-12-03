# Batch Flow Example

예약 요청을 두 워커에 분산하고, 접수한 작업을 공유 MySQL에 저장해 실행하는 예제입니다. 포크한 뒤 Docker Compose로 기동해 정상 처리, 중복 접수, 작업 실패, 워커 중단을 재현할 수 있습니다. Java 21과 Spring Boot를 쓰며 예제 작업은 고정 데이터로 실행됩니다.

## 빠른 시작

Docker와 `up --wait`를 지원하는 Docker Compose가 필요합니다. 자동 검증 스크립트에는 Python 3이 필요합니다. 예제 API는 `127.0.0.1:8080`에 열립니다.

```bash
docker compose up -d --build --wait --wait-timeout 180
curl -fsS http://127.0.0.1:8080/readyz
python3 scripts/smoke.py
```

자동 스케줄러는 기본적으로 켜집니다. 요약은 매분 5초, 피드 처리는 3분마다 35초에 요청합니다. 수동 검증만 하려면 `SCHEDULER_ENABLED=false docker compose up -d --build --wait --wait-timeout 180`으로 시작합니다. 포트를 바꿨다면 스크립트에도 `--url http://127.0.0.1:새포트`를 넘깁니다. 설정을 계속 쓰려면 `.env.example`을 `.env`로 복사해 필요한 값만 변경합니다.

### 직접 요청 보내기

```bash
body='{"job":"DAILY_SUMMARY","scheduledAt":"2025-01-01T00:00:00Z","workSeconds":2}'
curl -i http://127.0.0.1:8080/api/runs \
  -H 'Content-Type: application/json' -d "$body"

# 같은 요청을 다시 보내 기존 runId를 얻습니다.
run_id=$(curl -fsS http://127.0.0.1:8080/api/runs -H 'Content-Type: application/json' -d "$body" \
  | python3 -c 'import json,sys; print(json.load(sys.stdin)["runId"])')
curl -fsS "http://127.0.0.1:8080/api/runs/$run_id"
```

`scheduledAt`은 작업의 예정 시각을 나타내는 키입니다. 미래 시각을 넣어도 접수된 작업은 즉시 대기열에 들어갑니다. 재현 예시의 과거 시각은 자동 스케줄과 겹치지 않도록 정했습니다. 같은 작업명과 예정 시각으로 같은 내용을 보내면 기존 `runId`가 돌아옵니다. 그 시각에 `workSeconds`나 결과 설정을 바꿔 보내면 `409`를 반환합니다.

| 응답 | 의미 |
| --- | --- |
| `202` | MySQL에 신규 접수 |
| `200` | 기존 접수 또는 상태 조회 성공 |
| `400` | 요청 데이터 오류 |
| `404` | 조회한 작업 없음 |
| `409` | 동일 작업·시각에 다른 실행 설정이 접수됨 |
| `502 ACCEPTANCE_UNKNOWN` | 워커로 전달을 시도했으나 접수 결과를 확인하지 못함 |
| `503 NO_READY_WORKER` | 전달할 준비가 된 워커가 없어 접수하지 못함 |

상태 응답의 `acceptedBy`는 접수를 기록한 워커, `claimedBy`는 실행권을 가져간 워커입니다. 예제 작업은 `DAILY_SUMMARY`의 합계와 `FEED_IMPORT`의 고유 항목 수를 `result`에 남깁니다. `outcome: "FAILURE"`는 의도적으로 실패를 재현합니다. 단일 작업이 워커를 점유하는 시간은 `workSeconds`로 0~60초까지 지정할 수 있습니다.

## 배치 흐름

```mermaid
sequenceDiagram
    participant S as 스케줄러 또는 API 호출자
    participant G as 게이트웨이
    participant W as 준비 상태인 워커 A 또는 B
    participant D as 공유 MySQL
    participant X as 실행권을 획득한 워커
    S->>G: POST /api/runs · 작업과 예정 시각
    G->>W: 준비 상태를 통과한 워커 한 곳에 전달
    W->>D: 작업명과 예정 시각으로 접수
    W-->>G: runId
    G-->>S: 202 신규 또는 200 기존
    X->>D: 대기 건 선점 · RUNNING
    X->>D: 실행 중 임대 갱신
    X->>D: 결과와 최종 상태 저장
    S->>G: GET /api/runs/{runId}
    G->>W: 상태 조회 전달
    W->>D: 공용 상태 조회
    W-->>G: 작업 상태와 결과
    G-->>S: 작업 상태와 결과
```

세 역할은 같은 JAR를 `scheduler`, `gateway`, `worker` 프로필로 띄웁니다. [스케줄러](src/main/java/example/batchflow/DispatchScheduler.java)는 실패를 로그에 기록합니다. [게이트웨이](src/main/java/example/batchflow/GatewayController.java)는 [준비 상태](src/main/java/example/batchflow/WorkerFleet.java)를 주기적으로 확인하고 정상 워커에 순서대로 접수를 전달합니다. [실행 워커](src/main/java/example/batchflow/BatchWorker.java)는 [공유 큐](src/main/java/example/batchflow/RunStore.java)에서 작업을 한 건씩 가져갑니다. `SELECT … FOR UPDATE SKIP LOCKED`와 `RUNNING` 전환은 같은 트랜잭션 안에서 처리하므로 두 워커가 서로 다른 대기 건을 잡을 수 있습니다.

```mermaid
stateDiagram-v2
    [*] --> QUEUED: MySQL 접수
    QUEUED --> RUNNING: 워커 선점
    RUNNING --> RUNNING: 임대 갱신
    RUNNING --> SUCCEEDED: 결과 저장
    RUNNING --> FAILED: 실행 실패 기록
    RUNNING --> REVIEW: 임대 만료
```

임대는 12초이며 실행 중에는 3초 간격으로 갱신합니다. 워커가 사라지면 남은 워커가 만료된 실행을 `REVIEW`로 옮깁니다. 만료된 워커의 임대나 완료 결과는 토큰과 만료 시각으로 차단합니다. 대기 건과 결과는 MySQL 볼륨에 남습니다.

## 실패 사례 재현

```bash
python3 scripts/smoke.py --failure-lab
docker compose logs scheduler worker-a worker-b
```

이 검증은 예제 워커 한 대를 실행 중에 강제 종료합니다. 남은 워커가 새 작업을 처리하고 중단된 실행이 `REVIEW`로 남는지 확인합니다. 이어서 대기 건을 만든 뒤 두 워커를 내려 `503`을 확인하고, 다시 시작했을 때 대기 건이 완료되는지 확인합니다. 작업을 돌리고 있는 공유 환경에서는 기본 검증인 `python3 scripts/smoke.py`를 사용합니다.

| 로그 또는 상태 | 확인할 기록 |
| --- | --- |
| `REJECTED` | 스케줄러가 접수 거절을 확인했습니다. 예정 시각과 오류 코드가 로그에 남습니다. |
| `ACCEPTANCE_UNKNOWN` | 접수 여부가 불명확합니다. 로그의 작업명과 예정 시각으로 MySQL 접수 기록을 확인합니다. |
| `FAILED` | 접수 후 워커가 실패를 기록했습니다. `runId`로 `errorCode`를 조회합니다. |
| `REVIEW` | 실행 중 워커를 잃어 결과 확인이 필요합니다. |

게이트웨이와 스케줄러는 쓰기 요청을 자동으로 다시 보내지 않습니다. `FAILED`와 `REVIEW` 실행도 자동 재등록 대상에서 제외합니다. 스케줄러 자체가 내려가 예약 시각을 놓친 경우에는 이 예제에서 실행 기록이 생성되지 않습니다.

```sql
SET time_zone = '+00:00';
SELECT run_id, state, accepted_by, claimed_by, error_code
FROM batch_run
WHERE job = 'DAILY_SUMMARY'
  AND scheduled_at = UNIX_TIMESTAMP('2025-01-01 00:00:00');
```

예제 종료는 `docker compose down`으로 합니다. 새 데이터로 다시 시작할 때만 `docker compose down --volumes`를 사용합니다. 이 명령은 예제 MySQL 볼륨과 접수 기록을 삭제합니다.

## 포크해서 적용하기

1. [RunRequest의 작업 유형](src/main/java/example/batchflow/RunRequest.java)과 [워커의 작업 구현](src/main/java/example/batchflow/BatchWorker.java)을 교체합니다.
2. [스케줄러](src/main/java/example/batchflow/DispatchScheduler.java)에 필요한 예약을 등록합니다. 재접수 시 최초 예정 시각을 재사용해야 같은 작업으로 판단합니다.
3. 새 외부 부작용이 있다면 해당 시스템의 중복 방지 키와 `REVIEW` 복구 방식을 정합니다. 예제는 고정 데이터를 계산하고 동일 DB 행에 결과를 기록합니다.
4. Java 21에서 `./gradlew build`를 실행합니다. GitHub Actions는 [자동 검증](.github/workflows/verify.yml)으로 MySQL Compose 기동, API 동작, 워커 장애 복구를 확인합니다.

이 구성은 로컬 학습용입니다. 운영에 연결할 때는 게이트웨이 인증, 비밀 관리, DB 마이그레이션과 보존 정책을 환경에 맞게 추가합니다. 게이트웨이, DB, 스케줄러는 각각 한 대이고 워커 두 대는 같은 Docker 호스트에서 동작합니다.

참고 문서 [Spring Boot 시스템 요구사항](https://docs.spring.io/spring-boot/system-requirements.html) · [MySQL 잠금 읽기](https://dev.mysql.com/doc/refman/8.4/en/innodb-locking-reads.html) · [Docker Compose 시작 순서](https://docs.docker.com/compose/how-tos/startup-order/)
