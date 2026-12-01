# upbit-stream-pipeline

업비트 실시간 체결 데이터를 수집해 Redpanda(Kafka 호환)를 거쳐 ClickHouse에 적재하는 스트리밍 파이프라인입니다.
수집 중 연결 끊김, Consumer 장애, 중복 처리 상황에서 데이터를 잃지 않고 결과를 일관되게 유지하는 것에 초점을 맞췄습니다.

## 구성

```mermaid
flowchart LR
    U[업비트 WebSocket] --> P[Producer]
    P --> R[(Redpanda<br/>upbit.trade.v1)]
    R --> C[Consumer]
    C -->|정상| CH[(ClickHouse<br/>raw_trades)]
    C -->|검증 실패| D[(Redpanda<br/>upbit.trade.dlq)]
    CH --> S[dbt stg_trades<br/>중복 제거 뷰]
    S --> M[dbt mart_candles_1m<br/>1분 봉]
    A[Airflow<br/>매일 01:00 dbt run, test] -.-> S
    A -.-> M
```

| 구성 요소 | 역할 |
|---|---|
| Producer (`producer.py`) | 체결 수신, 수신 시각 추가, 종목 코드를 키로 토픽에 적재 |
| Redpanda | 수집과 적재를 분리하는 버퍼. 7일간 메시지 보관 |
| Consumer (`consumer.py`) | 500건 또는 2초 단위로 모아 ClickHouse에 적재 |
| ClickHouse | `ReplacingMergeTree`로 중복 제거, 원본(raw) 테이블 보관 |
| dbt | `raw_trades`를 정제(`stg_trades`)하고 1분 봉(`mart_candles_1m`)을 만들며, 테스트 10개로 검증 |
| Airflow | 매일 01:00에 `dbt run`, `dbt test`를 순서대로 실행 |

## 기술 스택

Python 3.12, websocket-client, confluent-kafka, clickhouse-connect, Redpanda, ClickHouse, dbt(dbt-core, dbt-clickhouse), Airflow, Docker Compose

## 실행 방법

```bash
python3.12 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
docker compose up -d --build   # Redpanda, ClickHouse, Airflow (첫 실행 시 sql/001_init.sql로 테이블 자동 생성)
docker exec -it redpanda rpk topic create upbit.trade.v1 -p 3
docker exec -it redpanda rpk topic create upbit.trade.dlq -p 1
python producer.py            # 터미널 1
python consumer.py            # 터미널 2
```

dbt 수동 실행
```bash
cd dbt && dbt run --profiles-dir . && dbt test --profiles-dir .
```

## 데이터 품질 규칙

Consumer가 ClickHouse에 넣기 전에 다음을 검사합니다. 통과하지 못한 메시지는 버리지 않고 `upbit.trade.dlq` 토픽에 원본, 실패 이유, 원래 위치(토픽, 파티션, 오프셋)와 함께 보관합니다.

| 규칙 | 위반 시 |
|---|---|
| JSON 객체 형식이고 필수 필드가 모두 있다 | DLQ |
| `trade_price`, `trade_volume`이 0보다 크다 | DLQ |
| `ask_bid`가 ASK 또는 BID다 | DLQ |
| `sequential_id`가 0보다 크다 | DLQ |

커밋 순서는 ClickHouse 저장, DLQ 전송 확인, 오프셋 커밋입니다. DLQ 전송이 실패하면 커밋하지 않고 종료해서, 재시작 시 같은 구간을 다시 처리합니다.

## 변환 (dbt)

| 모델 | 종류 | 내용 |
|---|---|---|
| `stg_trades` | view | `FINAL`로 중복 제거, 한국 시간과 체결 금액, 수집 지연(`ingest_delay_ms`) 추가 |
| `mart_candles_1m` | table | 종목별 1분 봉(시가, 고가, 저가, 종가, 거래량, 체결 수, 매수/매도 거래량) |

`dbt test` 10개: 필수 컬럼 `not_null`, `ask_bid` 허용값, 중복 키 없음, 가격과 수량 양수, 봉의 고가와 저가 정합성.

![dbt 계보](docs/images/lineage.png)


## 스케줄링 (Airflow)

`upbit_dbt_daily` DAG가 매일 01:00(한국 시간)에 `dbt run`, `dbt test`를 순서대로 실행합니다.
테스트가 실패하면 DAG 실행이 실패로 표시됩니다.
dbt는 Airflow의 패키지와 충돌하지 않도록 이미지 안의 별도 가상환경에 설치했습니다.

http://localhost:8080 에서 확인할 수 있고, 로컬 개발용 설정(`airflow standalone`, 인증 생략)입니다.

## 설계 결정
 
| 결정 | 이유 |
|---|---|
| 종목 코드를 메시지 키로 사용 | 같은 종목은 같은 파티션에 쌓여 종목별 순서가 유지된다 |
| INSERT 성공 후에 오프셋 커밋 | 중간에 죽어도 데이터가 사라지지 않는다 (at-least-once) |
| `ReplacingMergeTree`, 키 `(market, sequential_id)` | 재처리로 생기는 중복을 저장 단계에서 제거한다 (멱등 적재) |
| 금액과 수량을 `Decimal(18,8)`로 저장 | float은 `8.878e-05`처럼 오차를 낼 수 있다 |
| 시각은 UTC로 저장 | 표시할 때만 한국 시간으로 변환한다 |
| 수신 시각(`_received_at`)을 함께 저장 | 체결 시각과 비교해 수집 지연을 측정할 수 있다 |

`sequential_id`는 체결마다 고유하지만 순서는 보장되지 않는다고 업비트 문서에 명시되어 있어, 정렬이 아니라 중복 판별에만 사용합니다.

## 장애 실험

### 1. 같은 구간 재처리 (중복 적재)
Consumer 그룹의 오프셋을 처음으로 되돌려 3,705건을 다시 적재했습니다.

| 시점 | 전체 행 수 | `FINAL` 기준 행 수 |
|---|---|---|
| 실험 전 | 3,705 | 3,705 |
| 재적재 직후 | 4,910 | 3,705 |
| `OPTIMIZE ... FINAL` 후 | 3,705 | 3,705 |

중복은 백그라운드 병합 때 제거되므로 병합 전에는 전체 행 수가 늘어나 보이고, `FINAL`로 읽으면 항상 원래 건수입니다.

### 2. Consumer 강제 종료 후 재시작
Producer가 도는 상태에서 Consumer를 `kill -9`로 종료했다가 다시 실행했습니다.
SIGKILL은 프로세스가 정리 작업을 할 수 없어서, 메모리에 모아 둔 배치도 저장되지 않고 사라집니다.

| 시점 | 책갈피(오프셋) | 토픽 끝 | LAG |
|---|---|---|---|
| 강제 종료 직후 | 4,004 | 4,168 | 164 |
| 재시작 후 | 5,881 | 5,881 | 0 |

최종 결과는 토픽 5,881건, ClickHouse 전체 행 수 5,881건, `FINAL` 기준 5,881건으로 모두 같았습니다.
누락은 없었고 중복 행도 관찰되지 않았습니다.
Consumer가 없는 동안에도 데이터는 토픽에 쌓였습니다. 저장되지 않은 배치는 책갈피가 꽂히기 전이므로 재시작 후 다시 읽히는 구조이고, 이번 실험에서는 최종 건수가 모두 일치했습니다.
저장은 됐지만 책갈피를 못 꽂은 경우의 중복은 실험 1에서 확인했습니다.


### 3. WebSocket 연결 끊김
- 네트워크를 끊었을 때 ping 응답 없음으로 감지하고, 재연결 간격이 1, 2, 4, 8, 16, 30, 30초로 늘어난 뒤 복구되었습니다.
- 서버 측에서 연결을 닫는 경우(종료 코드 1002)에도 1초 후 자동으로 재연결되었습니다.

### 4. 불량 메시지 주입
잘못된 메시지 4건(JSON 아님, 필수 필드 누락, 음수 가격, 허용되지 않는 `ask_bid`)을 토픽에 직접 넣었습니다.
4건 모두 이유와 원본 위치가 담긴 채 DLQ로 이동했고, ClickHouse 건수(5,881건)는 변하지 않았습니다.
정상 데이터가 없는 배치에서도 오프셋이 정상적으로 커밋되었습니다.

## 처리량 측정

합성 체결 데이터 420,000건(5개 종목, 파티션 3개)을 `upbit.trade.bench` 토픽에 넣고, Consumer가 `bench_trades` 테이블에 적재하는 속도를 쟀습니다. 측정 환경은 맥북 한 대의 Docker Desktop, Python 단일 프로세스, 단일 노드 Redpanda와 ClickHouse입니다.

| 구간 | 조건 | 처리량 |
|---|---|---|
| Producer 전송 | 20만 건, `acks=all`, 멱등성 켬 | 초당 약 21만~22만 건 |
| Consumer 적재 | 배치 500건 | 초당 약 6,300건 |
| Consumer 적재 | 배치 5,000건 | 초당 약 45,000건 |

- 배치를 500건에서 5,000건으로 키우자 처리량이 약 7배 올랐습니다. INSERT 횟수가 줄어 요청 비용과 데이터 조각 생성이 줄어든 효과로 봅니다.
- 이 구성에서는 Consumer가 병목입니다. 더 올리려면 배치를 더 키우거나, 파티션 수만큼 Consumer를 병렬로 띄우는 방법이 있고, 아직 시도하지 않았습니다.
- 적재 후 `bench_trades`의 건수는 420,000건으로 일치했고 DLQ는 0건이었습니다.
- 실제 업비트 데이터는 합성 데이터보다 훨씬 낮은 속도로 들어오므로, 기본 배치 크기는 500건입니다.

## 한계와 알려진 사항

- 업비트 WebSocket은 놓친 데이터를 다시 보내주지 않아, 끊긴 동안의 체결은 수집되지 않습니다.
- Redpanda는 단일 노드라 복제본이 없습니다. 개발 환경 기준입니다.
- Airflow는 단일 컨테이너(SQLite) 개발 구성이라, 컨테이너를 새로 만들면 실행 이력이 초기화됩니다.
- 현재 수집 종목은 KRW-BTC 하나입니다. 처리량은 합성 데이터로만 측정했고, 여러 종목을 실제로 수집하는 상태에서는 측정하지 않았습니다.

## 예정

- 과거 구간 백필(재적재)
- 수집 종목 확대
- Grafana 대시보드

## 참고

업비트 Open API 이용약관에 따라 원본 시세 데이터는 저장소에 포함하지 않습니다.