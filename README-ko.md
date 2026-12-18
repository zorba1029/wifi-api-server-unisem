# api-server

![시스템 전체 아키텍처](docs/images/architecture-ko.svg)

*시스템 전체 아키텍처 — 이 프로젝트를 강조 표시했다.*

이스탄불 메트로버스 WiFi 승객 흐름 분석 시스템의 지원 서버이다. WiFi 센서가 주기적으로 보내는 상태 보고를 받아 기록하고, 센서별 동작 설정값을 응답한다. 또한 collector-stations가 필요로 하는 센서-역 매핑을 제공한다. 분석 결과를 조회하는 기능은 없다.

English: [README.md](README.md)

> **프로젝트 상태.** 이 시스템은 PoC/Trial 목적으로 개발되었으며 상용으로 사용되지는 않았다. WiFi 센서가 감지한 단말 수가 실제 스마트폰 수의 1/2에도 미치지 못했기 때문이다. 분석 알고리즘은 유용했으나 센서가 충분하고 유효한 수준의 데이터를 수집하지 못했다.

## 시스템에서의 위치

![시스템에서 이 프로젝트의 위치](docs/images/position-ko.svg)

```
WiFi 센서 ──▶ http-receiver ──프록시──▶ api-server ◀──10분마다 HTTP GET── collector-stations
                                            │
                                            ▼
                                 metro_istanbul DB
                                 (SENSOR, STATION, SensorStatus, statusReport)
```

api-server는 주 데이터 경로(센서 → Kafka → collector → Kafka → analyzer → DB) 밖에 있다. 그러나 collector는 api-server가 제공하는 매핑이 없으면 메시지를 처리하지 못한다.

### 전체 프로젝트 리스트

이 시스템은 아래와 같이 4개의 프로젝트로 구성되어 있다.

| 순서 | 프로젝트 | 기술 | 역할 | GitHub |
|---|---|---|---|---|
| 1 | http-receiver | Node.js · Express | 센서 이벤트를 HTTP로 수신하여 Kafka에 적재 | [zorba1029/wifi-receiver-unisem](https://github.com/zorba1029/wifi-receiver-unisem) |
| 2 | collector-stations | Scala · Akka · Redis | 레코드를 분해·보강·중복 제거하여 다시 Kafka에 적재 | [zorba1029/wifi-collector-unisem](https://github.com/zorba1029/wifi-collector-unisem) |
| 3 | analyzer | Scala · Akka · Quartz | 방문·이동 통계를 계산하여 DB에 저장 | [zorba1029/wifi-analyzer-unisem](https://github.com/zorba1029/wifi-analyzer-unisem) |
| 4 | **api-server** (이 프로젝트) | Scala · Akka HTTP | 센서 상태 보고를 수신하고 센서-역 매핑을 제공 | [zorba1029/wifi-api-server-unisem](https://github.com/zorba1029/wifi-api-server-unisem) |

데이터는 1 → 2 → 3 순서로 흐르며, 4는 센서 상태 보고와 매핑 제공을 맡는 지원 서버이다.

## 기술 스택

Scala 2.12.0, sbt 1.0.4, Akka 2.5.11, Akka HTTP 10.1.0(`HttpApp`), spray-json, HikariCP 2.7.5, MariaDB Connector/J, Logback.

## 엔드포인트

| 메서드와 경로 | 호출자 | 동작 |
|---|---|---|
| `POST /StatusReport` | 센서(http-receiver 경유) | 보고를 기록하고 센서 상태 행을 갱신한 뒤, 보고 주기와 최소 RSSI를 응답 |
| `POST /StatusMessage` | 센서(http-receiver 경유) | 본문을 로그에 남기고 `{"status":"ok"}` 응답 |
| `GET /StationLayoutInfo` | collector-stations | `SENSOR` 테이블 전체 |
| `GET /StationIdNameList` | collector-stations | `STATION` 테이블 전체 |

### `POST /StatusReport`

본문은 폼 인코딩 문자열이며 여섯 항목이 모두 있어야 한다.

```text
id=2804&pass=2804&uptime=866593&wifiEvents=1568&wifiDevices=53&version=4.2
```

처리 순서:

1. `statusReport`에 (시각, uptime, wifiEvents, wifiDevices, 센서 ID)를 INSERT하고 1시간이 지난 행을 삭제한다.
2. `SensorStatus`에서 `seq`가 센서 ID인 행의 최종 보고 시각, 클라이언트 IP, 감지 단말 수를 갱신한다.
3. 같은 행의 `ReportInt`, `PowerMin`을 읽어 응답한다.

```json
{ "status": "ok", "Interval": "100", "Rssi": "-100" }
```

따라서 DB의 `ReportInt`, `PowerMin`을 바꾸면 센서의 보고 주기와 감도 임계값을 원격으로 조정할 수 있다.

### 매핑 엔드포인트

```json
[ { "sensorID": "101", "sensorType": "T", "stationID": "1" } ]
```

```json
[ { "stationID": "1", "stationName": "Sogutlucesme" } ]
```

`sensorType`은 게이트 센서가 `T`, 플랫폼 센서가 `P`이다.

## 구조

각 경로는 `MetrobusApiService` 액터 풀(10개)에 `ask`(제한 시간 5초)로 요청을 넘긴다. 액터는 `dbi/DBI.scala`의 JDBC 함수를 호출한다. 제한 시간을 넘기면 HTTP 408과 실패 본문을 응답한다.

## 설정

`application.conf`:

| 항목 | 의미 |
|---|---|
| `server-ip`, `server-port` | 수신 주소(저장소 값 0.0.0.0:9000) |
| `timezone_delta` | 보고 시각 계산 시 서버 시각에 더할 시간 |
| `mariaDB.db.url`, `user`, `password` | DB 접속 정보(`metro_istanbul`) |

커넥션 풀 크기는 코드에 고정되어 있다(최소 5, 최대 20). 테이블은 이 프로그램이 생성하지 않으며, 정의는 `DBI.scala`의 주석에 남아 있다.

## 빌드와 실행

```bash
sbt assembly
```

```bash
java -Dconfig.file=myconf.conf -cp target/scala-2.12/metrobus-api-service.jar com.unisem.metrobus.api.receiver.MetrobusApiServiceMain
```

collector-stations보다 먼저 실행해야 한다. 로그는 `logs/apiserver.log`에 기록된다.

## 알려진 문제

- 센서 비밀번호(`pass`)를 받지만 검증하지 않는다. 포트에 접근할 수 있으면 누구나 `SensorStatus`를 갱신할 수 있다.
- `/StatusReport` 본문에 필수 항목이 없거나 `=`이 없는 항목이 있으면 예외가 발생한다.
- `statusReport`의 키가 (초 단위 시각, 센서 ID)이므로 같은 센서가 1초 안에 두 번 보고하면 두 번째 INSERT는 실패한다.
- `build.sbt`에 사용하지 않는 Slick, Jedis 의존성이 있고 `mainClass`에 패키지 이름이 빠져 있다.
- `common/IncomingWifiData.scala`는 이전 `/EventReceiver` 경로의 잔재로 사용되지 않는다.
- `application.conf`에 DB 비밀번호가 평문으로 들어 있다.

## 더 읽을 문서

[ARCHITECTURE-ko.md](ARCHITECTURE-ko.md): 시스템 전체 구조(1~4절)와 이 프로젝트의 상세(5절). 영문판은 [ARCHITECTURE.md](ARCHITECTURE.md)이다.
