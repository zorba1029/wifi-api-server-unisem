# api-server

![시스템 전체 아키텍처](docs/images/architecture-ko.svg)

*시스템 전체 아키텍처 — 이 프로젝트를 강조 표시했다.*

이스탄불 메트로버스 WiFi 승객 흐름 분석 시스템의 지원 서버이다. WiFi 센서가 주기적으로 보내는 상태 보고를 받아 기록하고, 센서별 동작 설정값을 응답한다. 또한 collector-stations가 필요로 하는 센서-역 매핑을 제공한다. 분석 결과를 조회하는 기능은 없다.

English: [README.md](README.md)

> **프로젝트 상태.** 이 시스템은 PoC/Trial 목적으로 개발되었으며 상용으로 사용되지는 않았다. WiFi 센서가 감지한 단말 수가 실제 스마트폰 수의 1/2에도 미치지 못했기 때문이다. 분석 알고리즘은 유용했으나 센서가 충분하고 유효한 수준의 데이터를 수집하지 못했다.

## 이 프로젝트의 의미

상용화에는 이르지 못했지만, 이 프로젝트는 개발자로서 나에게 매우 의미 있는 작업이었다. **동시성 모델로서의 액터(Akka)**, **함수형 프로그래밍(Scala)**, **Kafka를 사용한 분산 데이터 처리**라는 세 가지를 바탕으로, 4개의 프로그램으로 이루어진 하나의 시스템 전체를 처음부터 끝까지 혼자서 설계하고 구현했기 때문이다.

### 프로세스 안의 동시성: 액터

Scala로 작성한 세 프로그램에서는 책임 하나하나를 액터 클래스로 나누어 설계하고 구현했다. 액터는 자신의 상태를 혼자 소유하고 다른 액터와는 메시지로만 통신하므로, 잠금 없이 동시성을 다룰 수 있다.

여기에 더해 일부 컨슈머는 같은 액터를 여러 개 동시에 생성하여 실행한다. collector의 `ConsumerActor` 10개, analyzer의 `ConsumerActor` 10개와 `LogProcessActor` 5개가 그렇다. 각 액터는 자신만의 Kafka 컨슈머를 하나씩 가지고 같은 컨슈머 그룹에 속하므로, Kafka가 토픽의 파티션을 액터들에게 나누어 주고 액터들은 서로 간섭 없이 병렬로 처리한다.

### 프로세스 사이의 동시성: Kafka

같은 생각을 프로그램 사이로 넓혔다. 주 데이터 경로의 프로그램들은 서로를 직접 호출하지 않는다. 앞 단계는 토픽에 메시지를 남기고, 뒤 단계는 그 토픽을 읽는 것으로만 협력한다. 그래서 각 프로그램은 따로 실행하고, 따로 멈추고, 따로 늘릴 수 있다. 여러 애플리케이션이 Kafka를 사이에 두고 함께 일하는 모습은, 마치 하나의 액터 시스템 안에서 액터들이 동작하는 것과 같다.

### 액터 모델과 Kafka 모델의 유사성

이 시스템을 만들면서, 우연하게도 액터 모델과 Kafka 모델이 매우 비슷하다는 것을 알게 되었다.

| 액터 모델 (Akka) | Kafka 모델 |
|---|---|
| 액터 | 애플리케이션(컨슈머) |
| 메일박스 | 토픽의 파티션 |
| 메시지 | 레코드 |
| 같은 액터 여러 개를 묶은 라우터 풀 | 컨슈머 그룹 |
| 액터는 메시지를 한 번에 하나씩 처리한다 | 한 파티션은 그룹 안의 한 컨슈머만 순서대로 읽는다 |
| 상태를 공유하지 않고 메시지로만 통신한다 | 프로그램끼리 직접 호출하지 않고 토픽으로만 통신한다 |
| 보내는 쪽은 받는 액터가 어디에 있는지 몰라도 된다 | 프로듀서는 누가, 몇 개의 프로그램이 읽는지 몰라도 된다 |

두 모델이 닮은 것은 둘 다 "상태를 공유하지 않고, 비동기 메시지로만 협력한다"는 같은 원리 위에 서 있기 때문일 것이다. 차이도 있다. 액터의 메일박스는 한 프로세스의 메모리 안에 있고 읽으면 사라지지만, Kafka의 토픽은 디스크에 남는 로그여서 다시 읽을 수 있고 프로세스와 장비의 경계를 넘는다. 다시 말해 Kafka는 액터 모델의 생각을 프로세스 밖, 시스템 전체로 넓혀 준다.

나는 Kafka를 이용한 프로그램이 개발자의 프로그래밍 패러다임을 바꾸는 매우 큰 구조적·설계적 변화라고 생각한다. 프로그램을 함수 호출과 요청-응답으로 엮던 방식에서, 메시지의 흐름을 가운데 두고 독립된 프로그램들이 협력하는 방식으로 설계의 출발점이 바뀌기 때문이다. 이 프로젝트는 그 변화를 액터와 Kafka 양쪽에서 직접 설계하고 구현해 본 기록이다.

### 이 프로젝트에서는

이 프로그램은 Kafka를 사용하지 않고 HTTP 요청-응답으로 동작한다. 그러나 내부에서는 요청 하나하나를 메시지로 만들어 10개의 `MetrobusApiService` 액터 풀에 보내 처리하므로, 요청-응답 방식의 서버도 액터로 구현했다. 시스템 전체에서는 메시지 흐름 바깥에 놓인 요청-응답 부분이어서, 두 방식의 차이를 함께 볼 수 있다.

### 코드에 쓰인 함수형 프로그래밍

- 엔드포인트 하나가 디렉티브를 중첩해 만든 `Route` 값이고, 네 개의 라우트를 하나로 합친다.
- 액터의 응답은 타입이 붙은 `Future`(`ask` + `mapTo`)이며, `Success` / `Failure` 패턴 매칭으로 응답을 완료한다.
- JSON 출력과 본문 해석은 implicit(타입 클래스)을 통해 타입별로 제공한다.
- DB를 다루는 코드 자체는 명령형 JDBC이다.
- 명령형으로 남은 부분은 Scala로 다시 개발하기 전, Java로 작성한 첫 버전의 레거시이다.

상세와 코드는 [ARCHITECTURE-ko.md](ARCHITECTURE-ko.md) 5.9절에 있다.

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

![api-server 액터 구조](docs/images/actors-ko.svg)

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

### 시스템 전체 실행 순서

다음 순서로 시작한다: Kafka A·B와 토픽 → Redis → MySQL/MariaDB와 사전 테이블 → api-server → collector-stations → analyzer → http-receiver. 순서의 이유, 토픽별로 필요한 파티션 수, 시험 요청 예시는 [ARCHITECTURE-ko.md](ARCHITECTURE-ko.md) 4.3절에 있다. 이 순서는 코드를 근거로 정리한 것이며 실행해 확인하지는 않았다.

## 알려진 문제

- 센서 비밀번호(`pass`)를 받지만 검증하지 않는다. 포트에 접근할 수 있으면 누구나 `SensorStatus`를 갱신할 수 있다.
- `/StatusReport` 본문에 필수 항목이 없거나 `=`이 없는 항목이 있으면 예외가 발생한다.
- `statusReport`의 키가 (초 단위 시각, 센서 ID)이므로 같은 센서가 1초 안에 두 번 보고하면 두 번째 INSERT는 실패한다.
- `build.sbt`에 사용하지 않는 Slick, Jedis 의존성이 있고 `mainClass`에 패키지 이름이 빠져 있다.
- `common/IncomingWifiData.scala`는 이전 `/EventReceiver` 경로의 잔재로 사용되지 않는다.
- `application.conf`에 DB 비밀번호가 평문으로 들어 있다.

## 더 읽을 문서

[ARCHITECTURE-ko.md](ARCHITECTURE-ko.md): 시스템 전체 구조(1~4절)와 이 프로젝트의 상세(5절). 영문판은 [ARCHITECTURE.md](ARCHITECTURE.md)이다. 4.3절에 시스템 전체 실행 절차, 5.8절에 데이터 형식, 5.9절에 코드에 쓰인 함수형 프로그래밍 기법이 있다.
