# api-server

![Overall system architecture](docs/images/architecture.svg)

*Overall system architecture — this project is highlighted.*

Support server of the Istanbul Metrobus Wi-Fi passenger-flow system. It receives periodic status reports from the Wi-Fi sensors, records them, and answers with each sensor's operating parameters. It also serves the sensor-to-station mapping that collector-stations needs. It does not expose the analysis results.

한국어: [README-ko.md](README-ko.md)

> **Project status.** This system was built as a PoC/trial and was never used commercially. The Wi-Fi sensors detected fewer than half of the smartphones actually present, so although the analysis algorithm was useful, the sensors could not collect enough valid data.

## Why this project matters

Although it never reached commercial use, this project meant a great deal to me as a developer. Building on three things — **the Actor model (Akka) as a concurrency model**, **functional programming (Scala)**, and **distributed data processing with Kafka** — I designed and implemented an entire system of four programs, from start to finish, entirely on my own.

### Concurrency inside a process: actors

In the three programs written in Scala, I designed and implemented each responsibility as its own actor class. An actor owns its state alone and communicates with other actors only through messages, so concurrency can be handled without locks.

On top of that, some consumers create and run several instances of the same actor at once: 10 `ConsumerActor`s in the collector, and 10 `ConsumerActor`s and 5 `LogProcessActor`s in the analyzer. Each actor owns its own Kafka consumer and belongs to the same consumer group, so Kafka distributes the partitions of the topic among the actors, and the actors process them in parallel without interfering with one another.

### Concurrency between processes: Kafka

I extended the same idea to the space between programs. The programs on the main data path never call each other directly. An earlier stage leaves messages on a topic, and a later stage reads that topic; that is the only way they cooperate. Each program can therefore be started, stopped and scaled on its own. Several applications working together with Kafka between them behave just like actors inside one actor system.

### The similarity between the Actor model and the Kafka model

While building this system I came to notice that, by coincidence, the Actor model and the Kafka model are remarkably alike.

| Actor model (Akka) | Kafka model |
|---|---|
| Actor | Application (consumer) |
| Mailbox | Topic partition |
| Message | Record |
| Router pool of identical actors | Consumer group |
| An actor processes one message at a time | A partition is read in order by one consumer of the group |
| No shared state; communication only by messages | No direct calls between programs; communication only through topics |
| The sender need not know where the receiving actor is | The producer need not know who reads, or how many programs do |

The two models probably resemble each other because both stand on the same principle: share no state, and cooperate only through asynchronous messages. There are differences too. An actor's mailbox lives in the memory of one process and a message is gone once it is read, whereas a Kafka topic is a log kept on disk that can be read again and that crosses process and machine boundaries. In other words, Kafka extends the idea of the Actor model beyond the process, to the whole system.

I believe that programming with Kafka is a very large structural and design change — one that shifts a developer's programming paradigm. The starting point of design moves from wiring programs together with function calls and request–response, to independent programs cooperating around a flow of messages. This project is my record of designing and implementing that change myself, on both the actor side and the Kafka side.

### In this project

This program does not use Kafka; it works by HTTP request and response. Internally, however, every request is turned into a message and sent to a pool of 10 `MetrobusApiService` actors, so even the request–response server is implemented with actors. Within the whole system it is the request–response part that sits outside the message flow, which makes the difference between the two styles visible side by side.

### Functional programming in the code

- Each endpoint is a `Route` value built by nesting directives, and the four routes are combined into one.
- The actor's reply is a typed `Future` (`ask` + `mapTo`), completed with a pattern match on `Success` / `Failure`.
- JSON output and body parsing are supplied per type through implicits (type classes).
- The database code itself is imperative JDBC.
- The imperative parts are a legacy of the first version, which was written in Java before the project was developed again in Scala.

Details and code are in [ARCHITECTURE.md](ARCHITECTURE.md), section 5.9.

## Position in the system

![Position of this project in the system](docs/images/position.svg)

```
Wi-Fi sensor ──▶ http-receiver ──proxy──▶ api-server ◀──HTTP GET every 10 min── collector-stations
                                              │
                                              ▼
                                   metro_istanbul DB
                                   (SENSOR, STATION, SensorStatus, statusReport)
```

The api-server is outside the main data path (sensor → Kafka → collector → Kafka → analyzer → DB), but the collector cannot process any message without the mapping it serves.

### All projects

The system consists of the following four projects.

| # | Project | Technology | Role | GitHub |
|---|---|---|---|---|
| 1 | http-receiver | Node.js · Express | Receives sensor events over HTTP and produces them to Kafka | [zorba1029/wifi-receiver-unisem](https://github.com/zorba1029/wifi-receiver-unisem) |
| 2 | collector-stations | Scala · Akka · Redis | Splits, enriches and de-duplicates the records, then produces them to Kafka | [zorba1029/wifi-collector-unisem](https://github.com/zorba1029/wifi-collector-unisem) |
| 3 | analyzer | Scala · Akka · Quartz | Computes visit and flow statistics and stores the results in the database | [zorba1029/wifi-analyzer-unisem](https://github.com/zorba1029/wifi-analyzer-unisem) |
| 4 | **api-server** (this project) | Scala · Akka HTTP | Receives sensor status reports and serves the sensor-to-station mapping | [zorba1029/wifi-api-server-unisem](https://github.com/zorba1029/wifi-api-server-unisem) |

Data flows through 1 → 2 → 3; 4 is a support server for sensor status reports and the mapping.

## Tech stack

Scala 2.12.0, sbt 1.0.4, Akka 2.5.11, Akka HTTP 10.1.0 (`HttpApp`), spray-json, HikariCP 2.7.5, MariaDB Connector/J, Logback.

## Endpoints

| Method and path | Caller | Behavior |
|---|---|---|
| `POST /StatusReport` | Sensor (via http-receiver) | Record the report, update the sensor's status row, reply with its reporting interval and minimum RSSI |
| `POST /StatusMessage` | Sensor (via http-receiver) | Log the body and reply `{"status":"ok"}` |
| `GET /StationLayoutInfo` | collector-stations | All rows of `SENSOR` |
| `GET /StationIdNameList` | collector-stations | All rows of `STATION` |

### `POST /StatusReport`

The body is a form-encoded string; all six fields are required.

```text
id=2804&pass=2804&uptime=866593&wifiEvents=1568&wifiDevices=53&version=4.2
```

Processing:

1. Insert (time, uptime, wifiEvents, wifiDevices, sensor ID) into `statusReport` and delete rows older than one hour.
2. In `SensorStatus`, update the last report time, client IP and detected-device count of the row whose `seq` equals the sensor ID.
3. Read `ReportInt` and `PowerMin` from the same row and return them.

```json
{ "status": "ok", "Interval": "100", "Rssi": "-100" }
```

Changing `ReportInt` or `PowerMin` in the database therefore changes the sensor's reporting interval and sensitivity threshold remotely.

### Mapping endpoints

```json
[ { "sensorID": "101", "sensorType": "T", "stationID": "1" } ]
```

```json
[ { "stationID": "1", "stationName": "Sogutlucesme" } ]
```

`sensorType` is `T` for a gate sensor and `P` for a platform sensor.

## Design

![api-server actor structure](docs/images/actors.svg)

Each route passes the request to a pool of ten `MetrobusApiService` actors with `ask` (5-second timeout). The actors call the JDBC functions in `dbi/DBI.scala`. On timeout the server replies with HTTP 408 and a failure body.

## Configuration

`application.conf`:

| Key | Meaning |
|---|---|
| `server-ip`, `server-port` | Listening address (0.0.0.0:9000 in the repository) |
| `timezone_delta` | Hours added to the server clock for report timestamps |
| `mariaDB.db.url`, `user`, `password` | Database connection (`metro_istanbul`) |

The connection pool size is fixed in code (minimum 5, maximum 20). The tables are not created by this program; their definitions are kept as comments in `DBI.scala`.

## Build and run

```bash
sbt assembly
```

```bash
java -Dconfig.file=myconf.conf -cp target/scala-2.12/metrobus-api-service.jar com.unisem.metrobus.api.receiver.MetrobusApiServiceMain
```

Start the api-server before collector-stations. Logs go to `logs/apiserver.log`.

### Starting the whole system

Start the parts in this order: Kafka A and B with their topics → Redis → MySQL/MariaDB with the pre-existing tables → api-server → collector-stations → analyzer → http-receiver. The reasons, the partition counts each topic needs and a test request are in [ARCHITECTURE.md](ARCHITECTURE.md), section 4.3. The order is derived from the code and has not been run.

## Known issues

- The sensor password (`pass`) is received but never verified; anyone who can reach the port can update `SensorStatus`.
- A `/StatusReport` body that lacks a required field, or has a field without `=`, raises an exception.
- `statusReport` is keyed by (time in seconds, sensor ID), so a second report from the same sensor within one second fails to insert.
- `build.sbt` lists Slick and Jedis, which are not used, and omits the package in `mainClass`.
- `common/IncomingWifiData.scala` is a leftover from an earlier `/EventReceiver` route and is not used.
- `application.conf` contains a database password in plain text.

## Further reading

[ARCHITECTURE.md](ARCHITECTURE.md) describes the whole system (sections 1–4) and this project in detail (section 5). A Korean version is in [ARCHITECTURE-ko.md](ARCHITECTURE-ko.md). Section 4.3 gives the start order of the whole system, section 5.8 the data formats, and section 5.9 the functional-programming techniques used in the code.
