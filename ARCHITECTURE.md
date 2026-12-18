# Istanbul Metrobus Wi-Fi Passenger-Flow Analysis System — Architecture and Data Flow

한국어: [ARCHITECTURE-ko.md](ARCHITECTURE-ko.md)

![System overview](docs/images/architecture.svg)

- Reader: myself, the developer of this system. This is a record for understanding again later what I implemented in 2018
- Purpose: to understand the responsibility boundaries of the four programs and how data flows between them
- Level: design level (components, interfaces, processing rules). For configuration values and code details, see each project's source
- Layout: sections 1–4 describe the whole system (identical to `ARCHITECTURE.md` in the parent directory); section 5 describes the project in this directory (`api-server`) in detail
- Basis: written by reading the source code and configuration files as of 2026-12-18. Nothing here was confirmed by running the programs

## Project background

This project was developed as a PoC/trial and was never used commercially. The Wi-Fi data that the sensors collected from nearby smartphones covered fewer than half of the smartphones actually present. The algorithm that computes visits and flows was useful, but the Wi-Fi sensors could not collect data at a sufficient and valid level.

The project was first started in Java, in a hurry. Later, when there was more time, it was developed again in Scala. For that reason some Java-style code remains in the Scala sources as a legacy: `null` checks, exception handling with `try`/`catch`, and imperative JDBC code. The parts added later, such as JSON decoding into `Either` and message fields declared as `Option`, are closer to idiomatic Scala.

## 1. Summary

The system collects the devices (MAC addresses) detected by Wi-Fi sensors installed at Metrobus stations, computes the number of visitors per station per hour and the number of movements between stations, and stores the results in a database. Data flows in one direction: `sensor → http-receiver → Kafka → collector → Kafka → analyzer → DB`.

Two things found in the code differ from the earlier understanding.

1. **The api-server is not a result-query API for a web UI.** It is an internal support server that receives sensor status reports (`/StatusReport`, `/StatusMessage`) and provides the sensor-to-station mapping to the collector (`/StationLayoutInfo`, `/StationIdNameList`). It has no endpoint that reads the statistics tables. The web UI is presumably a different program, not among these four projects, that reads the database directly.
2. **The collector's statistics-path filter compared the sensor type against `gate`/`platform`.** The `SENSOR` table in the database uses `T`/`P`, so no data reached the statistics path. This was changed to `T`/`P` on 2026-12-18 (section 4.2).

## 2. Overall structure

```
 Wi-Fi sensor
   │ HTTP POST
   ▼
┌──────────────────────┐   /StatusReport, /StatusMessage,      ┌──────────────────────┐
│ http-receiver        │   /StationLayoutInfo (proxy)          │ api-server           │
│ Node.js/Express :8080│ ────────────────────────────────────▶ │ Akka HTTP :9000      │
└──────────┬───────────┘                                       └───┬──────────────▲───┘
           │ /EventReceiver                                        │ read/write   │ mapping query
           ▼                                                       ▼              │ every 10 min
   Kafka A (:9092)                                          metro_istanbul DB     │
   topic-wifi-data-trial                                    (SENSOR, STATION,     │
           │                                                 SensorStatus,        │
           ▼                                                 statusReport)        │
┌──────────────────────┐                                                          │
│ collector-stations   │ ─────────────────────────────────────────────────────────┘
│ Scala/Akka + Redis   │
└──────┬─────────┬─────┘
       │         │
       ▼         ▼
   Kafka B (:9093)
   topic-analyzer-trial      topic-device-log-trial
       │                              │
       ▼                              ▼
┌─────────────────────────────────────────────┐
│ analyzer (Scala/Akka + Quartz)              │
│  ConsumerActor ×10      LogProcessActor ×5  │
└──────┬──────────────────────────┬───────────┘
       ▼                          ▼
 metro_istanbul DB            ISTB1 DB
 global_dev_tbl               ISTB2 (raw device-detection log)
 station_stats_hourly/monthly
 flows_stats_hourly/monthly
```

| Program | Technology | Input | Output | Responsibility |
|---|---|---|---|---|
| http-receiver | Node.js, Express, kafka-node | Sensor HTTP POST | Kafka A | Entry point for sensors. Attaches the receive time and produces to Kafka; forwards status-related requests to the api-server |
| collector-stations | Scala, Akka, Redis (Jedis) | Kafka A, api-server | Kafka B (2 topics) | Splits per-sensor batch messages into per-device records, attaches station information, removes duplicates |
| analyzer | Scala, Akka, Quartz, HikariCP | Kafka B | MySQL/MariaDB | Computes visit and flow statistics, stores the raw log, manages table partitions, runs the monthly aggregation |
| api-server | Scala, Akka HTTP | HTTP | MySQL/MariaDB | Records sensor status and replies with sensor settings; provides the sensor-to-station mapping |

The Kafka brokers are separated into one for collection (A, port 9092) and one for analysis (B, port 9093). The collector and the analyzer prevent duplicate instances with file locks on `/tmp/lock_collector` and `/tmp/lock_analyzer` respectively.

## 3. Data flow

### 3.1 Sensor → http-receiver → Kafka A

A sensor sends JSON with `POST /EventReceiver`. The http-receiver reads `SSID` (sensor ID), `EVENTS` (device list) and `version` from the body, produces the following to `topic-wifi-data-trial`, and immediately replies `{status: 'ok'}` regardless of the Kafka send result.

```json
{ "sensorID": "2804", "datetime": "<receive time, epoch ms>", "events": [ { "MAC": "...", "RSSI": -59, "DSSTATUS": 1 } ], "version": "S200-S" }
```

`datetime` is not a time sent by the sensor; it is the server receive time plus `timezone_delta` hours. Every later stage treats this value as local time. No authentication or input validation is performed.

### 3.2 collector: split, enrich, de-duplicate

`ConsumerActor` (10 instances in the same consumer group) reads each message and splits it into one `DeviceRecord` per device. Using the mapping refreshed from the api-server every 10 minutes, it looks up the sensor type, station ID and station name from the sensor ID and attaches them. Messages from sensors not in the mapping, and messages whose version is not `S200-S`, are discarded.

```json
{ "sensorID": "2804", "sensorType": "P", "stationID": "28", "stationName": "Florya", "deviceID": "<MAC or hash>", "power": -20, "dsStatus": 1, "datetime": "2018-09-03 11:43:45" }
```

The split records leave through two paths.

| Path | Actors | Condition to pass | Target topic |
|---|---|---|---|
| Statistics path | `ProducerActor` + `DoubleRedisHandler` | The same device is detected at the same station by both a gate sensor and a platform sensor within 5 minutes; only the second detection is sent | `topic-analyzer-trial` |
| Log path | `StationPassengerCounterActor` → `PassengerCountAggregateActor` | The sensor type is `P` or `T`, the record is less than 30 minutes old, and the station–device pair is seen for the first time within 10 seconds (Redis) and within the current 30-second aggregation window (memory) | `topic-device-log-trial` |

The statistics-path condition exists to exclude devices that merely pass by a station and to count only devices that actually entered it. The Redis keys have the forms `gate##station#device`, `platform##station#device` and `p_count##station#device`.

### 3.3 analyzer: statistics and log storage

**Statistics path (`ConsumerActor` ×10).** `global_dev_tbl` keeps each device's state for the day (last station, last detection time). Every incoming record is handled by the following rules.

| Device state for the day | Action |
|---|---|
| No record today | Register the device; visit +1 for that station in that hour |
| Same station, more than 30 minutes since the last detection | Visit +1 for that station; update the last detection time |
| Same station, within 30 minutes | Nothing |
| Different station | Visit +1 for the new station; flow +1 (previous station → new station); update the device's station and time |

Visits are recorded in `station_stats_hourly` and flows in `flows_stats_hourly`. Both tables have one row per day with columns `hour_00` to `hour_23`, and the column for the hour is incremented by one.

**Log path (`LogProcessActor` ×5).** Records are buffered in memory and bulk-inserted into `ISTB1.ISTB2` as (sensor ID, device, RSSI, time) when 1,000 records have accumulated or 5 seconds have passed.

**Scheduled jobs.**

- Every hour (`DailyScheduleActor`): creates today's and tomorrow's daily partitions for the three tables, and pre-inserts zero-filled rows into the statistics tables based on the `STATION` list. For `global_dev_tbl` it drops partitions that are 3–4 days old.
- Monthly aggregation (`MonthlyJob`, Quartz): sums last month's hourly statistics and stores them in `station_stats_monthly` and `flows_stats_monthly`. The trigger is currently set to a 5-minute test schedule; the trigger for the 1st of each month is commented out.

### 3.4 api-server and the sensor status path

Sensors also send status reports to the http-receiver's address, and the http-receiver proxies them to the api-server (port 9000).

| Endpoint | Caller | Behavior |
|---|---|---|
| `POST /StatusReport` | Sensor (via proxy) | Writes to `statusReport` (deleting rows older than one hour), updates the last report time, IP and detection count in `SensorStatus`, and replies with that sensor's reporting interval (`ReportInt`) and minimum RSSI (`PowerMin`) |
| `POST /StatusMessage` | Sensor (via proxy) | Only logs the body and replies `ok` |
| `GET /StationLayoutInfo` | collector | List of (sensor ID, sensor type, station ID) from the `SENSOR` table |
| `GET /StationIdNameList` | collector | List of (station ID, station name) from the `STATION` table |

Through the `/StatusReport` reply, the values in the `SensorStatus` table remotely control each sensor's reporting interval and sensitivity threshold.

## 4. Storage and points to verify

### 4.1 Database tables

| DB | Table | Written by | Content |
|---|---|---|---|
| metro_istanbul | `SENSOR`, `STATION` | (managed externally) | Sensor-to-station mapping, station names. Read by the api-server and the analyzer |
| metro_istanbul | `SensorStatus`, `statusReport` | api-server | Sensor settings and status; status reports of the last hour |
| metro_istanbul | `global_dev_tbl` | analyzer | Each device's state for the day. Daily partitions, kept for about 3 days |
| metro_istanbul | `station_stats_hourly`, `flows_stats_hourly` | analyzer | Visits per station, flows between stations. Daily partitions |
| metro_istanbul | `station_stats_monthly`, `flows_stats_monthly` | analyzer | Monthly totals |
| ISTB1 | `ISTB2` | analyzer | Raw device-detection log |

### 4.2 Inconsistencies between code and configuration

1. **Sensor type values did not match.** The api-server returns `T`/`P` from `SENSOR.SensorType` as they are, and the collector's `ConsumerActor` also branches on `P`/`T`. However, `DoubleRedisHandler` handled only `gate`/`platform` and returned `false` for anything else, so no record left for `topic-analyzer-trial`. It was changed to `T` (gate) / `P` (platform) on 2026-12-18 (**resolved**; not built or run). The Redis key prefixes (`gate##`, `platform##`) were left unchanged.
2. **Time correction is scattered across several places.** The http-receiver (`timezone_delta`), the collector (`adjust_sensor_time_delta`, `debug_timezone_delta`), and the analyzer and api-server (`timezone_delta`) each add hours to the server's local time. The values in the repository (-6, 0, -6, 0, -6) appear to be for a development machine in Korea; if the server time zone changes, all of them must be adjusted again. In particular, the collector's 30-minute filter discards every log-path record when this value is off.
3. **The configurations point at different targets.** In the repository defaults, the http-receiver and the collector point at the database on `192.168.0.181:3306`, while the analyzer and the api-server point at `211.43.12.68:3307`. The http-receiver and the collector do not use the database in the active code, so this does not affect behavior.
4. **Unused code in the http-receiver.** Of the 1,843 lines in `wifi.data.controller.js`, only about 280 belong to this system; the rest are query functions from another project (PacketCyber) that are not wired to the router.
5. **The configuration files contain database account passwords in plain text.** They need to be separated out before the repository is shared.

### 4.3 Running the whole system

The order below follows from what each program needs when it starts. It is derived from the code and configuration and has not been run.

| Step | What to start or prepare | Reason |
|---|---|---|
| 1 | Kafka A (:9092) with `topic-wifi-data-trial`; Kafka B (:9093) with `topic-analyzer-trial` and `topic-device-log-trial` | Every consuming actor owns one `KafkaConsumer`, so a topic needs at least as many partitions as its actor pool (10, 10 and 5 respectively) for every actor to receive work |
| 2 | Redis (localhost) | Duplicate detection in the collector |
| 3 | MySQL/MariaDB: `SENSOR`, `STATION`, `SensorStatus`, `statusReport` in `metro_istanbul`; `ISTB2` in `ISTB1` | No program creates these tables. The statistics tables are created by the analyzer |
| 4 | api-server (:9000) | The collector discards every message while it has no sensor-to-station mapping |
| 5 | collector-stations | Needs steps 1, 2 and 4 |
| 6 | analyzer | Needs steps 1 and 3. It does not depend on the collector at start-up |
| 7 | http-receiver (:8080) | Started last, so that sensor events are accepted only when the later stages are ready |

The topic-creation commands in the analyzer README create `topic-analyzer-trial` with 5 partitions and `topic-device-log-trial` with 3. With those values only 5 of the 10 `ConsumerActor`s and 3 of the 5 `LogProcessActor`s are assigned a partition.

A test request to the entry point looks like this.

```bash
curl -X POST http://localhost:8080/EventReceiver -H 'Content-Type: application/json' -d '{"SSID":"2804","EVENTS":[{"MAC":"AA:BB:CC:DD:EE:FF","RSSI":-59,"DSSTATUS":1}],"version":"S200-S"}'
```

- The sensor ID (`SSID`) must exist in the `SENSOR` table; otherwise the collector discards the message.
- Log path: if the sensor type is `P` or `T`, the record is inserted into `ISTB1.ISTB2` within about 5 seconds.
- Statistics path: the same MAC must be reported by a `T` sensor and a `P` sensor of the same station within 5 minutes. The second request then increases `station_stats_hourly`.
- If the time corrections in section 4.2 do not match the server time zone, the log path discards every record.

## 5. This project in detail: api-server

The api-server handles two kinds of requests: it receives sensor status reports, records them in the database and returns sensor settings; and it provides the sensor-to-station mapping to the collector. It has no function for querying the statistics results.

### 5.1 Source layout

| File | Role |
|---|---|
| `receiver/MetrobusApiServiceMain.scala` | Entry point and HTTP route definitions (`MetrobusApiServer`), JSON conversion |
| `services/MetrobusApiService.scala` | The actor that handles requests |
| `dbi/DBI.scala` | Collection of SQL functions |
| `dbi/DBDataSource.scala` | HikariCP pool (configuration block `mariaDB`) |
| `messages/ApiMessages.scala` | Actor messages and response types |
| `common/IncomingStatusReport.scala` | Parses the status-report body |
| `common/IncomingWifiData.scala` | Parses the body of the earlier `/EventReceiver`. Not used by the current routes |

### 5.2 Structure

![api-server actor structure](docs/images/actors.svg)

```
 Wi-Fi sensor (via http-receiver)          collector-stations (every 10 min)
   │ POST /StatusReport                       │ GET /StationLayoutInfo
   │ POST /StatusMessage (log only)           │ GET /StationIdNameList
   ▼                                          ▼
 Akka HTTP routes (HttpApp, :9000)
   │ ask (5 s timeout)        ▲ reply
   ▼                          │
 MetrobusApiService (×10, RoundRobinPool)
   │ JDBC (HikariCP, 5–20 connections)
   ▼
 metro_istanbul: SENSOR, STATION, SensorStatus, statusReport
```

`/StatusMessage` is answered in the route itself and does not go through the actor pool.

The server is started with Akka HTTP's `HttpApp`, and each route hands the request to a pool of `MetrobusApiService` actors (10, round-robin) with `ask` (5-second timeout). The actors call the functions in `DBI` and access the database over JDBC. When the timeout is exceeded, the server replies with HTTP 408 and a failure body.

### 5.3 Endpoints

**`POST /StatusReport`** — called periodically by the sensors (through the http-receiver proxy).

- Request body: a form-encoded string. `id`, `pass`, `uptime`, `wifiEvents`, `wifiDevices` and `version` must all be present.
- Processing order:
  1. Add `timezone_delta` to the current server time and use it as the report time.
  2. INSERT (time, uptime, wifiEvents, wifiDevices, sensor ID) into `statusReport` and delete rows older than one hour.
  3. In `SensorStatus`, update `timeRpt` (last report time), `IPAddr` (client IP) and `CntDetect` (wifiDevices) of the row with `seq = sensor ID`.
  4. Read `ReportInt` and `PowerMin` from the same row.
- Response: `{"status":"ok","Interval":"<ReportInt>","Rssi":"<PowerMin>"}`. The sensor adjusts its reporting interval and minimum signal strength with these values.

**`POST /StatusMessage`** — logs the body and replies `{"status":"ok"}`. Nothing is stored.

**`GET /StationLayoutInfo`** — reads the whole `SENSOR` table and replies with the following array. The collector calls it every 10 minutes.

```json
[ { "sensorID": "101", "sensorType": "T", "stationID": "1" } ]
```

**`GET /StationIdNameList`** — reads the whole `STATION` table and replies with the following array. The collector calls it every 10 minutes.

```json
[ { "stationID": "1", "stationName": "Sogutlucesme" } ]
```

### 5.4 Tables used (`metro_istanbul`)

| Table | Access | Main columns |
|---|---|---|
| `SENSOR` | Read | `StationId`, `SensorId`, `SensorType` (`T` gate, `P` platform), `SensorInstallDate` |
| `STATION` | Read | `StationId`, `StationName` (44 stations) |
| `SensorStatus` | Read, update | `seq` (sensor ID), `timeRpt`, `IPAddr`, `CntDetect`, `ReportInt`, `PowerMin` |
| `statusReport` | Insert, delete | `time`, `uptime`, `wifiEvents`, `wifiDevices`, `SensID`. Primary key (`time`, `SensID`) |

This program does not create the tables, so they must exist beforehand. The table definitions are kept as comments in `DBI.scala`.

### 5.5 Configuration (`application.conf`)

| Key | Meaning | Value in the repository |
|---|---|---|
| `server-ip`, `server-port` | Listening address | 0.0.0.0, 9000 |
| `timezone_delta` | Correction of the report time (hours) | -6 |
| `mariaDB.db.url`, `user`, `password` | Database connection | `metro_istanbul`, port 3307 |
| (fixed in code) | DB pool size. `minConnections`/`maxConnections` in the configuration are not read | minimum 5, maximum 20 |

The `mysqlSlick` block is not read by the code.

### 5.6 Build and run

```bash
sbt assembly
```

```bash
java -Dconfig.file=myconf.conf -cp target/scala-2.12/metrobus-api-service.jar com.unisem.metrobus.api.receiver.MetrobusApiServiceMain
```

The collector fetches the mapping when it starts, so the api-server must be started before the collector.

### 5.7 Points to note

1. **The sensor password (`pass`) is received but not verified.** Anyone who can reach the port can update `SensorStatus`.
2. **A `/StatusReport` body that lacks any required field raises an exception.** The body parser references `kvMap("...")` directly, and an item without `=` in it also raises an exception.
3. The primary key of `statusReport` is (time in seconds, sensor ID), so if the same sensor reports twice within the same second, the second INSERT fails and is only logged.
4. A mapping query reads the whole table on every request and there is no cache. The call interval is 10 minutes and the tables are small, so this is not a burden.
5. JDBC calls run directly on the default dispatcher inside the actors.
6. `build.sbt` has Slick and Jedis dependencies that the code does not use, and `mainClass` lacks the package name.
7. Unlike the collector and the analyzer, there is no duplicate-instance protection (file lock). However, the same port cannot be bound twice, so a second instance fails to start.

### 5.8 Data formats

**`/StatusReport` request body** — a form-encoded string, parsed by splitting on `&` and `=`. The values below are placeholders.

```
id=2804&pass=<sensor password>&uptime=<uptime>&wifiEvents=120&wifiDevices=35&version=S200-S
```

**`statusReport`** (definition kept as a comment in `DBI.scala`).

```sql
CREATE TABLE statusReport (
  time         INT(11)     NOT NULL,   -- report time, epoch seconds
  uptime       VARCHAR(17) NOT NULL,
  wifiEvents   INT(11)     NOT NULL,
  wifiDevices  INT(11)     NOT NULL,
  SensID       INT(11)     NOT NULL,
  PRIMARY KEY (time, SensID)
);
```

**`SensorStatus`** has 17 columns; the api-server uses the following six.

| Column | Type | Use |
|---|---|---|
| `seq` | `int(11)`, primary key | Matched against the sensor ID |
| `timeRpt` | `int(11)` | Written: last report time |
| `IPAddr` | `varchar(15)` | Written: client IP |
| `CntDetect` | `int(11)` | Written: `wifiDevices` of the report |
| `ReportInt` | `int(11)` | Read: returned to the sensor as `Interval` |
| `PowerMin` | `int(11)` | Read: returned to the sensor as `Rssi` |

**`SENSOR` and `STATION`** (sample rows from the comments in `DBI.scala`).

| `StationId` | `SensorId` | `SensorType` | `SensorInstallDate` |
|---|---|---|---|
| 1 | 101 | T | 2018-08-30 08:34:14 |
| 2 | 204 | P | 2018-08-30 08:34:14 |

| `StationId` | `StationName` |
|---|---|
| 1 | Sogutlucesme |
| 2 | Fikirtepe |

In these sample rows the leading digits of a sensor ID are the station ID (sensor 204 belongs to station 2).

### 5.9 Functional programming in the code

| Technique | Where | What it does |
|---|---|---|
| Routes as values | `statusReport`, `statusMessage`, `stationLayoutInfo`, `stationIdNameList` in `MetrobusApiServer` | Each endpoint is a `Route` value built by nesting directives (`path`, `post`, `entity`), and the four are combined into the server's route |
| `Future` for an asynchronous result | `(apiServiceActor ? request).mapTo[SensorStationInfoList]` | The actor's reply is a typed `Future`; the route completes when it does |
| Pattern matching on `Success` / `Failure` | `onComplete(future) { case Success(..) / case Failure(..) }` | The success response and the timeout response are the two branches of one expression |
| Type classes through implicits | `jsonFormat3(StationLayoutInfo)`, `Unmarshaller.stringUnmarshaller.map(IncomingStatusReport.unmarshall)` | JSON output and body parsing are supplied per type, and the routes only name the type (`entity(as[IncomingStatusReport])`) |
| Collection pipelines and `Option` | `split("&").map(..).toMap`, `clientIP.toOption.map(_.getHostAddress).getOrElse("unknown")` | The request body becomes a `Map` in one expression; a missing client address has a default instead of a `null` check |

```scala
// MetrobusApiServer: ask the actor pool, then complete the HTTP response
val future = (apiServiceActor ? SensorStationInfoRequest).mapTo[SensorStationInfoList]
onComplete(future) {
  case Success(list) => complete(list)          // rendered as JSON through the implicit format
  case Failure(ex)   => complete(StatusCodes.RequestTimeout, ...)
}
```

The snippet is condensed from the code. The database access in `DBI.scala` is imperative JDBC, and the body parser reads `kvMap("id")` directly, so a missing field raises an exception instead of returning an `Option` (section 5.7, item 2).

**Why these parts remain.** They are a legacy of the first version, which was written in Java before the project was developed again in Scala (see "Project background"). The code was converted step by step, so the newer a part is, the more functional its style.
