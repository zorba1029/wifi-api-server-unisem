# api-server

![Overall system architecture](docs/images/architecture.svg)

*Overall system architecture — this project is highlighted.*

Support server of the Istanbul Metrobus Wi-Fi passenger-flow system. It receives periodic status reports from the Wi-Fi sensors, records them, and answers with each sensor's operating parameters. It also serves the sensor-to-station mapping that collector-stations needs. It does not expose the analysis results.

한국어: [README-ko.md](README-ko.md)

> **Project status.** This system was built as a PoC/trial and was never used commercially. The Wi-Fi sensors detected fewer than half of the smartphones actually present, so although the analysis algorithm was useful, the sensors could not collect enough valid data.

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

## Known issues

- The sensor password (`pass`) is received but never verified; anyone who can reach the port can update `SensorStatus`.
- A `/StatusReport` body that lacks a required field, or has a field without `=`, raises an exception.
- `statusReport` is keyed by (time in seconds, sensor ID), so a second report from the same sensor within one second fails to insert.
- `build.sbt` lists Slick and Jedis, which are not used, and omits the package in `mainClass`.
- `common/IncomingWifiData.scala` is a leftover from an earlier `/EventReceiver` route and is not used.
- `application.conf` contains a database password in plain text.

## Further reading

[ARCHITECTURE.md](ARCHITECTURE.md) describes the whole system (sections 1–4) and this project in detail (section 5). A Korean version is in [ARCHITECTURE-ko.md](ARCHITECTURE-ko.md).
