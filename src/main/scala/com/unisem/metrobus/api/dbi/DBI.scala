package com.unisem.metrobus.api.dbi

import java.sql._
import java.time.format.DateTimeFormatter
import java.time.LocalDateTime

import akka.event.LoggingAdapter
import com.unisem.metrobus.api.receiver.MetrobusApiServiceMain
import com.unisem.metrobus.api.messages.ApiMessages._

import scala.collection.mutable.ListBuffer


object DBI {
	val dtf = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss")
	val dtfMillis = DateTimeFormatter.ofPattern("yyyy-MM-dd 00:00:00.000")
	val dtfWithMillis: DateTimeFormatter = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS")


	def getSensorData(sensorId: Int, log: LoggingAdapter): (Int, Int) = {
		val sql = s""" SELECT ReportInt, PowerMin
			           | FROM   SensorStatus
			           | WHERE  seq = ? ;
			""".stripMargin
		var reportInt = 0
		var powerMin = 0

		try {
			val conn: Connection = DBDataSource.getConnection(-1)

			try {
				val preparedStmt: PreparedStatement = conn.prepareStatement(sql)
				preparedStmt.setLong(1, sensorId)
				val rs: ResultSet = preparedStmt.executeQuery

				if (rs.next()) {
					reportInt = rs.getInt("ReportInt")
					powerMin = rs.getInt("PowerMin")
				}
				(reportInt, powerMin)
			} catch {
				case sqlEx: SQLException =>
					log.error("**** ERROR: Thread[" + -1 + "] getSensorLevel() - SQLException: " + sqlEx.getMessage)
					(reportInt, powerMin)
			} finally {
				if (conn != null) {
					conn.close()
				}
				(reportInt, powerMin)
			}
		} catch {
			case sqlEx: SQLException =>
				log.error("**** ERROR: Thread[" + -1 + "] getSensorLevel() - SQLException: " + sqlEx.getMessage)
				(reportInt, powerMin)
		}
	}


	//	def updateSensorTable(sensorId: Int, devRecord: DevRecordExt, inputRecordSize: Long, log: LoggingAdapter) = {
	//		val sql = s"""
	//			           | UPDATE SensorStatus
	//			           | SET    CntDetect=?, timeRpt=?
	//			           | WHERE  seq=? ;
	//			""".stripMargin
	//		val timestamp = (Timestamp.valueOf(devRecord.datetime).getTime / 1000).toInt
	//
	//		try {
	//			val conn: Connection = DBDataSource.getConnection(-1)
	//
	//			try {
	//				val prepStmt: PreparedStatement = conn.prepareStatement(sql)
	//				prepStmt.setLong(1, inputRecordSize)
	//				prepStmt.setLong(2, timestamp)
	//				prepStmt.setLong(3, sensorId)
	//				prepStmt.executeUpdate()
	//			} catch {
	//				case sqlEx: SQLException =>
	//					log.error("**** ERROR: Thread[" + -1 + "] updateSensorTable() - SQLException: " + sqlEx.getMessage)
	//			} finally {
	//				if (conn != null) {
	//					conn.close()
	//				}
	//			}
	//		} catch {
	//			case sqlEx: SQLException =>
	//				log.error("**** ERROR: Thread[" + -1 + "] updateSensorTable() - SQLException: " + sqlEx.getMessage)
	//		}
	//	}


	//	MariaDB [wifi_scanner]> desc statusReport;
	//	+-------------+-------------+------+-----+---------+-------+
	//	| Field       | Type        | Null | Key | Default | Extra |
	//	+-------------+-------------+------+-----+---------+-------+
	//	| time        | int(11)     | NO   | PRI | NULL    |       |
	//	| uptime      | varchar(17) | NO   |     | NULL    |       |
	//	| wifiEvents  | int(11)     | NO   |     | NULL    |       |
	//	| wifiDevices | int(11)     | NO   |     | NULL    |       |
	//	| SensID      | int(11)     | NO   |     | NULL    |       |
	//	+-------------+-------------+------+-----+---------+-------+
	//	 CREATE TABLE `statusReport` (
	//	  `time` int(11) NOT NULL,
	//	  `uptime` varchar(17) NOT NULL,
	//	  `wifiEvents` int(11) NOT NULL,
	//	  `wifiDevices` int(11) NOT NULL,
	//	  `SensID` int(11) NOT NULL,
	//	  PRIMARY KEY (`time`,`SensID`)
	//	) ENGINE=TokuDB DEFAULT CHARSET=utf8;
	def writeToStatusReportTable(report: WifiStatusReport, log: LoggingAdapter) = {
		val insertQuery = s""" INSERT INTO statusReport
			                   |        (time, uptime, wifiEvents, wifiDevices, SensID)
			                   | VALUES (?, ?, ?, ?, ?) ;
			""".stripMargin
		val deleteQuery = s""" DELETE FROM statusReport
			                   | WHERE  time < ? ;
			""".stripMargin
		//----------------------------------------
		//-- 2018/4/26, MODIFIED - apply timezone_delta hours
		val timestamp = (Timestamp.valueOf(report.timestamp.format(dtf)).getTime / 1000).toInt
		val currentDateTime: LocalDateTime = LocalDateTime.now
		val adjustedDT: LocalDateTime = currentDateTime.plusHours(MetrobusApiServiceMain.TIMEZONE_DELTA)
		val oneHourAgo = adjustedDT.minusHours(1)
		val oneHourAgoTS = (Timestamp.valueOf(oneHourAgo).getTime / 1000).toInt

		try {
			val conn: Connection = DBDataSource.getConnection(-1)

			try {
				val prepStmt: PreparedStatement = conn.prepareStatement(insertQuery)
				prepStmt.setLong(1, timestamp)
				prepStmt.setString(2, report.uptime)
				prepStmt.setLong(3, report.wifiEvents.toLong)
				prepStmt.setLong(4, report.wifiDevices.toLong)
				prepStmt.setLong(5, report.sensorID.toLong)
				prepStmt.executeUpdate()
			} catch {
				case sqlEx: SQLException =>
					log.error("**** ERROR: Thread[" + -1 + "] writeToStatusReportTable(1) - SQLException: " + sqlEx.getMessage)
			}

			//----------------------------------------
			//-- delete old records (> 1 hour).
			try {
				val prepStmt: PreparedStatement = conn.prepareStatement(deleteQuery)
				prepStmt.setLong(1, oneHourAgoTS)
				prepStmt.executeUpdate()
			} catch {
				case sqlEx: SQLException =>
					log.error("**** ERROR: Thread[" + -1 + "] writeToStatusReportTable(2) - SQLException: " + sqlEx.getMessage)
			} finally {
				if (conn != null) {
					conn.close()
				}
			}
		} catch {
			case sqlEx: SQLException =>
				log.error("**** ERROR: Thread[" + -1 + "] insertSensorMonitorRecords(3) - SQLException: " + sqlEx.getMessage)
		}
	}

	//	MariaDB [wifi_scanner]> desc TblSensor;
	//	+--------------+-------------+------+-----+---------+----------------+
	//	| Field        | Type        | Null | Key | Default | Extra          |
	//	+--------------+-------------+------+-----+---------+----------------+
	//	| seq          | int(11)     | NO   | PRI | NULL    | auto_increment |
	//	| Address      | varchar(17) | NO   |     | NULL    |                |
	//	| SensPW       | varchar(30) | NO   |     | NULL    |                |
	//	| SensNM       | varchar(30) | YES  |     | NULL    |                |
	//	| SensTP       | int(11)     | NO   |     | NULL    |                |
	//	| IPAddr       | varchar(15) | NO   |     | NULL    |                |
	//	| PosPt        | varchar(20) | YES  |     | NULL    |                |
	//	| timeRpt      | int(11)     | NO   |     | NULL    |                |
	//	| PowerMin     | int(11)     | NO   |     | NULL    |                |
	//	| ReportInt    | int(11)     | NO   |     | NULL    |                |
	//	| SecuLevel    | int(11)     | NO   |     | 1       |                |
	//	| DispColor    | varchar(7)  | NO   |     | NULL    |                |
	//	| CntDetect    | int(11)     | NO   |     | 0       |                |
	//	| RFCntDetect  | int(11)     | NO   |     | NULL    |                |
	//	| RFtimeRpt    | int(11)     | NO   |     | NULL    |                |
	//	| RFDataDetect | varchar(20) | NO   |     | NULL    |                |
	//	| RFRSSIDetect | varchar(20) | YES  |     | NULL    |                |
	//	+--------------+-------------+------+-----+---------+----------------+
	//17 rows in set (0.00 sec)
	//	 CREATE TABLE `SensorStatus` (
	//	  `seq` int(11) NOT NULL AUTO_INCREMENT,
	//	  `Address` varchar(17) NOT NULL,
	//	  `SensPW` varchar(30)  NOT NULL,
	//	  `SensNM` varchar(30)  DEFAULT NULL,
	//	  `SensTP` int(11) NOT NULL,
	//	  `IPAddr` varchar(15)  NOT NULL,
	//	  `PosPt` varchar(20)  DEFAULT NULL,
	//	  `timeRpt` int(11) NOT NULL,
	//	  `PowerMin` int(11) NOT NULL,
	//	  `ReportInt` int(11) NOT NULL,
	//	  `DispColor` varchar(7)  NOT NULL,
	//	  PRIMARY KEY (`seq`)
	//	) ENGINE=InnoDB DEFAULT CHARSET=utf8;
	def updateSensorStatusInfo(report: WifiStatusReport, log: LoggingAdapter): Unit = {
		//		val sql = s"""
		//			           | UPDATE SensorStatus
		//			           | SET    timeRpt=?, IPAddr=?
		//			           | WHERE  seq=? ;
		//			""".stripMargin
		//----------------------------------------
		//-- 2018/5/3, ADDED: CntDetect field
		val sql = s""" UPDATE SensorStatus
			           | SET    timeRpt=?, IPAddr=?, CntDetect=?
			           | WHERE  seq=? ;
			""".stripMargin

		//----------------------------------------
		//-- 2018/5/3, ADDED: to convert String to Option[Long]
		def strToLong(s: String): Option[Long] = {
			try {
				Some(s.toLong)
			} catch {
				case _: NumberFormatException => None
			}
		}

		val wifiDevices = strToLong(report.wifiDevices) match {
			case Some(count) => count
			case None => 0
		}

		//----------------------------------------
		//-- 2018/4/26, MODIFIED - apply timezone_delta hours
		//-- val nowTimestamp = (Timestamp.valueOf(LocalDateTime.now()).getTime / 1000).toInt
		val currentDateTime: LocalDateTime = LocalDateTime.now
		val adjustedDT: LocalDateTime = currentDateTime.plusHours(MetrobusApiServiceMain.TIMEZONE_DELTA)
		val nowTimestamp = (Timestamp.valueOf(adjustedDT).getTime / 1000).toInt

		val clientIP = report.clientIP.toOption.map(_.getHostAddress).getOrElse("unknown")

		try {
			val conn: Connection = DBDataSource.getConnection(-1)

			try {
				val prepStmt: PreparedStatement = conn.prepareStatement(sql)
				prepStmt.setLong(1, nowTimestamp)
				prepStmt.setString(2, clientIP)
				prepStmt.setLong(3, wifiDevices)   //-- 2018-05-03, ADDED: wifiDevices Count
				prepStmt.setLong(4, report.sensorID.toLong)
				prepStmt.executeUpdate()
			} catch {
				case sqlEx: SQLException =>
					log.error("**** ERROR: Thread[" + -1 + "] writeToSensorLive(1) - SQLException: " + sqlEx.getMessage)
			} finally {
				if (conn != null) {
					conn.close()
				}
			}
		} catch {
			case sqlEx: SQLException =>
				log.error("**** ERROR: Thread[" + -1 + "] writeToSensorLive(2) - SQLException: " + sqlEx.getMessage)
		}
	}


	//-- 2018/8/30, ADDED: new table SENSOR
	//	mysql> select * from SENSOR;
	//	+-----------+----------+------------+---------------------+
	//	| StationId | SensorId | SensorType | SensorInstallDate   |
	//	+-----------+----------+------------+---------------------+
	//	|         1 |      101 | T          | 2018-08-30 08:34:14 |
	//	|         1 |      102 | T          | 2018-08-30 08:34:14 |
	//	|         2 |      204 | P          | 2018-08-30 08:34:14 |
	//	|         2 |      205 | P          | 2018-08-30 08:34:14 |
	//	|         3 |      301 | T          | 2018-08-30 08:34:14 |
	// ------
	def getStationLayoutInfo(log: LoggingAdapter): SensorStationInfoList = {
		//		val sql = s""" SELECT *
		//			           | FROM station ;
		//			""".stripMargin
		val sql = s""" SELECT *
			           | FROM SENSOR ;
							""".stripMargin
		var stationInfoList = new ListBuffer[StationLayoutInfo]()

		try {
			val conn: Connection = DBDataSource.getConnection(-1)

			try {
				val prepStmt: PreparedStatement = conn.prepareStatement(sql)
				val rs = prepStmt.executeQuery
				while (rs.next) {
					val sensor_id = rs.getString("SensorId")
					val sensor_type = rs.getString("SensorType")
					val station_id = rs.getString("StationId")
					log.debug(s" (sensor_id, sensor_type, station_id) = ($sensor_id, $sensor_type, $station_id)")

					stationInfoList += StationLayoutInfo(sensor_id, sensor_type, station_id)
				}
				SensorStationInfoList(stationInfoList.toList)
			} catch {
				case sqlEx: SQLException =>
					log.error("**** ERROR: Thread[" + -1 + "] getStationInfo(1) - SQLException: " + sqlEx.getMessage)
					SensorStationInfoList(stationInfoList.toList)
			} finally {
				if (conn != null) {
					conn.close()
				}
				SensorStationInfoList(stationInfoList.toList)
			}
		} catch {
			case sqlEx: SQLException =>
				log.error("**** ERROR: Thread[" + -1 + "] getStationInfo(2) - SQLException: " + sqlEx.getMessage)
				SensorStationInfoList(stationInfoList.toList)
		}
	}

	//-- 2018/8/30, ADDED
	//	mysql> select * from STATION;
	//	+-----------+-----------------------------+
	//	| StationId | StationName                 |
	//	+-----------+-----------------------------+
	//	|         1 | Sogutlucesme                |
	//	|         2 | Fikirtepe                   |
	//	|         3 | Uzuncayir                   |
	//	|         4 | Acibadem                    |
	//	|         5 | Altunizade                  |
	//	|         6 | Burhaniye                   |
	//	|         7 | 15-temmuz-sehitler-koprusu  |
	//	|         8 | Zincirlikuyu                |
	//	|         9 | Mecidiyekoy                 |
	//	|        10 | Caglayan                    |
	//	|        11 | Okmeydani-hastane           |
	//	|        12 | Darulaceze-perpa            |
	//	|        13 | Okmeydani                   |
	//	|        14 | Halicioglu                  |
	//	|        15 | Ayvansaray-eyup-sultan      |
	//	|        16 | Edirnekapi                  |
	//	|        17 | Bayrampasa-maltepe          |
	//	|        18 | Topkapi                     |
	//	|        19 | Cevizlibag                  |
	//	|        20 | Merter                      |
	//	|        21 | Zeytinburnu                 |
	//	|        22 | Incirli                     |
	//	|        23 | Bahcelievler                |
	//	|        24 | Sirinevler                  |
	//	|        25 | Yenibosna                   |
	//	|        26 | Sefakoy                     |
	//	|        27 | Besyol                      |
	//	|        28 | Florya                      |
	//	|        29 | Cennet-mahallesi            |
	//	|        30 | Kucukcekmece                |
	//	|        31 | B-sehir-bld-sosyal-tes      |
	//	|        32 | Sukrubey                    |
	//	|        33 | Avcilar-merkez-univ-kampusu |
	//	|        34 | Cihangir-univ-mahallesi     |
	//	|        35 | Mustafa-kemal-pasa          |
	//	|        36 | Saadetdere-mahallesi        |
	//	|        37 | Haramidere-sanayi           |
	//	|        38 | Haramidere                  |
	//	|        39 | Guzelyurt                   |
	//	|        40 | Beylikduzu                  |
	//	|        41 | Beylikduzu-belediyesi       |
	//	|        42 | Cumhuriyet-mahallesi        |
	//	|        43 | Hadimkoy                    |
	//	|        44 | Beylikduzu-sondurak         |
	//	+-----------+-----------------------------+
	//	44 rows in set (0.00 sec)
	def getStationIdNameList(log: LoggingAdapter): StationIdNameList = {
		//		val sql = s""" SELECT *
		//			           | FROM station ;
		//			""".stripMargin
		val sql = s""" SELECT *
			           | FROM STATION ;
							""".stripMargin
		var stationIdNameList = new ListBuffer[StationIdName]()

		try {
			val conn: Connection = DBDataSource.getConnection(-1)

			try {
				val prepStmt: PreparedStatement = conn.prepareStatement(sql)
				val rs = prepStmt.executeQuery
				while (rs.next) {
					val station_id = rs.getInt("StationId").toString
					val station_name = rs.getString("StationName")
					log.debug(s" (station_id, station_name) = ($station_id, $station_name)")

					stationIdNameList += StationIdName(station_id, station_name)
				}
				StationIdNameList(stationIdNameList.toList)
			} catch {
				case sqlEx: SQLException =>
					log.error("**** ERROR: Thread[" + -1 + "] getStationIdNameList(1) - SQLException: " + sqlEx.getMessage)
					StationIdNameList(stationIdNameList.toList)
			} finally {
				if (conn != null) {
					conn.close()
				}
				StationIdNameList(stationIdNameList.toList)
			}
		} catch {
			case sqlEx: SQLException =>
				log.error("**** ERROR: Thread[" + -1 + "] getStationIdNameList(2) - SQLException: " + sqlEx.getMessage)
				StationIdNameList(stationIdNameList.toList)
		}
	}

	//-- 2018/8/29, Commented
//	//	MariaDB [metro_istanbul]> select * from station;
//	//	+----+-----------+-------------+------------+
//	//	| id | sensor_id | sensor_type | station_id |
//	//	+----+-----------+-------------+------------+
//	def getStationLayoutInfo(log: LoggingAdapter): StationInfoList = {
//		//		val sql = s""" SELECT *
//		//			           | FROM station ;
//		//			""".stripMargin
//		val sql = s""" SELECT *
//			           | FROM station ;
//			""".stripMargin
//		var stationInfoList = new ListBuffer[StationLayoutInfo]()
//
//		try {
//			val conn: Connection = DBDataSource.getConnection(-1)
//
//			try {
//				val prepStmt: PreparedStatement = conn.prepareStatement(sql)
//				val rs = prepStmt.executeQuery
//				while (rs.next) {
//					val sensor_id = rs.getString("sensor_id")
//					val sensor_type = rs.getString("sensor_type")
//					val station_id = rs.getString("station_id")
//					//--log.debug(s" (sensor_id, sensor_type, station_id) = ($sensor_id, $sensor_type, $station_id)")
//
//					stationInfoList += StationLayoutInfo(sensor_id, sensor_type, station_id)
//				}
//				StationInfoList(stationInfoList.toList)
//			} catch {
//				case sqlEx: SQLException =>
//					log.error("**** ERROR: Thread[" + -1 + "] getStationInfo(1) - SQLException: " + sqlEx.getMessage)
//					StationInfoList(stationInfoList.toList)
//			} finally {
//				if (conn != null) {
//					conn.close()
//				}
//				StationInfoList(stationInfoList.toList)
//			}
//		} catch {
//			case sqlEx: SQLException =>
//				log.error("**** ERROR: Thread[" + -1 + "] getStationInfo(2) - SQLException: " + sqlEx.getMessage)
//				StationInfoList(stationInfoList.toList)
//		}
//	}
}
