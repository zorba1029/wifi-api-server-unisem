package com.unisem.metrobus.api.services

import java.sql.Timestamp
import java.time.LocalDateTime
import java.time.format.DateTimeFormatter

import akka.actor.{Actor, ActorLogging}
import com.unisem.metrobus.api.dbi.DBI
import com.unisem.metrobus.api.receiver.MetrobusApiServiceMain


object MetrobusApiService {
	val dateFormatter: DateTimeFormatter = DateTimeFormatter.ofPattern("yyyy_MM_dd")
	val dtf: DateTimeFormatter = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss")
}


class MetrobusApiService extends Actor with ActorLogging {
	import com.unisem.metrobus.api.messages.ApiMessages._

	override def receive: Receive = {
		case wifiStatusReport: WifiStatusReport =>
			log.info(s"=================> WifiStatusReport ------------------------------")
			val (reportInt, powerMin) = handleStatusReport(wifiStatusReport)
			log.info(s"    [*] ----> WifiStatusReport[Response] - (sensorID: reportInt, powerMin) = (${wifiStatusReport.sensorID}: $reportInt, $powerMin) ")
			sender() ! WifiStatusResponse(reportInt, powerMin)

		case SensorStationInfoRequest =>
			val requester = sender()
			val stationInfoList: SensorStationInfoList = getStationLayoutInfo()
			requester ! stationInfoList

			//-- 2018/8/30, ADDED
		case StationIdNameListRequest =>
			val requester = sender()
			val stationIdNameList: StationIdNameList = getStationIdNameList()
			requester ! stationIdNameList

		case _ =>
			log.warning(s"receive() in WifiAnalyzer: Nothing...")
	}

	def handleStatusReport(report: WifiStatusReport): (Int, Int) = {
		log.info(s"==>> handleStatusReport() - $report ====")

		//------------------------------------------------------------------------------
		def writeToStatusReportTable(report: WifiStatusReport): Unit = {
			//----------------------------------------
			//-- 2018/4/26, MODIFIED - apply timezone_delta hours
			//-- val timestamp = (Timestamp.valueOf(report.timestamp.format(dtf)).getTime / 1000).toInt
			val timestamp = (Timestamp.valueOf(report.timestamp.format(MetrobusApiService.dtf)).getTime / 1000).toInt
			val currentDateTime: LocalDateTime = LocalDateTime.now
			val adjustedDT: LocalDateTime = currentDateTime.plusHours(MetrobusApiServiceMain.TIMEZONE_DELTA)
			val oneHourAgo = adjustedDT.minusHours(1)
			val oneHourAgoTS = (Timestamp.valueOf(oneHourAgo).getTime / 1000).toInt

			log.info(s"  -->> writeToStatusReportTable() - ${report.timestamp} -> $timestamp, $oneHourAgoTS")
			DBI.writeToStatusReportTable(report, log)
		}

		//------------------------------------------------------------------------------
		def updateSensorStatusInfo(report: WifiStatusReport): Unit = {
			//----------------------------------------
			//-- 2018/4/26, MODIFIED - apply timezone_delta hours
			//-- val nowTimestamp = (Timestamp.valueOf(LocalDateTime.now()).getTime / 1000).toInt
			val currentDateTime: LocalDateTime = LocalDateTime.now
			val adjustedDT: LocalDateTime = currentDateTime.plusHours(MetrobusApiServiceMain.TIMEZONE_DELTA)
			val nowTimestamp = (Timestamp.valueOf(adjustedDT).getTime / 1000).toInt

			val clientIP = report.clientIP.toOption.map(_.getHostAddress).getOrElse("unknown")
			log.info(s"  -->> updateSensorStatusInfo() - ${report.timestamp} -> $nowTimestamp, $clientIP")
			DBI.updateSensorStatusInfo(report, log)
		}

		//------------------------------------------------------------------------------
		//		def cleanUpSensorMonitorTable() = {
		//			val nowTime = LocalDateTime.now()
		//			DBI.cleanupSensorMonitorTable(nowTime, log)
		//		}

		//------------------------------------------------------------------------------
		def getSensorData(sensorID: String): (Int, Int) = {
			val (reportInt, powerMin) = DBI.getSensorData(sensorID.toInt, log)
			(reportInt, powerMin)
		}

		//------------------------------------------------------------------------------
		//------------------------------------------------------------------------------
		writeToStatusReportTable(report)
		updateSensorStatusInfo(report)

		//-------------------------------------
		//-- Clean-Up sensor monitor table every 60 minutes instead of every wifi-data received
		//--		cleanUpSensorMonitorTable()
		val (reportInt, powerMin) = getSensorData(report.sensorID)
		log.info(s"  -->> handleStatusReport() - reportInt: [$reportInt], powerMin: [$powerMin] ====")

		(reportInt, powerMin)
	}

	protected def getStationLayoutInfo: SensorStationInfoList = {
		log.info(s"  -->> getStationLayoutInfo() -  ====")
		val stationInfoList: SensorStationInfoList = DBI.getStationLayoutInfo(log)
		//--log.debug(s"  -->> getStationLayoutInfo() ${stationInfoMap} ====")
		//--stationInfoList.items.foreach(item => log.debug(s"  -->> getStationLayoutInfo() ${item} ===="))
		stationInfoList
	}

	//-- 2018/8/30, ADDED
	protected def getStationIdNameList: StationIdNameList = {
		log.info(s"  -->> getStationIdNameList() -  ====")
		val stationIdNameList: StationIdNameList = DBI.getStationIdNameList(log)
		//--log.debug(s"  -->> getStationIdNameList() ${stationIdNameList} ====")
		//--stationIdNameList.items.foreach(item => log.debug(s"  -->> getStationIdNameList() ${item} ===="))
		stationIdNameList
	}
}