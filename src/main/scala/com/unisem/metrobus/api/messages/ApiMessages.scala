package com.unisem.metrobus.api.messages

import java.time.LocalDateTime
import akka.http.scaladsl.model.RemoteAddress


object ApiMessages {
	case class WifiEventData(sensorID: String, password: String, datetime: LocalDateTime, events: String,
	                         version: Option[String] = None, clientIP: RemoteAddress)

	case class DevRecordExt(sensorID: String, password: String, datetime: LocalDateTime, mac: String,
	                        power: Int, dsStatus: Int, monitorFlag: Int = 0, visitorId: Int = -1)

	case class ListDevRecordExt(records: Array[DevRecordExt], clientIP: RemoteAddress)

	case class WifiStatusReport(sensorID: String, password: String, uptime: String, wifiEvents: String,
	                            wifiDevices: String, timestamp: LocalDateTime, version: String, clientIP: RemoteAddress)

	case class WifiStatusResponse(reportInt: Int = 0, powerMin: Int = 0)

	case object SensorStationInfoRequest

	case class SensorStationInfoResponse()

	case class StationLayoutInfo(sensorID: String, sensorType: String, stationID: String)

	case class SensorStationInfoList(items: List[StationLayoutInfo])

	//-- 2018/8/30, ADDED
	case object StationIdNameListRequest

	case class StationIdNameListResponse()

	case class StationIdName(stationID: String, stationName: String)

	case class StationIdNameList(items: List[StationIdName])
}
