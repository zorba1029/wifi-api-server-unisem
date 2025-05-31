package com.unisem.metrobus.api.common

import java.net.URLDecoder

import akka.http.scaladsl.unmarshalling.{FromEntityUnmarshaller, Unmarshaller}
import org.slf4j.LoggerFactory

final case class IncomingWifiEventData(sensorID: String, password: String, time: Option[String] = None,
                                       format: Option[String] = None, events: String, version: Option[String] = None)

//---------------------------------------------
//-- S-100
//---------------------------------------------
//	sensorID -> 201
//	password -> pass-sen-1
//	time -> 123333
//	format -> 3
//	events -> 02%3A1E%3--bla bla --2820704 ~~~~
//---------------------------------------------
//-- S-200
//---------------------------------------------
//	sensorID -> 201
//	password -> pass-sen-1
//	events -> mac,power,dsStatus repeat
//  version -> S200-S
object IncomingWifiEventData {
	val log = LoggerFactory.getLogger(classOf[IncomingWifiEventData])

	def unmarshall(data: String) = {
		val decodedData = URLDecoder.decode(data, "UTF-8")
		val kvMap = decodedData.split("&").map( item => {
			val kv = item.split("=")
			kv(0) -> kv(1)
		}).toMap

		//val versionValue = kvMap.get("version")
		//log.debug(s"IncomingWifiEventData - $decodedData,  (*) version = ${versionValue}")

		IncomingWifiEventData(kvMap("sensorID"), kvMap("password"), kvMap.get("time"), kvMap.get("format"), kvMap("events"), kvMap.get("version"))
	}
}

trait IncomingWifiDataMarshallHelper {
	implicit val unmarshallerWifiData: FromEntityUnmarshaller[IncomingWifiEventData] = {
		Unmarshaller.stringUnmarshaller.map(IncomingWifiEventData.unmarshall)
	}
}


