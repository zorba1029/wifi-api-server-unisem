package com.unisem.metrobus.api.common

import java.net.URLDecoder

import akka.http.scaladsl.unmarshalling.{FromEntityUnmarshaller, Unmarshaller}
import org.slf4j.LoggerFactory

final case class IncomingStatusReport(sensorID: String, password: String, uptime: String, wifiEvents: String,
                                      wifiDevices: String, version: String)

//---------------------------------------------
//	sensorId    = int(request.form['id'])
//	password    = request.form['pass']
//	uptime      = int(request.form['uptime'])
//	wifiEvents  = int(request.form['wifiEvents'])
//	wifiDevices = int(request.form['wifiDevices'])
//	--timestamp   = int(time.time())
//	version     = request.form['version']
//---------------------------------------------
//	uniqueWifiEvents -> 137
//	wifiEvents -> 1568
//	version -> 4.2
//	id -> 903
//	pass -> 903
//	uptime -> 866593
//	--time -> 1517906266
//	wifiDevices -> 53
//---------------------------------------------

object IncomingStatusReport {
	val log = LoggerFactory.getLogger(classOf[IncomingStatusReport])

	def unmarshall(data: String): IncomingStatusReport = {

		log.info(s"IncomingStatusReport - data: $data ")

		val decodedData = URLDecoder.decode(data, "UTF-8")
		val kvMap = decodedData.split("&").map( item => {
			val kv = item.split("=")
			kv(0) -> kv(1)
		}).toMap

		IncomingStatusReport(kvMap("id"), kvMap("pass"), kvMap("uptime"), kvMap("wifiEvents"), kvMap("wifiDevices"), kvMap("version"))
	}
}

trait IncomingWifiStatusReportMarshallHelper {
	implicit val unmarshallerEntityStatusReport: FromEntityUnmarshaller[IncomingStatusReport] = {
		Unmarshaller.stringUnmarshaller.map(IncomingStatusReport.unmarshall)
	}

}