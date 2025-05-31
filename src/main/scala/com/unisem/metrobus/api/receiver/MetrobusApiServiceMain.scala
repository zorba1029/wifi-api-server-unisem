/**
	* Copyright (C) 2017 Unisem Inc. <http://www.unisem.co.kr>
	*/
package com.unisem.metrobus.api.receiver

import java.time.LocalDateTime

import akka.Done
import akka.actor.{ActorRef, ActorSystem, Props}
import akka.http.scaladsl.Http
import akka.http.scaladsl.marshallers.sprayjson.SprayJsonSupport
import akka.http.scaladsl.model.{ContentTypes, HttpEntity, HttpResponse, StatusCodes}
import akka.http.scaladsl.server.{HttpApp, Route}
import akka.http.scaladsl.settings.ServerSettings
import akka.pattern.ask
import akka.routing.RoundRobinPool
import akka.stream.ActorMaterializer
import akka.util.Timeout
import com.typesafe.config.ConfigFactory

import com.unisem.metrobus.api.common.{IncomingStatusReport,
																			IncomingWifiDataMarshallHelper,
																			IncomingWifiStatusReportMarshallHelper}
import com.unisem.metrobus.api.dbi.DBDataSource
import com.unisem.metrobus.api.messages.ApiMessages._
import com.unisem.metrobus.api.services.MetrobusApiService
import spray.json.DefaultJsonProtocol

import scala.concurrent.duration._
import scala.concurrent.{Future, _}
import scala.util.{Failure, Success}


trait StationInfoJsonSupport extends SprayJsonSupport with DefaultJsonProtocol {
	implicit val stationInfoFormat = jsonFormat3(StationLayoutInfo)
	implicit val stationInfoListFormat = jsonFormat1(SensorStationInfoList)

	//-- 2018/8/30, ADDED
	implicit val stationIdNameFormat = jsonFormat2(StationIdName)
	implicit val stationIdNameListFormat = jsonFormat1(StationIdNameList)
}


class MetrobusApiServer(apiServiceActor: ActorRef) extends HttpApp
		with IncomingWifiDataMarshallHelper
		with IncomingWifiStatusReportMarshallHelper
		with StationInfoJsonSupport
{
	implicit val timeout = Timeout(5 seconds)

	//=========================================================
	override def routes: Route = {
		statusReport ~ statusMessage ~ stationLayoutInfo ~ stationIdNameList
	}

	//=========================================================
	//-- path("/StatusReport")
	//--------------------------
	protected def statusReport: Route = path("StatusReport") {
		post {
			extractClientIP { clientIP =>
				val sys = systemReference.get()
				sys.log.info(s"[**] GET StatusReport[Request] - (clientIP) = (${clientIP})")

				entity(as[IncomingStatusReport]) { wifiStatus =>
					//-- 2018/4/26, MODIFIED timezone_delta value
					//--------------------------------------------------
					//-- *** adjust current DateTime: - 2 hours : Turkey Metro Subway
					//-- LocalDateTime adjustedDT = currentDateTime.minusHours(2);
					//-----------------------------------------------
					//-- adjust current DateTime: Turkey Metro Bus
					val currentDateTime: LocalDateTime = LocalDateTime.now
					val adjDateTime: LocalDateTime = currentDateTime.plusHours(MetrobusApiServiceMain.TIMEZONE_DELTA)

					val statusReport = WifiStatusReport(wifiStatus.sensorID, wifiStatus.password, wifiStatus.uptime,
																							wifiStatus.wifiEvents, wifiStatus.wifiDevices,
																							adjDateTime, wifiStatus.version, clientIP)
					val future: Future[WifiStatusResponse] = (apiServiceActor ? statusReport).mapTo[WifiStatusResponse]

					onComplete(future) {
						case Success(statusResponse) =>
							sys.log.info(s"[**] RETURN - OK statusReport[Response] - (sensorID: reportInt, powerMin) = (${wifiStatus.sensorID}: ${statusResponse.reportInt}, ${statusResponse.powerMin})")
							complete {
								StatusCodes.OK -> s"""{"status":"ok","Interval":"${statusResponse.reportInt}","Rssi":"${statusResponse.powerMin}"}"""
							}
						case Failure(ex) =>
							sys.log.info(s"[**] RETURN - ERROR statusReport[Response] - (sensorID: reportInt, powerMin) = (${wifiStatus.sensorID}: 0, 0), exception: ${ex}")
							complete {
								StatusCodes.RequestTimeout -> s"""{"status":"false","Interval":"0","Rssi":"0"}"""
							}
					}
				}
			}
		}
	}

	//=========================================================
	//-- path("/StatusMessage")
	//--------------------------
	protected def statusMessage: Route = path("StatusMessage") {
		post {
			extractClientIP { clientIP =>
				entity(as[String]) { statusMessage =>
					val sys = systemReference.get()
					sys.log.info(s"GET StatusMessage [ip: ${clientIP}]: ${statusMessage}")
					complete {
						StatusCodes.OK -> s"""{"status":"ok"}"""
					}
				}
			}
		}
	}

	//=========================================================
	//-- path("/StationLayoutInfo")
	//---------------------------------------
	//	time     = int(request.form['time'])
	//	sensorId = int(request.form['id'])
	//	msgType  = request.form['type']
	//	message  = request.form['message']
	//-->> id=199&pass=199&time=1517984393&message=startup&type=info
	type StationInfoMapType = scala.collection.mutable.HashMap[String, (String,String)]

	protected def stationLayoutInfo: Route = path("StationLayoutInfo") {
		get {
			extractClientIP { clientIP =>
				val sys = systemReference.get()
				sys.log.info(s"[**] GET StationLayoutInfo[Request] - (clientIP) = (${clientIP})")

				val futureStationInfo = (apiServiceActor ? SensorStationInfoRequest).mapTo[SensorStationInfoList]

				onComplete(futureStationInfo) {
					case Success(stationInfoList) =>
						//--stationInfoList.items.foreach(item => sys.log.info(s"[**] ${item})"))
						//--respondWithHeader(Connection("close"))
						sys.log.info(s"[**] RETURN - OK StationLayoutInfo[Response] - (sensorID - stationInfo) = (-  ${stationInfoList.items})")
						complete {
							//--StatusCodes.OK -> s"""{"status":"ok","stationLayoutInfo":"${stationInfoList}"}"""
							StatusCodes.OK -> stationInfoList.items
							//---	HttpResponse(StatusCodes.OK, entity = HttpEntity(ContentTypes.`application/json`, stationInfoList.items))
						}
					case Failure(ex)    =>
						//--respondWithHeader(Connection("close"))
						sys.log.info(s"[**] RETURN - ERROR StationLayoutInfo[Response] - (sensorID -  stationInfo) = (s -  []), exception: ${ex}")
						complete {
							StatusCodes.RequestTimeout -> s"""{"status":"fail","stationLayoutInfo":"{}"}"""
						}
				}
			}
		}
	}

	//------------------------------------------------------------------
	//-- 2018/8/30, ADDED
	//=========================================================
	//-- path("/StationIdNameList")
	//---------------------------------------
	protected def stationIdNameList: Route = path("StationIdNameList") {
		get {
			extractClientIP { clientIP =>
				val sys = systemReference.get()
				sys.log.info(s"[**] GET StationNameList[Request] - (clientIP) = (${clientIP})")

				val futureStationIdNameList = (apiServiceActor ? StationIdNameListRequest).mapTo[StationIdNameList]

				onComplete(futureStationIdNameList) {
					case Success(stationNameList) =>
						//--stationInfoList.items.foreach(item => sys.log.info(s"[**] ${item})"))
						//--respondWithHeader(Connection("close"))
						sys.log.info(s"[**] RETURN - OK StationIdNameList[Response] - (stationID - stationName) = (-  ${stationNameList.items})")
						complete {
							//--StatusCodes.OK -> s"""{"status":"ok","stationLayoutInfo":"${stationInfoList}"}"""
							StatusCodes.OK -> stationNameList.items
							//---	HttpResponse(StatusCodes.OK, entity = HttpEntity(ContentTypes.`application/json`, stationInfoList.items))
						}
					case Failure(ex)    =>
						//--respondWithHeader(Connection("close"))
						sys.log.info(s"[**] RETURN - ERROR StationIdNameList[Response] - (stationID -  stationName) = (s -  []), exception: ${ex}")
						complete {
							StatusCodes.RequestTimeout -> s"""{"status":"fail","stationNameInfo":"{}"}"""
						}
				}
			}
		}
	}

	override protected def postHttpBinding(binding: Http.ServerBinding): Unit = {
		super.postHttpBinding(binding)
		val sys = systemReference.get()
		sys.log.info(s"Running on [${sys.name}] actor system")
	}

	override protected def postHttpBindingFailure(cause: Throwable): Unit = {
		super.postHttpBindingFailure(cause)
		val sys = systemReference.get()
		sys.log.info(s"The server could not be started due to $cause")
	}

	override protected def waitForShutdownSignal(system: ActorSystem)(implicit ec: ExecutionContext): Future[Done] = {
		val promise = Promise[Done]()
		sys.addShutdownHook {
			DBDataSource.close()
			promise.success(Done)
		}
		promise.future
	}
}


object MetrobusApiServiceMain extends App {
	implicit val actorSystem: ActorSystem = ActorSystem("metrobus-api-server-akka")
	implicit val materializer: ActorMaterializer = ActorMaterializer()
	implicit val executionContext: ExecutionContextExecutor = actorSystem.dispatcher

	DBDataSource()
	val appConf = ConfigFactory.load()
	val serverIP = appConf.getString("server-ip")
	val serverPort = appConf.getInt("server-port")
	//-- 2018/4/26, ADDED timezone_delta option value
	val TIMEZONE_DELTA: Int = appConf.getInt("timezone_delta")

	val apiServiceActor: ActorRef = actorSystem.actorOf(RoundRobinPool(10).props(Props[MetrobusApiService]))

	new MetrobusApiServer(apiServiceActor).startServer(serverIP, serverPort, ServerSettings(ConfigFactory.load), actorSystem)
	actorSystem.terminate()
}



//-- RUN
// cd secure-wifi-server-akka-slick/target/scala-2.11
// java -Dconfig.file=myconf.conf -cp secure-wifi-server-as.jar com.unisem.wifiServer.receiver.WifiReceiverMain