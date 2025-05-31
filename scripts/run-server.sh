#!/usr/bin/env bash
nohup java -Dconfig.file=myconf.conf -cp ./metrobus-api-service.jar com.unisem.metrobus.api.receiver.MetrobusApiServiceMain > /dev/null 2>&1 &
#nohup java -Dconfig.file=myconf.conf -cp ./secure-wifi-server-as-slick.jar com.unisem.wifiServer.receiver.WifiReceiverMain > /dev/null 2>&1 &