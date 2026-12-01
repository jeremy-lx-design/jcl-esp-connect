# jcl-esp-connect: Wi-Fi station, MQTT session for managed devices, network rollback. ESP-IDF.
cmake_minimum_required(VERSION 3.16)
if(ESP_PLATFORM)
    idf_component_register(SRCS "src/jcl_wifi.c" "src/jcl_mqtt_session.c" "src/jcl_peers.c" "src/jcl_netguard.c"
                           INCLUDE_DIRS "include"
                           REQUIRES jcl-json jcl-devrpc jcl-ota jcl-settings jcl-esp-base
                                    esp_wifi esp_netif esp_event esp_timer mqtt)
    return()
endif()
