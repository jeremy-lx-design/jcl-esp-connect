/*
 * Wi-Fi station with reconnect backoff, SNTP, and a blocking scan (also as
 * the "wifi.scan" RPC method). Set up once at boot from the given config;
 * changes need a restart.
 */
#pragma once

#include <stdbool.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

typedef struct {
    char ssid[33];
    int8_t rssi;
    uint8_t channel;
    uint8_t auth;   /* wifi_auth_mode_t */
} jcl_wifi_ap_t;

typedef struct {
    const char *ssid, *pass;     /* ssid "": stay off */
    const char *hostname;        /* sanitised to [A-Za-z0-9-] */
    int tx_dbm;                  /* max TX power, 2..20 */
    const char *ntp;             /* "" for none */
    void (*on_change)(void);     /* connected / disconnected */
} jcl_wifi_cfg_t;

/* Init the station + SNTP. cfg must stay valid. */
void jcl_wifi_init(const jcl_wifi_cfg_t *cfg);

bool jcl_wifi_connected(void);
int8_t jcl_wifi_rssi(void);
void jcl_wifi_ip(char *buf, int cap);

/* Blocking scan (a few seconds). Returns the number of APs written, -1 on failure. */
int jcl_wifi_scan(jcl_wifi_ap_t *out, int max);

/* Register "wifi.scan" (jcl-devrpc). */
void jcl_wifi_register_rpc(void);

#ifdef __cplusplus
}
#endif
