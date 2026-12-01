#include "jcl_wifi.h"

#include <ctype.h>
#include <stdio.h>
#include <string.h>

#include "esp_event.h"
#include "esp_log.h"
#include "esp_netif.h"
#include "esp_netif_sntp.h"
#include "esp_timer.h"
#include "esp_wifi.h"
#include "freertos/FreeRTOS.h"
#include "freertos/semphr.h"
#include "jcl_rpc.h"
#include "jcl_status.h"
#include "jcl_no_heap.h"

static const char *TAG = "net";

#define BACKOFF_MIN_MS 1000
#define BACKOFF_MAX_MS 60000
#define SCAN_MAX       20

static esp_netif_t          *s_netif;
static esp_timer_handle_t    s_reconnect_timer;
static SemaphoreHandle_t     s_lock;
static StaticSemaphore_t     s_lock_buf;
static volatile bool         s_hold; /* suppress auto-reconnect during a scan */
static uint32_t              s_backoff_ms = BACKOFF_MIN_MS;
static wifi_ap_record_t      s_scan_recs[SCAN_MAX];
static const jcl_wifi_cfg_t *s_cfg;

static bool                  have_ssid(void) { return s_cfg->ssid[0] != '\0'; }

static void                  changed(void) {
    if (s_cfg->on_change) s_cfg->on_change();
}

static void connect_now(void) {
    if (!have_ssid() || s_hold) {
        return;
    }
    ESP_LOGI(TAG, "connecting to \"%s\"", s_cfg->ssid);
    esp_wifi_connect();
}

static void reconnect_cb(void *arg) { connect_now(); }

static void on_event(void *arg, esp_event_base_t base, int32_t id, void *data) {
    if (base == WIFI_EVENT && id == WIFI_EVENT_STA_START) {
        connect_now();
    } else if (base == WIFI_EVENT && id == WIFI_EVENT_STA_DISCONNECTED) {
        wifi_event_sta_disconnected_t *d   = data;
        bool                           was = jcl_status_has(JCL_ST_WIFI);
        jcl_status_clear(JCL_ST_WIFI);
        if (was) {
            ESP_LOGW(TAG, "disconnected, reason %d", d->reason);
        } else {
            ESP_LOGW(TAG, "connect failed, reason %d, retry in %lu ms", d->reason, (unsigned long)s_backoff_ms);
        }
        changed();
        if (!s_hold && have_ssid()) {
            esp_timer_stop(s_reconnect_timer);
            esp_timer_start_once(s_reconnect_timer, (uint64_t)s_backoff_ms * 1000);
            s_backoff_ms = s_backoff_ms * 2 > BACKOFF_MAX_MS ? BACKOFF_MAX_MS : s_backoff_ms * 2;
        }
    } else if (base == IP_EVENT && id == IP_EVENT_STA_GOT_IP) {
        ip_event_got_ip_t *e = data;
        ESP_LOGI(TAG, "got ip " IPSTR, IP2STR(&e->ip_info.ip));
        jcl_status_set(JCL_ST_WIFI);
        s_backoff_ms = BACKOFF_MIN_MS;
        changed();
    }
}

static void set_hostname(void) {
    char        host[32];
    const char *n = s_cfg->hostname;
    size_t      j = 0;
    for (size_t i = 0; n[i] && j < sizeof(host) - 1; i++) {
        char c    = n[i];
        host[j++] = (isalnum((unsigned char)c) || c == '-') ? c : '-';
    }
    host[j] = '\0';
    esp_netif_set_hostname(s_netif, host);
}

static void time_synced(struct timeval *tv) { jcl_status_set(JCL_ST_TIME); }

void        jcl_wifi_init(const jcl_wifi_cfg_t *wcfg) {
    s_cfg  = wcfg;
    s_lock = xSemaphoreCreateMutexStatic(&s_lock_buf);

    /* Everything below allocates inside ESP-IDF, once, at boot. */
    ESP_ERROR_CHECK(esp_netif_init());
    ESP_ERROR_CHECK(esp_event_loop_create_default());
    s_netif                = esp_netif_create_default_wifi_sta();

    wifi_init_config_t cfg = WIFI_INIT_CONFIG_DEFAULT();
    ESP_ERROR_CHECK(esp_wifi_init(&cfg));
    ESP_ERROR_CHECK(esp_wifi_set_storage(WIFI_STORAGE_RAM)); /* we persist creds ourselves */
    ESP_ERROR_CHECK(esp_event_handler_register(WIFI_EVENT, ESP_EVENT_ANY_ID, on_event, NULL));
    ESP_ERROR_CHECK(esp_event_handler_register(IP_EVENT, IP_EVENT_STA_GOT_IP, on_event, NULL));

    esp_timer_create_args_t ta = {.callback = reconnect_cb, .name = "wifi_reconnect"};
    ESP_ERROR_CHECK(esp_timer_create(&ta, &s_reconnect_timer));

    const jcl_wifi_cfg_t *c = wcfg;
    if (have_ssid()) {
        wifi_config_t wc = {0};
        strncpy((char *)wc.sta.ssid, c->ssid, sizeof(wc.sta.ssid));
        strncpy((char *)wc.sta.password, c->pass, sizeof(wc.sta.password));
        wc.sta.threshold.authmode = c->pass[0] ? WIFI_AUTH_WPA2_PSK : WIFI_AUTH_OPEN;
        wc.sta.pmf_cfg.capable    = true;
        wc.sta.scan_method        = WIFI_ALL_CHANNEL_SCAN;
        wc.sta.sort_method        = WIFI_CONNECT_AP_BY_SIGNAL;
        ESP_ERROR_CHECK(esp_wifi_set_mode(WIFI_MODE_STA));
        ESP_ERROR_CHECK(esp_wifi_set_config(WIFI_IF_STA, &wc));
    } else {
        ESP_ERROR_CHECK(esp_wifi_set_mode(WIFI_MODE_STA));
    }
    set_hostname();
    ESP_ERROR_CHECK(esp_wifi_start());
    /* Required for Wi-Fi / BLE coexistence. */
    ESP_ERROR_CHECK(esp_wifi_set_ps(WIFI_PS_MIN_MODEM));
    /* Some boards can't transmit cleanly at full power: their frames are never
     * received and connects fail with AUTH_EXPIRE. Units of 0.25 dBm. */
    esp_wifi_set_max_tx_power((int8_t)(c->tx_dbm * 4));

    if (c->ntp[0]) {
        esp_sntp_config_t sc = ESP_NETIF_SNTP_DEFAULT_CONFIG(c->ntp);
        sc.sync_cb           = time_synced;
        esp_netif_sntp_init(&sc);
    }
}

bool   jcl_wifi_connected(void) { return jcl_status_has(JCL_ST_WIFI); }

int8_t jcl_wifi_rssi(void) {
    wifi_ap_record_t ap;
    if (jcl_status_has(JCL_ST_WIFI) && esp_wifi_sta_get_ap_info(&ap) == ESP_OK) {
        return ap.rssi;
    }
    return 0;
}

void jcl_wifi_ip(char *buf, int cap) {
    esp_netif_ip_info_t ip;
    if (jcl_status_has(JCL_ST_WIFI) && esp_netif_get_ip_info(s_netif, &ip) == ESP_OK) {
        snprintf(buf, cap, IPSTR, IP2STR(&ip.ip));
    } else {
        buf[0] = '\0';
    }
}

int jcl_wifi_scan(jcl_wifi_ap_t *out, int max) {
    xSemaphoreTake(s_lock, portMAX_DELAY);

    /* A scan can't run while the station is trying to connect. */
    bool interrupted = false;
    if (!jcl_status_has(JCL_ST_WIFI) && have_ssid()) {
        s_hold = true;
        esp_timer_stop(s_reconnect_timer);
        esp_wifi_disconnect();
        interrupted = true;
    }

    wifi_scan_config_t sc  = {.show_hidden = false};
    int                n   = 0;
    esp_err_t          err = esp_wifi_scan_start(&sc, true);
    if (err == ESP_OK) {
        /* Copies up to SCAN_MAX records and frees the driver's list. */
        uint16_t count = SCAN_MAX;
        esp_wifi_scan_get_ap_records(&count, s_scan_recs);
        for (int i = 0; i < count && n < max; i++) {
            const char *ssid = (const char *)s_scan_recs[i].ssid;
            if (!ssid[0]) {
                continue;
            }
            /* De-duplicate SSIDs (mesh / multi-AP), keep the strongest (first). */
            bool dup = false;
            for (int j = 0; j < n; j++) {
                if (strcmp(out[j].ssid, ssid) == 0) {
                    dup = true;
                    break;
                }
            }
            if (dup) {
                continue;
            }
            strncpy(out[n].ssid, ssid, sizeof(out[n].ssid) - 1);
            out[n].ssid[sizeof(out[n].ssid) - 1] = '\0';
            out[n].rssi                          = s_scan_recs[i].rssi;
            out[n].channel                       = s_scan_recs[i].primary;
            out[n].auth                          = s_scan_recs[i].authmode;
            n++;
        }
    } else {
        ESP_LOGW(TAG, "scan failed: %s", esp_err_to_name(err));
        n = -1;
    }

    if (interrupted) {
        s_hold = false;
        connect_now();
    }
    xSemaphoreGive(s_lock);
    return n;
}

static bool m_wifi_scan(jcl_rpc_ctx_t *ctx, const jr_t *r, int p, jw_t *w) {
    static jcl_wifi_ap_t aps[16]; /* RPC task only */
    int                  n = jcl_wifi_scan(aps, 16);
    if (n < 0) {
        JCL_RPC_FAIL(ctx, JCL_RPC_ERR_INTERNAL, "scan failed");
    }
    jw_key(w, "aps");
    jw_arr(w);
    for (int i = 0; i < n; i++) {
        jw_obj(w);
        jw_kstr(w, "ssid", aps[i].ssid);
        jw_kint(w, "rssi", aps[i].rssi);
        jw_kint(w, "ch", aps[i].channel);
        jw_kint(w, "auth", aps[i].auth);
        jw_obj_end(w);
    }
    jw_arr_end(w);
    return true;
}

static const jcl_rpc_method_t k_methods[] = {
    {"wifi.scan", true, m_wifi_scan},
};

void jcl_wifi_register_rpc(void) { jcl_rpc_register(k_methods, 1); }
