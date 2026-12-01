#include "jcl_mqtt_session.h"

#include <stdio.h>
#include <string.h>

#include "esp_log.h"
#include "freertos/FreeRTOS.h"
#include "freertos/semphr.h"
#include "jcl_json.h"
#include "jcl_rpc.h"
#include "jcl_settings.h"
#include "jcl_status.h"
#include "mqtt_client.h"
#include "session_priv.h"
#include "jcl_no_heap.h"

static const char *TAG = "mqtt";

#define STATUS_MAX 512
#define TOPIC_MAX  128

static const jcl_mqtt_session_cfg_t *s_cfg;
static esp_mqtt_client_handle_t      s_client;
static char                          s_base[TOPIC_MAX - 16];      /* <prefix>/<system>/node/<id>/ */
static char                          s_root[TOPIC_MAX - 32];      /* <prefix>/<system>/node/ */
static char                          s_topic_status[TOPIC_MAX];
static char                          s_topic_cmd[TOPIC_MAX];      /* in:  signed RPC requests */
static char                          s_topic_rsp[TOPIC_MAX];      /* out: RPC responses */
static char                          s_topic_ota[TOPIC_MAX];      /* out: update progress */
static char                          s_topic_ota_req[TOPIC_MAX];  /* out: chunk requests */
static char                          s_topic_ota_data[TOPIC_MAX]; /* in:  chunks */
static char                          s_topic_settings[TOPIC_MAX]; /* out: retained settings */
static volatile bool                 s_settings_dirty = true;
static char                          s_settings_buf[1280];        /* tick caller only */

/* Status is built from two tasks (MQTT connect event, periodic publisher). */
static SemaphoreHandle_t             s_status_lock;
static StaticSemaphore_t             s_status_lock_buf;
static char                          s_status[STATUS_MAX];

/* Incoming command assembly (MQTT task only). */
static char                          s_cmd[JCL_RPC_MAX_REQ + 1];
static enum { IN_NONE, IN_CMD, IN_OTA } s_in;

/* OTA progress / chunk requests (OTA task only). */
static char        s_ota_buf[192];
static char        s_req_buf[64];

static const char *LWT = "{\"online\":false}";

static void        publish_status(esp_mqtt_client_handle_t client) {
    xSemaphoreTake(s_status_lock, portMAX_DELAY);
    int len = s_cfg->build_status ? s_cfg->build_status(s_status, sizeof(s_status)) : -1;
    if (len > 0) {
        /* QoS 0: esp-mqtt only allocates (outbox) for QoS > 0. Retained, and
         * republished periodically, so a lost message is harmless. */
        esp_mqtt_client_publish(client, s_topic_status, s_status, len, 0, 1);
    }
    xSemaphoreGive(s_status_lock);
}

static bool topic_is(const esp_mqtt_event_handle_t ev, const char *t) {
    size_t n = strlen(t);
    return ev->topic_len == (int)n && memcmp(ev->topic, t, n) == 0;
}

static void on_data(esp_mqtt_event_handle_t ev) {
    /* Large messages arrive in fragments; only the first carries the topic. */
    if (ev->current_data_offset == 0) {
        s_in = topic_is(ev, s_topic_cmd) ? IN_CMD : topic_is(ev, s_topic_ota_data) ? IN_OTA : IN_NONE;
        if (s_in == IN_NONE && peers_on_data(ev)) return;
    }
    size_t off = (size_t)ev->current_data_offset, len = (size_t)ev->data_len, total = (size_t)ev->total_data_len;
    if (s_in == IN_OTA) {
        jcl_ota_on_data(ev->data, len, off, total);
    } else if (s_in == IN_CMD) {
        if (total > sizeof(s_cmd) - 1 || off + len > total) {
            return;
        }
        memcpy(s_cmd + off, ev->data, len);
        if (off + len == total && !jcl_rpc_submit_mqtt(s_cmd, total)) {
            ESP_LOGW(TAG, "command dropped (busy)");
        }
    }
}

static void on_event(void *arg, esp_event_base_t base, int32_t id, void *data) {
    esp_mqtt_event_handle_t ev = data;
    switch ((esp_mqtt_event_id_t)id) {
    case MQTT_EVENT_CONNECTED:
        ESP_LOGI(TAG, "connected");
        jcl_status_set(JCL_ST_SERVER);
        esp_mqtt_client_subscribe(ev->client, s_topic_cmd, 0);
        esp_mqtt_client_subscribe(ev->client, s_topic_ota_data, 0);
        peers_on_connect(ev->client);
        if (s_cfg->on_connect) s_cfg->on_connect();
        publish_status(ev->client);
        s_settings_dirty = true;
        jcl_ota_on_healthy(); /* a freshly updated image has proven itself */
        break;
    case MQTT_EVENT_DISCONNECTED:
        if (jcl_status_has(JCL_ST_SERVER)) {
            ESP_LOGW(TAG, "disconnected");
        }
        jcl_status_clear(JCL_ST_SERVER);
        if (s_cfg->on_disconnect) s_cfg->on_disconnect();
        break;
    case MQTT_EVENT_DATA: on_data(ev); break;
    case MQTT_EVENT_ERROR:
        if (ev->error_handle->error_type == MQTT_ERROR_TYPE_CONNECTION_REFUSED) {
            ESP_LOGW(TAG, "connection refused (%d)", ev->error_handle->connect_return_code);
        }
        break;
    default: break;
    }
}

static void on_settings(const uint32_t *changed, jcl_set_src_t src, void *ctx) { s_settings_dirty = true; }

void        jcl_mqtt_session_tick(void) {
    peers_tick();
    if (!s_client || !jcl_status_has(JCL_ST_SERVER) || !s_settings_dirty) {
        return;
    }
    s_settings_dirty = false;
    jw_t w;
    jw_init(&w, s_settings_buf, sizeof(s_settings_buf));
    jw_obj(&w);
    jcl_settings_to_json(&w);
    jw_obj_end(&w);
    if (!jw_failed(&w)) {
        esp_mqtt_client_publish(s_client, s_topic_settings, s_settings_buf, (int)w.len, 0, 1);
    }
}

void jcl_mqtt_session_init(const jcl_mqtt_session_cfg_t *cfg) {
    s_cfg = cfg;
    jcl_settings_subscribe(on_settings, NULL);
    s_status_lock = xSemaphoreCreateMutexStatic(&s_status_lock_buf);
    peers_init();

    if (!cfg->uri[0]) {
        ESP_LOGI(TAG, "no broker configured");
        return;
    }
    const char *sys = cfg->system[0] ? cfg->system : "unadopted";
    snprintf(s_root, sizeof(s_root), "%s/%s/node/", cfg->prefix, sys);
    snprintf(s_base, sizeof(s_base), "%s%s/", s_root, cfg->id);
#define TOPIC(buf, leaf) snprintf(buf, sizeof(buf), "%s" leaf, s_base)
    TOPIC(s_topic_status, "status");
    TOPIC(s_topic_cmd, "cmd");
    TOPIC(s_topic_rsp, "rsp");
    TOPIC(s_topic_ota, "ota");
    TOPIC(s_topic_ota_req, "ota/req");
    TOPIC(s_topic_ota_data, "ota/data");
    TOPIC(s_topic_settings, "settings");
#undef TOPIC

    esp_mqtt_client_config_t mc = {
        .broker.address.uri                  = cfg->uri,
        .credentials.username                = cfg->user[0] ? cfg->user : NULL,
        .credentials.authentication.password = cfg->pass[0] ? cfg->pass : NULL,
        .credentials.client_id               = cfg->id,
        .session.last_will =
            {
                                .topic  = s_topic_status,
                                .msg    = LWT,
                                .qos    = 1,
                                .retain = 1,
                                },
        .session.keepalive            = 15,
        .network.reconnect_timeout_ms = 5000,
        .buffer.size                  = 4 + JCL_OTA_CHUNK + 256, /* inbound: commands and OTA chunks in one piece */
        .buffer.out_size              = 1024, /* larger publishes are streamed through it */
    };
    /* One-time allocations inside esp-mqtt happen here, at boot. */
    s_client = esp_mqtt_client_init(&mc);
    if (!s_client) {
        ESP_LOGE(TAG, "client init failed (uri \"%s\")", cfg->uri);
        return;
    }
    esp_mqtt_client_register_event(s_client, ESP_EVENT_ANY_ID, on_event, NULL);
    esp_mqtt_client_start(s_client);
}

bool                     jcl_mqtt_session_connected(void) { return jcl_status_has(JCL_ST_SERVER); }

esp_mqtt_client_handle_t session_client(void) { return s_client; }
bool                     session_connected(void) { return s_client && jcl_status_has(JCL_ST_SERVER); }
const char              *session_root(void) { return s_root; }
const char              *session_self(void) { return s_cfg->id; }

bool                     jcl_mqtt_session_publish(const char *leaf, const char *data, size_t len, bool retain) {
    if (!s_client || !jcl_status_has(JCL_ST_SERVER)) {
        return false;
    }
    char topic[TOPIC_MAX];
    snprintf(topic, sizeof(topic), "%s%s", s_base, leaf);
    return esp_mqtt_client_publish(s_client, topic, data, (int)len, 0, retain) >= 0;
}

void jcl_mqtt_session_publish_status(void) {
    if (s_client && jcl_status_has(JCL_ST_SERVER)) {
        publish_status(s_client);
    }
}

void jcl_mqtt_session_send_rpc(const char *json, size_t len) {
    if (s_client && jcl_status_has(JCL_ST_SERVER)) {
        esp_mqtt_client_publish(s_client, s_topic_rsp, json, (int)len, 0, 0);
    }
}

static bool ota_ready(void) { return jcl_status_has(JCL_ST_SERVER); }

static void ota_progress(const char *state, int pct, const char *msg) {
    if (!s_client || !jcl_status_has(JCL_ST_SERVER)) {
        return;
    }
    jw_t w;
    jw_init(&w, s_ota_buf, sizeof(s_ota_buf));
    jw_obj(&w);
    jw_kstr(&w, "state", state);
    if (pct >= 0) jw_kint(&w, "pct", pct);
    if (msg) jw_kstr(&w, "msg", msg);
    jw_obj_end(&w);
    if (!jw_failed(&w)) {
        esp_mqtt_client_publish(s_client, s_topic_ota, s_ota_buf, (int)w.len, 0, 0);
    }
}

static void ota_request(size_t off, size_t len) {
    if (!s_client || !jcl_status_has(JCL_ST_SERVER)) {
        return;
    }
    jw_t w;
    jw_init(&w, s_req_buf, sizeof(s_req_buf));
    jw_obj(&w);
    jw_kint(&w, "off", (int64_t)off);
    jw_kint(&w, "len", (int64_t)len);
    jw_obj_end(&w);
    esp_mqtt_client_publish(s_client, s_topic_ota_req, s_req_buf, (int)w.len, 0, 0);
}

static const jcl_ota_transport_t k_ota = {.ready = ota_ready, .request = ota_request, .progress = ota_progress};

const jcl_ota_transport_t       *jcl_mqtt_session_ota_transport(void) { return &k_ota; }
