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
static char                          s_base[TOPIC_MAX - 16]; /* <prefix>/<system>/node/<id>/ */
static size_t                        s_root_len, s_base_len; /* up to node/, and the whole prefix */
static volatile bool                 s_settings_dirty = true;
static char                          s_settings_buf[1280];   /* tick caller only */

/* Status is built from two tasks (MQTT connect event, periodic publisher). */
static SemaphoreHandle_t             s_status_lock;
static StaticSemaphore_t             s_status_lock_buf;
static char                          s_status[STATUS_MAX];

/* Inbound buffer. esp-mqtt only splits messages larger than it, so commands
 * and OTA chunks arrive in one piece. */
#define IN_BUF_SIZE (4 + JCL_OTA_CHUNK + 256)
_Static_assert(JCL_RPC_MAX_REQ + TOPIC_MAX + 8 <= IN_BUF_SIZE, "commands must arrive whole");

/* What the current message's fragments are (MQTT task only). */
static enum { IN_NONE, IN_CMD, IN_OTA } s_in;

/* OTA progress and chunk requests (OTA task only, one at a time). */
static char        s_ota_buf[192];

static const char *LWT = "{\"online\":false}";

/* <prefix>/<system>/node/<id>/<leaf> into t (TOPIC_MAX bytes). */
static const char *topic(char *t, const char *leaf) {
    snprintf(t, TOPIC_MAX, "%s%s", s_base, leaf);
    return t;
}

/* -1 when offline (nothing is queued). */
static int pub(const char *leaf, const char *data, size_t len, bool retain) {
    char t[TOPIC_MAX];
    return session_connected() ? esp_mqtt_client_publish(s_client, topic(t, leaf), data, (int)len, 0, retain) : -1;
}

/*
 * wait 0 from the MQTT task: esp-mqtt holds its API lock while it dispatches
 * events, and another holder of s_status_lock may be waiting for that lock in
 * esp_mqtt_client_publish, so blocking here would deadlock. That holder
 * publishes the status once the event returns, so skipping loses nothing.
 */
static void publish_status(TickType_t wait) {
    if (xSemaphoreTake(s_status_lock, wait) != pdTRUE) return;
    int len = s_cfg->build_status ? s_cfg->build_status(s_status, sizeof(s_status)) : -1;
    if (len > 0) {
        /* QoS 0: esp-mqtt only allocates (outbox) for QoS > 0. Retained, and
         * republished periodically, so a lost message is harmless. */
        pub("status", s_status, (size_t)len, true);
    }
    xSemaphoreGive(s_status_lock);
}

/* What a message is, from its topic: <base>cmd or <base>ota/data. */
static int own_kind(const esp_mqtt_event_handle_t ev) {
    if (ev->topic_len <= (int)s_base_len || memcmp(ev->topic, s_base, s_base_len)) return IN_NONE;
    const char *leaf = ev->topic + s_base_len;
    int         ll   = ev->topic_len - (int)s_base_len;
    return ll == 3 && !memcmp(leaf, "cmd", 3) ? IN_CMD : ll == 8 && !memcmp(leaf, "ota/data", 8) ? IN_OTA : IN_NONE;
}

static void on_data(esp_mqtt_event_handle_t ev) {
    /* Large messages arrive in fragments; only the first carries the topic. */
    if (ev->current_data_offset == 0) {
        s_in = own_kind(ev);
        if (s_in == IN_NONE && peers_on_data(ev)) return;
    }
    size_t off = (size_t)ev->current_data_offset, len = (size_t)ev->data_len, total = (size_t)ev->total_data_len;
    if (s_in == IN_OTA) {
        jcl_ota_on_data(ev->data, len, off, total);
    } else if (s_in == IN_CMD) {
        /* Straight into an RPC slot. Anything split is larger than a request. */
        if (off != 0 || len != total || total > JCL_RPC_MAX_REQ) {
            return;
        }
        if (!jcl_rpc_submit_mqtt(ev->data, total)) {
            ESP_LOGW(TAG, "command dropped (busy)");
        }
    }
}

static void on_event(void *arg, esp_event_base_t base, int32_t id, void *data) {
    esp_mqtt_event_handle_t ev = data;
    switch ((esp_mqtt_event_id_t)id) {
    case MQTT_EVENT_CONNECTED: {
        ESP_LOGI(TAG, "connected");
        jcl_status_set(JCL_ST_SERVER);
        char t[TOPIC_MAX];
        esp_mqtt_client_subscribe(ev->client, topic(t, "cmd"), 0);
        esp_mqtt_client_subscribe(ev->client, topic(t, "ota/data"), 0);
        peers_on_connect(ev->client);
        if (s_cfg->on_connect) s_cfg->on_connect();
        publish_status(0);
        s_settings_dirty = true;
        jcl_ota_on_healthy(); /* a freshly updated image has proven itself */
        break;
    }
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
        pub("settings", s_settings_buf, w.len, true);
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
    snprintf(s_base, TOPIC_MAX - 32, "%s/%s/node/", cfg->prefix, sys);
    s_root_len = strlen(s_base);
    snprintf(s_base + s_root_len, sizeof(s_base) - s_root_len, "%s/", cfg->id);
    s_base_len = strlen(s_base);
    char                     lwt_topic[TOPIC_MAX]; /* esp-mqtt keeps a copy */

    esp_mqtt_client_config_t mc = {
        .broker.address.uri                  = cfg->uri,
        .credentials.username                = cfg->user[0] ? cfg->user : NULL,
        .credentials.authentication.password = cfg->pass[0] ? cfg->pass : NULL,
        .credentials.client_id               = cfg->id,
        .session.last_will =
            {
                                .topic  = topic(lwt_topic, "status"),
                                .msg    = LWT,
                                .qos    = 1,
                                .retain = 1,
                                },
        .session.keepalive            = 15,
        .network.reconnect_timeout_ms = 5000,
        .buffer.size                  = IN_BUF_SIZE,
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
const char              *session_root(size_t *len) {
    *len = s_root_len;
    return s_base;
}
void session_topic(char *t, const char *id, const char *leaf) {
    snprintf(t, TOPIC_MAX, "%.*s%s/%s", (int)s_root_len, s_base, id, leaf);
}
const char *session_self(void) { return s_cfg->id; }

bool        jcl_mqtt_session_publish(const char *leaf, const char *data, size_t len, bool retain) {
    return pub(leaf, data, len, retain) >= 0;
}

void jcl_mqtt_session_publish_status(void) {
    if (s_client && jcl_status_has(JCL_ST_SERVER)) {
        publish_status(portMAX_DELAY);
    }
}

void        jcl_mqtt_session_send_rpc(const char *json, size_t len) { pub("rsp", json, len, false); }

static bool ota_ready(void) { return jcl_status_has(JCL_ST_SERVER); }

static void ota_progress(const char *state, int pct, const char *msg) {
    jw_t w;
    jw_init(&w, s_ota_buf, sizeof(s_ota_buf));
    jw_obj(&w);
    jw_kstr(&w, "state", state);
    if (pct >= 0) jw_kint(&w, "pct", pct);
    if (msg) jw_kstr(&w, "msg", msg);
    jw_obj_end(&w);
    if (!jw_failed(&w)) {
        pub("ota", s_ota_buf, w.len, false);
    }
}

static void ota_request(size_t off, size_t len) {
    jw_t w;
    jw_init(&w, s_ota_buf, 64);
    jw_obj(&w);
    jw_kint(&w, "off", (int64_t)off);
    jw_kint(&w, "len", (int64_t)len);
    jw_obj_end(&w);
    pub("ota/req", s_ota_buf, w.len, false);
}

static const jcl_ota_transport_t k_ota = {.ready = ota_ready, .request = ota_request, .progress = ota_progress};

const jcl_ota_transport_t       *jcl_mqtt_session_ota_transport(void) { return &k_ota; }
