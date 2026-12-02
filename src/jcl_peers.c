/* Peers of the same system over MQTT: list from retained statuses, signed calls. See jcl_peers.h. */
#include "jcl_peers.h"

#include <stdio.h>
#include <string.h>
#include <sys/time.h>

#include "esp_log.h"
#include "esp_timer.h"
#include "freertos/FreeRTOS.h"
#include "freertos/semphr.h"
#include "freertos/task.h"
#include "jcl_json.h"
#include "jcl_rpc.h"
#include "session_priv.h"
#include "jcl_no_heap.h"

static const char *TAG = "peers";

#define WATCH_MS  60000 /* follow the list this long after the last look */
#define SETTLE_MS 600   /* retained statuses arrive right after subscribing */
#define CALL_MS   4000  /* answer timeout */
#define RSP_MAX   1400  /* largest answer we take (callers ask for pages that fit) */
#define TOPIC_MAX 128

/* ---- list ------------------------------------------------------------ */

static SemaphoreHandle_t s_lock; /* the list */
static StaticSemaphore_t s_lock_buf;
static jcl_peer_t        s_peers[JCL_PEERS_MAX];
static int               s_n;
static volatile int64_t  s_watch_until, s_settled_at;
static volatile bool     s_watching;

static int64_t           now_ms(void) { return esp_timer_get_time() / 1000; }

static SemaphoreHandle_t s_line; /* one call at a time */
static StaticSemaphore_t s_line_buf;

void                     peers_init(void) {
    if (s_lock) return;
    s_lock = xSemaphoreCreateMutexStatic(&s_lock_buf);
    s_line = xSemaphoreCreateBinaryStatic(&s_line_buf);
    xSemaphoreGive(s_line);
}

static void init_once(void) { peers_init(); }

static void subscribe_status(esp_mqtt_client_handle_t c, bool on) {
    char t[TOPIC_MAX];
    session_topic(t, "+", "status");
    if (on) esp_mqtt_client_subscribe(c, t, 0);
    else esp_mqtt_client_unsubscribe(c, t);
}

void jcl_peers_watch(void) {
    init_once();
    s_watch_until = now_ms() + WATCH_MS;
    if (!s_watching && session_connected()) {
        s_watching   = true;
        s_settled_at = now_ms() + SETTLE_MS;
        subscribe_status(session_client(), true);
    }
}

bool jcl_peers_settling(void) { return s_watching && now_ms() < s_settled_at; }

int  jcl_peers_count(void) { return s_n; }

bool jcl_peers_get(int i, jcl_peer_t *out) {
    init_once();
    xSemaphoreTake(s_lock, portMAX_DELAY);
    bool ok = i >= 0 && i < s_n;
    if (ok) *out = s_peers[i];
    xSemaphoreGive(s_lock);
    return ok;
}

bool jcl_peers_find(const char *id, jcl_peer_t *out) {
    init_once();
    xSemaphoreTake(s_lock, portMAX_DELAY);
    bool ok = false;
    for (int i = 0; i < s_n && !ok; i++) {
        if (!strcmp(s_peers[i].id, id)) {
            *out = s_peers[i];
            ok   = true;
        }
    }
    xSemaphoreGive(s_lock);
    return ok;
}

/* Value of a top level "key":"string" in JSON we wrote ourselves (jcl-json). */
static bool json_str(const char *js, size_t len, const char *key, char *out, size_t cap) {
    char pat[24];
    int  pl = snprintf(pat, sizeof(pat), "\"%s\":\"", key);
    for (size_t i = 0; i + pl <= len; i++) {
        if (memcmp(js + i, pat, pl)) continue;
        size_t n = 0;
        for (i += pl; i < len && js[i] != '"' && n + 1 < cap; i++) {
            if (js[i] == '\\' && i + 1 < len) i++;
            out[n++] = js[i];
        }
        out[n] = 0;
        return true;
    }
    return false;
}

static bool has(const char *js, size_t len, const char *s) {
    size_t n = strlen(s);
    for (size_t i = 0; i + n <= len; i++)
        if (!memcmp(js + i, s, n)) return true;
    return false;
}

/* <root><id>/status */
static void on_status(const char *id, const char *js, size_t len) {
    jcl_peer_t p = {0};
    snprintf(p.id, sizeof(p.id), "%s", id);
    bool online = len && has(js, len, "\"online\":true");
    if (online && !json_str(js, len, "name", p.name, sizeof(p.name))) snprintf(p.name, sizeof(p.name), "%s", id);

    xSemaphoreTake(s_lock, portMAX_DELAY);
    for (int i = 0; i < s_n; i++) { /* drop the old entry */
        if (!strcmp(s_peers[i].id, p.id)) {
            memmove(&s_peers[i], &s_peers[i + 1], (s_n - i - 1) * sizeof(p));
            s_n--;
            break;
        }
    }
    if (online && s_n < JCL_PEERS_MAX) { /* insert sorted by name */
        int at = s_n;
        while (at > 0 && strcasecmp(s_peers[at - 1].name, p.name) > 0) at--;
        memmove(&s_peers[at + 1], &s_peers[at], (s_n - at) * sizeof(p));
        s_peers[at] = p;
        s_n++;
    }
    xSemaphoreGive(s_lock);
}

/* ---- calls ----------------------------------------------------------- */

static volatile jcl_peer_state_t s_state;
/* The request, then its envelope (end-aligned), then the answer. */
static char                      s_rsp[JCL_RPC_MAX_REQ];
static size_t                    s_rsp_len;
static char                      s_sub[13]; /* peer whose rsp topic we're subscribed to */
static char                      s_call_peer[13];
static int32_t                   s_call_id;
static int64_t                   s_deadline, s_last_call;
static uint64_t                  s_last_ts;

static bool                      epoch_ms(uint64_t *ms) {
    struct timeval tv;
    gettimeofday(&tv, NULL);
    *ms = (uint64_t)tv.tv_sec * 1000 + tv.tv_usec / 1000;
    return tv.tv_sec > 1700000000;
}

static void subscribe_rsp(esp_mqtt_client_handle_t c, const char *id, bool on) {
    char t[TOPIC_MAX];
    session_topic(t, id, "rsp");
    if (on) esp_mqtt_client_subscribe(c, t, 0);
    else esp_mqtt_client_unsubscribe(c, t);
}

static void fail(const char *msg) {
    s_rsp_len = (size_t)snprintf(s_rsp, sizeof(s_rsp), "%s", msg);
    s_state   = JCL_PEER_ERROR;
}

/*
 * {"msg":"<msg>","mac":"<hex>"} at the end of s_rsp, written back to front
 * over msg (s_rsp[0..len)). Every write stays above the bytes not read yet,
 * and one byte stays free, as jcl-json keeps for its terminator. Escapes and
 * hex come from jcl-json. Returns the start, or NULL if it doesn't fit.
 */
#define ENV_HEAD "{\"msg\":\""
#define ENV_MID  "\",\"mac\":"
static const char *envelope(size_t len, const uint8_t mac[32], size_t *out_len) {
    char *end = s_rsp + sizeof(s_rsp), *p = end - (sizeof(ENV_MID) - 1 + 66 + 1);
    jw_t  w;
    memcpy(p, ENV_MID, sizeof(ENV_MID) - 1);
    jw_init(&w, p + sizeof(ENV_MID) - 1, 66 + 1);
    jw_hex(&w, mac, 32); /* "<hex>", its terminator where the } goes */
    end[-1] = '}';
    for (size_t i = len; i-- > 0;) {
        char c = s_rsp[i];
        if ((unsigned char)c >= 0x20 && c != '"' && c != '\\') {
            if ((size_t)(p - s_rsp) < i + 1 + sizeof(ENV_HEAD)) return NULL;
            *--p = c;
            continue;
        }
        char one[2] = {c, 0}, q[9];
        jw_init(&w, q, sizeof(q));
        jw_str(&w, one); /* "\"" .. "\u001f" */
        size_t k = w.len - 2u;
        if ((size_t)(p - s_rsp) < i + k + sizeof(ENV_HEAD)) return NULL;
        p -= k;
        memcpy(p, q + 1, k);
    }
    p -= sizeof(ENV_HEAD) - 1;
    memcpy(p, ENV_HEAD, sizeof(ENV_HEAD) - 1);
    *out_len = (size_t)(end - p);
    return p;
}

const char *jcl_peer_start(const char *id, const char *method, jcl_peer_params_fn params, void *ctx, int wait_ms) {
    init_once();
    esp_mqtt_client_handle_t c = session_client();
    if (!c || !session_connected()) return "Not connected to the server";
    uint64_t now;
    if (!epoch_ms(&now)) return "Clock not set yet";
    if (xSemaphoreTake(s_line, pdMS_TO_TICKS(wait_ms)) != pdTRUE) return "Busy, try again";

    /* {"id":N,"m":"...","p":{...},"ts":T}, signed, in the {"msg","mac"} envelope */
    s_last_ts = now > s_last_ts ? now : s_last_ts + 1; /* strictly increasing, like the peer expects */
    s_call_id = (s_call_id + 1) & 0x3fffffff;
    if (s_call_id < 0x10000000) s_call_id = 0x10000000 | (int32_t)(now & 0xfffffff); /* apart from the app's ids */
    jw_t w;
    jw_init(&w, s_rsp, RSP_MAX + 1);
    jw_obj(&w);
    jw_kint(&w, "id", s_call_id);
    jw_kstr(&w, "m", method);
    if (params) {
        jw_key(&w, "p");
        jw_obj(&w);
        params(&w, ctx);
        jw_obj_end(&w);
    }
    jw_kint(&w, "ts", (int64_t)s_last_ts);
    jw_obj_end(&w);
    uint8_t     mac[32];
    const char *env = NULL;
    size_t      env_len;
    const char *err = jw_failed(&w)                      ? "Too much to send at once"
                      : !jcl_rpc_sign(s_rsp, w.len, mac) ? "Not adopted"
                                                         : NULL;
    if (!err && !(env = envelope(w.len, mac, &env_len))) err = "Too much to send at once";
    if (err) {
        xSemaphoreGive(s_line);
        return err;
    }

    if (strcmp(s_sub, id)) {
        if (s_sub[0]) subscribe_rsp(c, s_sub, false);
        snprintf(s_sub, sizeof(s_sub), "%s", id);
        subscribe_rsp(c, s_sub, true);
    }
    snprintf(s_call_peer, sizeof(s_call_peer), "%s", id);
    s_deadline  = now_ms() + CALL_MS;
    s_last_call = now_ms();
    s_state     = JCL_PEER_WAIT;
    char t[TOPIC_MAX];
    session_topic(t, id, "cmd");
    if (esp_mqtt_client_publish(c, t, env, (int)env_len, 0, 0) < 0) fail("Not sent");
    return NULL;
}

jcl_peer_state_t jcl_peer_poll(const char **rsp, size_t *len) {
    if (s_state == JCL_PEER_WAIT && now_ms() > s_deadline) {
        jcl_peer_t p;
        char       msg[64];
        snprintf(msg, sizeof(msg), "No answer from %s", jcl_peers_find(s_call_peer, &p) ? p.name : s_call_peer);
        fail(msg);
    }
    jcl_peer_state_t st = s_state;
    __atomic_thread_fence(__ATOMIC_ACQUIRE);
    if (st == JCL_PEER_DONE || st == JCL_PEER_ERROR) {
        *rsp = s_rsp;
        *len = s_rsp_len;
    }
    return st;
}

jcl_peer_state_t jcl_peer_wait(const char **rsp, size_t *len) {
    jcl_peer_state_t st;
    while ((st = jcl_peer_poll(rsp, len)) == JCL_PEER_WAIT) vTaskDelay(pdMS_TO_TICKS(10));
    return st;
}

void jcl_peer_end(void) {
    if (s_state == JCL_PEER_IDLE) return;
    s_state = JCL_PEER_IDLE;
    xSemaphoreGive(s_line);
}

/* {"id":N,"r":{...}} or {"id":N,"e":{"code":C,"msg":"..."}}, as jcl-devrpc writes them. */
static void on_rsp(const char *js, size_t len) {
    char head[24];
    int  hl = snprintf(head, sizeof(head), "{\"id\":%ld,", (long)s_call_id);
    if (s_state != JCL_PEER_WAIT || len < (size_t)hl + 6 || memcmp(js, head, hl)) return; /* someone else's */
    js += hl;
    len -= hl;
    if (!memcmp(js, "\"r\":", 4) && len - 4 - 1 <= RSP_MAX) {
        memcpy(s_rsp, js + 4, len - 5); /* drop the closing } of the envelope */
        s_rsp[len - 5] = 0;
        s_rsp_len      = len - 5;
        __atomic_thread_fence(__ATOMIC_RELEASE);
        s_state = JCL_PEER_DONE;
    } else if (!memcmp(js, "\"r\":", 4)) {
        fail("Answer too large");
    } else {
        char msg[96];
        fail(json_str(js, len, "msg", msg, sizeof(msg)) ? msg : "Failed");
    }
}

/* ---- session hooks ----------------------------------------------------- */

void peers_on_connect(esp_mqtt_client_handle_t c) {
    if (s_watching) {
        s_settled_at = now_ms() + SETTLE_MS;
        subscribe_status(c, true);
    }
    if (s_sub[0]) subscribe_rsp(c, s_sub, true);
}

bool peers_on_data(esp_mqtt_event_handle_t ev) {
    size_t      rl;
    const char *root = session_root(&rl);
    /* <root><12 hex>/status or /rsp, whole messages only (ours are far below the buffer size) */
    if (ev->topic_len < (int)rl + 13 || memcmp(ev->topic, root, rl) || ev->topic[rl + 12] != '/') return false;
    const char *leaf = ev->topic + rl + 13;
    int         ll   = ev->topic_len - (int)rl - 13;
    bool        st = ll == 6 && !memcmp(leaf, "status", 6), rsp = ll == 3 && !memcmp(leaf, "rsp", 3);
    if (!st && !rsp) return false;
    char id[13];
    memcpy(id, ev->topic + rl, 12);
    id[12] = 0;
    if (!strcmp(id, session_self())) return st; /* our own status: not a peer */
    if (ev->current_data_offset != 0 || ev->data_len != ev->total_data_len) return true;
    if (st && s_watching) on_status(id, ev->data, (size_t)ev->data_len);
    if (rsp && !strcmp(id, s_call_peer)) on_rsp(ev->data, (size_t)ev->data_len);
    return true;
}

void peers_tick(void) {
    esp_mqtt_client_handle_t c  = session_client();
    int64_t                  t  = now_ms();
    bool                     on = c && session_connected();
    if (s_watching && t > s_watch_until) {
        s_watching = false;
        if (on) subscribe_status(c, false);
        xSemaphoreTake(s_lock, portMAX_DELAY);
        s_n = 0;
        xSemaphoreGive(s_lock);
        ESP_LOGI(TAG, "stopped following peers");
    }
    if (s_sub[0] && s_state == JCL_PEER_IDLE && t - s_last_call > WATCH_MS) {
        if (on) subscribe_rsp(c, s_sub, false);
        s_sub[0] = 0;
    }
}
