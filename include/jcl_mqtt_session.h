/*
 * MQTT session for a managed device (esp-mqtt), topics under
 * <prefix>/<system>/node/<id>/:
 *
 *   status     out, retained, last will {"online":false}  (app builds it)
 *   settings   out, retained snapshot of jcl-settings, after every change
 *   cmd / rsp  signed RPC requests in (jcl-devrpc), responses out
 *   ota, ota/req, ota/data   jcl-ota progress, chunk requests, chunks in
 *   anything else the app publishes (jcl_mqtt_session_publish)
 *
 * The client is created once at boot; changing the broker needs a restart.
 */
#pragma once

#include <stdbool.h>
#include <stddef.h>

#include "jcl_ota.h"

#ifdef __cplusplus
extern "C" {
#endif

typedef struct {
    const char *uri, *user, *pass;              /* user / pass: "" for none */
    const char *prefix, *system, *id;           /* system "": "unadopted" */
    int (*build_status)(char *buf, size_t cap); /* retained status JSON; length or -1 */
    void (*on_connect)(void);
    void (*on_disconnect)(void);
} jcl_mqtt_session_cfg_t;

/* At boot. No-op (stays offline) if cfg->uri is empty. cfg must stay valid. */
void                       jcl_mqtt_session_init(const jcl_mqtt_session_cfg_t *cfg);

bool                       jcl_mqtt_session_connected(void);

/* Publish under the node's topic (QoS 0). False if not sent. */
bool                       jcl_mqtt_session_publish(const char *leaf, const char *data, size_t len, bool retain);

/* Publish the retained status message now. */
void                       jcl_mqtt_session_publish_status(void);

/* Settings snapshot after changes. Call periodically from a task; cheap when nothing changed. */
void                       jcl_mqtt_session_tick(void);

/* jcl-devrpc response sink (jcl_rpc_cfg_t.send_mqtt). */
void                       jcl_mqtt_session_send_rpc(const char *json, size_t len);

/* jcl-ota transport over this session. */
const jcl_ota_transport_t *jcl_mqtt_session_ota_transport(void);

#ifdef __cplusplus
}
#endif
