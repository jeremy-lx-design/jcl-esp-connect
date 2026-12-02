/* Between jcl_mqtt_session.c and jcl_peers.c. */
#pragma once

#include <stdbool.h>
#include <stddef.h>

#include "mqtt_client.h"

/* session -> peers */
esp_mqtt_client_handle_t session_client(void);      /* NULL: no broker */
bool                     session_connected(void);
const char              *session_root(size_t *len); /* "<prefix>/<system>/node/", not terminated */
void                     session_topic(char *t, const char *id, const char *leaf); /* <root><id>/<leaf> into t[128] */
const char              *session_self(void);                                       /* our id */

/* peers <- session (MQTT task, except init and tick) */
void                     peers_init(void);
void                     peers_on_connect(esp_mqtt_client_handle_t c);
bool                     peers_on_data(esp_mqtt_event_handle_t ev); /* true: was ours */
void                     peers_tick(void);
