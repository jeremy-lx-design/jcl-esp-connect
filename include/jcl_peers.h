/*
 * Other devices of the same system, through the MQTT session: who they are,
 * and signed RPC calls to them (they check the system key like any request
 * on their cmd topic).
 *
 * Nothing is kept about a peer between calls. The list comes from the peers'
 * retained status messages and is only followed while someone looks at it:
 * call jcl_peers_watch() at least once a minute while it's on screen.
 *
 * One call at a time, for the whole device: the answer lands in one shared
 * buffer that stays yours until jcl_peer_end().
 */
#pragma once

#include <stdbool.h>
#include <stddef.h>

#if defined(__has_include)
#if __has_include("jcl_config.h") /* the project's overrides */
#include "jcl_config.h"
#endif
#endif

#ifdef __cplusplus
extern "C" {
#endif

struct jw;

#ifndef JCL_PEERS_MAX
#define JCL_PEERS_MAX 16 /* jcl_config.h may override */
#endif

typedef struct {
    char id[13]; /* jcl_device_id() of the peer */
    char name[24];
} jcl_peer_t;

/* Follow the list (subscribes the first time; stops a minute after the last call). */
void jcl_peers_watch(void);
/* True until the first statuses had time to arrive after watching started. */
bool jcl_peers_settling(void);
int  jcl_peers_count(void);
bool jcl_peers_get(int i, jcl_peer_t *out); /* sorted by name */
bool jcl_peers_find(const char *id, jcl_peer_t *out);

typedef enum { JCL_PEER_IDLE, JCL_PEER_WAIT, JCL_PEER_DONE, JCL_PEER_ERROR } jcl_peer_state_t;

/* Writes the members of "p". */
typedef void (*jcl_peer_params_fn)(struct jw *w, void *ctx);

/*
 * Send method to peer id. wait_ms: how long to wait for another call to end
 * (0 from a UI loop). NULL when sent, else why not (and nothing to end).
 */
const char      *jcl_peer_start(const char *id, const char *method, jcl_peer_params_fn params, void *ctx, int wait_ms);

/*
 * The call you started. DONE: *rsp is the result object ({...}, what the
 * method wrote). ERROR: *rsp is a message for people. WAIT: not yet.
 */
jcl_peer_state_t jcl_peer_poll(const char **rsp, size_t *len);

/* Blocking poll, up to the call's own timeout. */
jcl_peer_state_t jcl_peer_wait(const char **rsp, size_t *len);

/* Release the line (after DONE / ERROR, or to give up). */
void             jcl_peer_end(void);

#ifdef __cplusplus
}
#endif
