/*
 * Network rollback: after the network settings change, the device gets
 * JCL_NETGUARD_TRIAL_S to come fully online. If it doesn't, the last
 * settings that worked are restored and it restarts. A wrong SSID or
 * password pushed to every device at once can't strand them.
 *
 * The network settings are an opaque, zero-padded (memcmp-able) blob owned
 * by the application.
 */
#pragma once

#include <stdbool.h>
#include <stddef.h>

#ifdef __cplusplus
extern "C" {
#endif

#define JCL_NETGUARD_TRIAL_S 120
#define JCL_NETGUARD_MAX     512 /* largest blob */

typedef struct {
    size_t size;
    void (*get)(void *blob);                   /* current network settings */
    bool (*load_good)(void *blob);             /* last ones that worked; false if none */
    void (*save_good)(const void *blob);
    void (*restore)(const void *blob);         /* put back into the config and persist */
    const char *(*describe)(const void *blob); /* for logs (e.g. the SSID) */
} jcl_netguard_cfg_t;

/* At boot, after the config is loaded. cfg must stay valid. */
void jcl_netguard_start(const jcl_netguard_cfg_t *cfg);

/* Call whenever the device is fully online (cheap after the first time). */
void jcl_netguard_on_online(void);

/* Seconds left before reverting, 0 if not on trial. */
int  jcl_netguard_trial_left_s(void);

#ifdef __cplusplus
}
#endif
