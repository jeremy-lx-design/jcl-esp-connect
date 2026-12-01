#include "jcl_netguard.h"

#include <stdbool.h>
#include <string.h>

#include "esp_log.h"
#include "esp_system.h"
#include "esp_timer.h"
#include "jcl_status.h"
#include "jcl_no_heap.h"

static const char               *TAG = "netguard";

static const jcl_netguard_cfg_t *s_cfg;
static uint8_t                   s_good[JCL_NETGUARD_MAX], s_cur[JCL_NETGUARD_MAX];
#define NG_F_HAVE_GOOD (1u << 0)   /* s_good holds settings that reached the server */
#define NG_F_ONLINE    (1u << 1)   /* reached the server this boot                 */

static uint8_t            s_flags; /* NG_F_*; the trial itself is JCL_ST_NET_TRIAL */

static inline bool        trial(void) { return jcl_status_has(JCL_ST_NET_TRIAL); }
static int64_t            s_deadline_us;
static esp_timer_handle_t s_timer;

static void               revert(void *arg) {
    if (!trial()) return;
    ESP_LOGW(TAG, "new network settings never reached the server: reverting to \"%s\"", s_cfg->describe(s_good));
    s_cfg->restore(s_good);
    esp_restart();
}

void jcl_netguard_start(const jcl_netguard_cfg_t *cfg) {
    s_cfg = cfg;
    if (cfg->size > JCL_NETGUARD_MAX) return;
    cfg->get(s_cur);
    if (cfg->load_good(s_good)) s_flags |= NG_F_HAVE_GOOD;
    if (!((const char *)s_cur)[0] || !(s_flags & NG_F_HAVE_GOOD) || memcmp(s_cur, s_good, cfg->size) == 0) {
        return; /* nothing to fall back to, or nothing changed */
    }
    const esp_timer_create_args_t ta = {.callback = revert, .name = "netguard"};
    if (esp_timer_create(&ta, &s_timer) != ESP_OK) return;
    jcl_status_set(JCL_ST_NET_TRIAL);
    s_deadline_us = esp_timer_get_time() + (int64_t)JCL_NETGUARD_TRIAL_S * 1000000;
    esp_timer_start_once(s_timer, (uint64_t)JCL_NETGUARD_TRIAL_S * 1000000);
    ESP_LOGI(TAG, "trying new network settings (\"%s\"), %d s to reach the server", cfg->describe(s_cur),
             JCL_NETGUARD_TRIAL_S);
}

void jcl_netguard_on_online(void) {
    if ((s_flags & NG_F_ONLINE) || !s_cfg || s_cfg->size > JCL_NETGUARD_MAX) return;
    s_flags |= NG_F_ONLINE;
    if (trial()) {
        esp_timer_stop(s_timer);
        jcl_status_clear(JCL_ST_NET_TRIAL);
        ESP_LOGI(TAG, "new network settings work");
    }
    s_cfg->get(s_cur);
    if (!(s_flags & NG_F_HAVE_GOOD) || memcmp(s_cur, s_good, s_cfg->size) != 0) {
        s_cfg->save_good(s_cur);
        memcpy(s_good, s_cur, s_cfg->size);
        s_flags |= NG_F_HAVE_GOOD;
    }
}

int jcl_netguard_trial_left_s(void) {
    if (!trial()) return 0;
    int64_t left = (s_deadline_us - esp_timer_get_time()) / 1000000;
    return left > 0 ? (int)left : 0;
}
