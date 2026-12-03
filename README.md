# jcl-esp-connect

Connectivity for managed devices: Wi-Fi, an MQTT session, network rollback.

Wi-Fi station with reconnect backoff, SNTP and scanning (also as the `wifi.scan` RPC). An MQTT session with a topic layout per device (retained status with last will, retained settings snapshot, RPC requests and responses for jcl-devrpc, OTA chunks for jcl-ota). A network guard that restores the last working network settings if new ones don't reach the server within 2 minutes, so a bad push can't strand a fleet. Peers: the other devices of the same system, listed from their retained statuses only while someone looks, and signed RPC calls to them one at a time through one shared buffer (so any device can configure the others).

Part of the jcl libraries (category: ESP firmware). Used by [ble-tracking](https://github.com/jeremy-lx-design/ble-tracking).

## API

- `jcl_wifi.h`
- `jcl_mqtt_session.h`
- `jcl_netguard.h`
- `jcl_peers.h`

## Dependencies

- [jcl-json](https://github.com/jeremy-lx-design/jcl-json), [jcl-devrpc](https://github.com/jeremy-lx-design/jcl-devrpc), [jcl-ota](https://github.com/jeremy-lx-design/jcl-ota), [jcl-settings](https://github.com/jeremy-lx-design/jcl-settings), [jcl-esp-base](https://github.com/jeremy-lx-design/jcl-esp-base)
- ESP-IDF esp_wifi / mqtt

jcl libraries don't include their dependencies as submodules: the project
using them adds every jcl library it needs, once, side by side.

## Use

```
git submodule add https://github.com/jeremy-lx-design/jcl-esp-connect libs/jcl-esp-connect
```

ESP-IDF: add the folder to `EXTRA_COMPONENT_DIRS` in your project's CMakeLists.txt and
`REQUIRES jcl-esp-connect` in your component.

Build-time sizes (`JCL_PEERS_MAX`) have defaults in the headers. To change them, put
a `jcl_config.h` on your include path; every jcl header reads it first. ESP-IDF:
`idf_build_set_property(INCLUDE_DIRECTORIES <dir> APPEND)` before `project()`.

## License

MIT, see LICENSE.
