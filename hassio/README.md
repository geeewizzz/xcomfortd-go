# xComfort (dev) Home Assistant add-on

A local add-on that builds xcomfortd-go from this repository instead of
pulling the official image. It takes the same options as the official
xComfort add-on, plus:

- `request_status` (default on): ask every actuator for its state at
  startup (`--request-status`).
- `status_interval_hours` (default 3): repeat that status request every
  N hours, so old actuators that missed a message get back in sync
  (`--status-interval`, 0 turns it off).
- `dpl_cache` (default on): cache the eprom datapoint list in the
  add-on's `/data`, so restarts take seconds (`--dpl-cache`).

## Install or update

1. `./hassio/sync-addon.sh` copies the current source into
   `hassio/xcomfort-dev/src`.
2. Copy `hassio/xcomfort-dev/` to the `addons` share on Home Assistant
   (Samba or SSH add-on), as `/addons/xcomfort-dev`.
3. Settings → Add-ons → Add-on store → ⋮ → Check for updates. "xComfort
   (dev)" appears under Local add-ons. Install it (the first build on a
   Pi takes several minutes). To update, bump `version` in
   `config.json`, copy again, and press Rebuild.

Only one add-on can use the stick: stop the official xComfort add-on
first. With the default `mqtt_client_id` of `xcomfort`, the existing
Home Assistant entities are reused.
