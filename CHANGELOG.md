# Changelog

## 0.1.0

- Initial Meltano Singer SDK tap for Userpilot lookup and bulk export APIs.
- Supports production and staging API keys, HTTPS export-base allowlisting, and incremental events.
- Confirms export jobs against Userpilot `app_token` and blocks private download hosts.
- Maps Userpilot `attributes` into `metadata`, orders same-timestamp events by numeric id, and fails closed on corrupt export files.
- Rebuilds users and companies from `start_date`, windows long exports, and re-reads a configurable lookback for late events.
