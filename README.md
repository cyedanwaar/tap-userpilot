# tap-userpilot

`tap-userpilot` is a Singer tap for [Userpilot](https://userpilot.com).

Built with the [Meltano Singer SDK](https://sdk.meltano.com).

Userpilot does not expose list-users or list-companies GET endpoints. This tap reads lookup metadata and the bulk export API, then builds Singer streams for catalog objects, events, users, and companies.

## Capabilities

* `catalog`
* `state`
* `discover`
* `start-date`
* `about`
* `activate-version`
* `stream-maps`
* `schema-flattening`
* `batch`
* `structured-logging`

## Settings

| Setting | Required | Default | Description |
|:--------|:--------:|:-------:|:------------|
| api_key | False | None | Userpilot API key. Used for production when `api_key_production` is not set. |
| api_key_production | False | None | Userpilot API key for the production environment. |
| api_key_staging | False | None | Userpilot API key for the staging environment. Required when `environment` is `staging`. |
| app_token_production | False | None | Optional production app token used to confirm the API key environment. |
| app_token_staging | False | None | Optional staging app token used to confirm the API key environment. |
| environment | False | production | Userpilot environment to sync: `production` or `staging`. |
| export_base | False | https://appex.userpilot.io | HTTPS Userpilot export host. |
| start_date | True | None | Earliest export date to request from Userpilot. |
| require_export | False | False | Fail the sync when bulk export is not on the Userpilot plan. |
| lookback_days | False | 1 | Days to re-read before the events bookmark so late events still land. |
| request_timeout | False | 60 | Seconds to wait for a Userpilot API response. |
| stream_maps | False | None | Config object for stream maps capability. For more information check out [Stream Maps](https://sdk.meltano.com/en/latest/stream_maps.html). |
| stream_map_config | False | None | User-defined config values to be used within map expressions. |
| flattening_enabled | False | None | `True` to enable schema flattening and automatically expand nested properties. |
| flattening_max_depth | False | None | The max depth to flatten schemas. |

A full list of supported settings and capabilities is available by running: `tap-userpilot --about`

## Installation

```bash
pipx install git+https://github.com/cyedanwaar/tap-userpilot.git
# or
uv tool install git+https://github.com/cyedanwaar/tap-userpilot.git
```

Install from a local checkout:

```bash
uv pip install -e .
```

### Configure using environment variables

This Singer tap will automatically import any environment variables within the working directory's `.env` if the `--config=ENV` is provided, such that config values will be considered if a matching environment variable is set either in the terminal context or in the `.env` file.

Environment variables use the `TAP_USERPILOT_` prefix, for example `TAP_USERPILOT_API_KEY` and `TAP_USERPILOT_START_DATE`.

### Source Authentication and Authorization

Userpilot authenticates Export and Lookup API requests with an API key:

```http
Authorization: Token {API_KEY}
```

Create the key in Userpilot and keep it out of logs and source control. `environment` selects `api_key_production` or `api_key_staging`. Staging does not fall back to the generic `api_key`, so a production key cannot be used accidentally for a staging sync.

Bulk export is available on Userpilot Enterprise, or as a Growth add-on. If export is unavailable, lookup streams still sync unless `require_export` is true.

If `app_token_production` or `app_token_staging` is set, the tap checks that the export job belongs to that app token.

### Sample config

```json
{
  "api_key": "YOUR_USERPILOT_API_KEY",
  "environment": "production",
  "start_date": "2026-01-01",
  "require_export": false,
  "lookback_days": 1,
  "request_timeout": 60
}
```

## Streams

| Stream | Replication | Primary key | Description |
|:-------|:-----------:|:------------|:------------|
| `user_properties` | Full Table | `record_key` | User property definitions |
| `company_properties` | Full Table | `record_key` | Company property definitions |
| `segments` | Full Table | `record_key` | Userpilot segments |
| `features_events` | Full Table | `record_key` | Features and tracked events |
| `events_properties` | Full Table | `record_key` | Trackable event properties |
| `flows` | Full Table | `record_key` | Flows / experiences |
| `banners` | Full Table | `record_key` | Banners |
| `embeds` | Full Table | `record_key` | Embeds |
| `spotlights` | Full Table | `record_key` | Spotlights |
| `surveys` | Full Table | `record_key` | Surveys |
| `resource_center_modules` | Full Table | `record_key` | Resource center modules |
| `checklists` | Full Table | `record_key` | Checklists |
| `events` | Incremental | `internal_event_id` | Raw export events bookmarked on `inserted_at` |
| `users` | Full Table | `user_id` | Latest `identify_user` record for each user |
| `companies` | Full Table | `company_id` | Latest `identify_company` record for each company |

Lookup streams are snapshots. Each sync emits `ACTIVATE_VERSION` so targets can replace rows that Userpilot no longer returns.

`events` is incremental. Each run re-reads `lookback_days` before the bookmark, never earlier than `start_date`. Re-read rows keep the same `internal_event_id`, so targets that upsert on the primary key replace the earlier copy.

`users` and `companies` are full-table streams. When either stream is selected, the tap exports from `start_date` so a user or company identified before the current events bookmark is not dropped. Events emitted in that same run are still filtered to the incremental window.

Userpilot custom fields arrive in `attributes`. The tap copies those values into `metadata` and keeps the original object in `payload`.

Userpilot allows one export job at a time. Long date ranges are requested in 31-day windows. Export files are downloaded over HTTPS, and the API key is not sent to the download host.

## Usage

You can run `tap-userpilot` by itself or in a pipeline using [Meltano](https://meltano.com/).

### Executing the Tap Directly

```bash
tap-userpilot --version
tap-userpilot --help
tap-userpilot --about
tap-userpilot --config CONFIG --discover > ./catalog.json
tap-userpilot --config CONFIG --catalog catalog.json
```

You can also load config from the environment:

```bash
tap-userpilot --config ENV --discover
```

## Developer Resources

Follow these instructions to contribute to this project.

### Initialize your Development Environment

Prerequisites:

- Python 3.10+
- [uv](https://docs.astral.sh/uv/)

```bash
uv sync --group test
```

### Create and Run Tests

Create tests within the `tests` subfolder and then run:

```bash
uv run pytest
```

You can also test the `tap-userpilot` CLI interface directly using `uv run`:

```bash
uv run tap-userpilot --help
uv run tap-userpilot --about
```

### Testing with Meltano

This tap works in any Singer environment and does not require Meltano. The examples here are for convenience.

```bash
uv tool install meltano
meltano install
meltano invoke tap-userpilot --version
meltano run tap-userpilot target-jsonl
```

### SDK Dev Guide

See the [dev guide](https://sdk.meltano.com/en/latest/dev_guide.html) for more instructions on how to use the SDK to develop your own taps and targets.
