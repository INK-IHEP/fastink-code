# v3 API parity matrix (working)

Status: W1–W6 complete and deployed to fastink-test; core 9444 pages migrated to v3. W7 plugin routes are plugin-owned. Production 443/9443 remain v2; 9444 is the test instance.

## Conventions

- `Authorization: Bearer` opaque session; `require_scope(..., user_only=True)` for user data.
- Bare JSON payloads, HTTP status codes; no `{status,msg,data}` envelope.
- Scopes: `jobs:read|submit|cancel|connect`, `files:read|write|delete`, `admin`.
  `monitoring:read`, `service:openclaw` (default user scopes; re-login required). Existing sessions must re-login
  to receive a newly added default scope (`jobs:connect`).
- **Never expose** in v3: `auth/get_config`, `auth/get_token`,
  `admin/get_user_token`, `fs/shared_file`, `fs/upload_dir`,
  `cr/create_job_with_path`, nginx `auth_request/credentials/resolve`.
  These disclose credentials or are internal-proxy contracts; keep v2.

## Disposition by v2 router

| v2 group | v3 treatment | Wave |
|---|---|---|
| `auth` create_token/create_and_get_token | `/auth/login` (covered) | done |
| `auth` validate_token | `/auth/validate` | W1/W2 |
| `auth` get_permission | `/auth/permissions` (covered) | done |
| `auth` create_user/get_user | `/admin/users/*` | W4 |
| `auth` get_config/get_token/auth_request | D — credential/secret exposure | — |
| `cr` types/prepare/assoc/dir | `GET /jobs/types`, `POST /jobs/prepare`, `GET /jobs/assoc`, `GET /jobs/dir` | W1 |
| `cr` get_systemjobs | `GET /jobs/system` | done |
| `cr` create_job/create_common_job/query/delete/output | `/jobs` + `/jobs/cancel` + `/jobs/{id}/output` (covered) | done |
| `cr` connect_job | `GET /jobs/{id}/connect` + `jobs:connect` (ownership + type check) | done |
| `cr` credentials/resolve_proxy | D — nginx subrequest; no v3 service-key consumer | W6 |
| `cr` create_job_with_path | D (legacy ccache/path) | — |
| `fs` home/list/create_dir/delete/upload/download/view/rename | v3 files endpoints; W3 adds batch delete | W3 |
| `fs` create_file/chmod | `POST /files/create`, `POST /files/chmod` | W3 |
| `fs` download_dir/list | `GET /files/download-archive` | W1 |
| `fs` shared_file/upload_dir | D — separate share trust / upload_dir is a stub | W6 |
| `app` statistics/stackjobs/drawio | `/monitoring/*`, `/apps/drawio` | done |
| `service` rootfile/monitor/openclaw/datadir | `/service/*` with scopes/ownership | done |
| `admin` users/permissions/groups | `/admin/*` with `admin` + live permission recheck + self guards | done |
| `admin` get_user_token | D (credential disclosure) | — |
| `status` get_status/fs_health | `/status`, `/status/fs-health` (public aggregate) | done |
| plugin v2 (ihep 30, BES deployment-specific, self-service 24) | plugin-owned v3; core does not absorb; D for joblens service tickets/auth lookup/sensors | W7 |

## Waves

- W0: this matrix + D list + contract-test skeleton.
- W1: jobs types/prepare/assoc/dir; files home/archive; recursive list deferred (v2 uses buffered xrdfs).
- W2: job connect/detail/list filter/batch.
- W3: files create/chmod/overwrite parity.
- W4: admin surface.
- W5: monitoring/service/status.
- W6: internal proxy/share (service key or stay v2).
- W7: plugin routes.

## W6 decision (2026-10-22)

The following stay on v2 and are **not** mounted under `/api/v3`:

- `auth/get_config`, `auth/get_token`, `admin/get_user_token` — credentials/config disclosure.
- nginx `auth_request`, `credentials`, `resolve` and `cr/get_job_credentials`, `cr/resolve_job_proxy` — internal subrequest contracts; a v3 service-key redesign has no concrete consumer.
- `fs/shared_file` — share JWT is a separate trust domain.
- `fs/upload_dir` — stub, no upload implementation.
- `cr/create_job_with_path` — legacy ccache/server-path submission; v3 only accepts `job_script`.

Revisit only with a concrete consumer and a credential-broker design review.

## W7 plugin inventory (2026-10-22)

Plugin v2 routes are plugin-owned; exact counts vary by deployment/build:
- ihep_plugin 30 (joblens 13, joblens service 3, CCS 5, ELK 8, auth 1).
- fastink_bes is deployment-specific (workflow + bossversion routes).
- ihep_self_service 24.

Disposition: plugin-owned v3 where needed; keep v2 for plugin pages used by 9444. D: joblens
`service/{launch,exchange_ticket,user_groups}`, `auth/get_users_by_permission`, ELK sensors.

Security follow-ups (not changed here): self-service `linux_groups/review` and
`account_expiration/review` take reviewer identity from the request body with middleware-only
auth; joblens `job_opt` has no ownership check.

## Frontend 9444 status (M8)

- Branch `feature/v3-session-bff` (MR44 Draft); 9444 rebuilt from it.
- Core pages migrated: `/panel`, `/jobs`, `/files`; job connect/system, monitoring
  stats/stackjobs, service monitor/rootfile/OpenClaw/datadir, jobs dir, history,
  files archive/drawio, FilePicker.
- Playwright check: login + those pages, no 4xx/JS errors; v3 calls include
  `files`, `jobs`, `jobs/system`, `monitoring/*`.
- Still v2 by design: BFF `auth/get_permission` (platform permissions, Phase 4),
  job detail, `shared_file`, nginx app proxy/credentials, self-service/BES/ELK/joblens.
- 9444 uses `Admin-Token-V3`; production 443/9443 remain v2; frontend `main` untouched.

## Test instance

- 9444 frontend only; BFF points at fastink-test `/api/v3`; shared MySQL/Redis.
- Production 443/9443 remains v2; no v2 route removed/remounted.
- Full UI v3 migration is a separate frontend branch; not merged to main during the transition.

## Residual risks

- v3 recursive listing/archive returns 501 until a streaming xrdfs implementation exists.
- Non-recursive xrdfs listing is still buffered before the 10k-entry/response
  cap (v2 has the same behavior); a single enormous directory can pressure API
  memory. Streaming the listing is a follow-up.
- Archive creation now uses quoted shell fields, unique temp zip paths and
  rejects newline/NUL names; v2 benefits from the same fix.
