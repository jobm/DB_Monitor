# Local secrets for Docker Compose runs

Place secret files in this directory for Docker Compose runs.

Expected files:

- `monitor_postgres_url` — PostgreSQL connection DSN for the monitor database
- `monitor_jwt_secret` — JWT signing secret (32+ characters)
- `monitor_jwt_secret_next` (optional) — secondary JWT secret during rotation

Copy the `*.example` files to the same names without the `.example` suffix and
replace their contents with real values before running the production-style
compose stack.

Never commit real secrets to this directory. All `secrets/*` files are
gitignored except `README.md` and `*.example` templates.
