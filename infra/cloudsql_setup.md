## CloudSQL (MySQL) Setup for `pubsub_app`

This document outlines how to create a CloudSQL MySQL instance for the worker
service and apply the `migrations.sql` schema.

### 1. Create CloudSQL MySQL instance

1. Choose a name, e.g. `pubsub-mysql`.
2. Select:
   - **Engine**: MySQL 8.x
   - **Region/Zone**: same region as your Pub/Sub and services
   - **Connectivity**: private IP (recommended) or public IP with authorized networks.
3. Note:
   - `MYSQL_HOST`
   - `MYSQL_PORT` (default `3306`)
   - `MYSQL_USER`
   - `MYSQL_PASSWORD`

### 2. Apply migrations

From your local machine (or a Cloud Shell / bastion host that can reach the instance):

```bash
mysql -h "$MYSQL_HOST" -P "$MYSQL_PORT" -u "$MYSQL_USER" -p < worker_service/app/db/migrations.sql
```

This will:

- Create the `pubsub_app` database (if not present)
- Create:
  - `processed_messages`
  - `items`
  - `failed_messages`

### 3. Environment variables for worker service

Configure these environment variables for the worker container (Cloud Run, GCE, etc.):

- `MYSQL_HOST` – CloudSQL host or connection string/Unix socket proxy host
- `MYSQL_PORT` – usually `3306`
- `MYSQL_USER` – database user
- `MYSQL_PASSWORD` – database password
- `MYSQL_DB` – usually `pubsub_app`

The worker service uses these in `core/config.py` to build the SQLAlchemy connection string.

### 4. Local development (optional)

You can run MySQL locally via Docker for development:

```bash
docker run --name pubsub-mysql -e MYSQL_ROOT_PASSWORD=pass -e MYSQL_DATABASE=pubsub_app -p 3306:3306 -d mysql:8

mysql -h 127.0.0.1 -P 3306 -u root -ppass < worker_service/app/db/migrations.sql
```

Then set:

- `MYSQL_HOST=127.0.0.1`
- `MYSQL_PORT=3306`
- `MYSQL_USER=root`
- `MYSQL_PASSWORD=pass`
- `MYSQL_DB=pubsub_app`

