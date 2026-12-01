<p align="center">
  <a href="https://query.farm">
    <picture>
      <source media="(prefers-color-scheme: dark)" srcset="https://query.farm/media-kit/logo/wordmark-dark.svg">
      <img src="https://query.farm/media-kit/logo/wordmark-light.svg" alt="Query.Farm" width="300">
    </picture>
  </a>
</p>

<h1 align="center">Query PostHog Events, Persons, Sessions and HogQL in DuckDB</h1>

<p align="center">
  <a href="https://github.com/Query-farm/vgi-posthog/actions/workflows/ci.yml"><img src="https://github.com/Query-farm/vgi-posthog/actions/workflows/ci.yml/badge.svg?branch=main" alt="CI"></a>
  <a href="https://github.com/Query-farm/vgi-posthog/releases/latest"><img src="https://img.shields.io/github/v/release/Query-farm/vgi-posthog?sort=semver&color=45632F" alt="Latest release"></a>
  <a href="https://query.farm/products/orchard/connectors/posthog/"><img src="https://img.shields.io/badge/docs-Orchard-D9A441" alt="Documentation on Orchard"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-0BSD-blue" alt="License: 0BSD"></a>
  <a href="https://query.farm/vgi/"><img src="https://query.farm/media-kit/shields/vgi-worker.svg" alt="vgi worker: query.farm" height="20"></a>
</p>

<p align="center"><b>vgi-posthog</b> · a <a href="https://query.farm/vgi/">VGI</a> worker by <a href="https://query.farm">Query.Farm</a></p>

[PostHog](https://posthog.com) product analytics as SQL. Run any HogQL query through PostHog's
[Query API](https://posthog.com/docs/api/queries) and get typed DuckDB columns back; read events,
persons, sessions and groups with your `WHERE` clause translated into HogQL; and list feature flags,
experiments, surveys, insights, dashboards, cohorts and definitions. Works with **US Cloud**,
**EU Cloud** and **self-hosted** PostHog.

<p align="center">
  <a href="https://query.farm/products/orchard/connectors/posthog/">
    <picture>
      <source media="(prefers-color-scheme: dark)" srcset="https://query.farm/media-kit/products/orchard/orchard-banner-dark.png">
      <img src="https://query.farm/media-kit/products/orchard/orchard-banner-light.png" alt="Documentation and hosting on Orchard: every function and table with runnable examples; run it yourself or let Query.Farm host it" width="640">
    </picture>
  </a>
</p>

## Quick start

```sql
SET allow_extension_repositories = 'allowed';

CREATE EXTENSION REPOSITORY IF NOT EXISTS query_farm
    WITH PREFIX 'https://duckdb-extensions.query.farm';

INSTALL vgi FROM query_farm;
LOAD vgi FROM query_farm;

ATTACH 'posthog' AS posthog (
  TYPE vgi,
  LOCATION 'uvx --from git+https://github.com/Query-farm/vgi-posthog@v0.2.0 vgi-posthog-worker'
);

-- Identified persons and their email property
SELECT id, properties->>'email' AS email, created_at
FROM posthog.main.persons
WHERE is_identified
ORDER BY created_at;

-- Persons with more than one distinct id
SELECT person_id, list(distinct_id ORDER BY distinct_id) AS ids
FROM posthog.main.person_distinct_ids
GROUP BY person_id
HAVING count(*) > 1;

-- Bounce rate and median duration per channel for November
SELECT channel_type, avg(is_bounce::INT) AS bounce_rate,
  median(duration_seconds) AS median_s
FROM posthog.main.sessions
WHERE start_timestamp >= TIMESTAMPTZ '2026-11-01 00:00:00+00'
GROUP BY channel_type
ORDER BY bounce_rate DESC;
```

## Credentials

Create a **personal API key** in PostHog (Settings → Personal API keys, starts with `phx_`) with read
access to *Query* and the resources you want to list, then a DuckDB secret **after** `ATTACH`:

```sql
-- US Cloud (default HOST https://us.posthog.com)
CREATE SECRET ph (TYPE posthog, PERSONAL_API_KEY 'phx_...', PROJECT_ID '12345');

-- EU Cloud
CREATE SECRET ph (TYPE posthog, PERSONAL_API_KEY 'phx_...', PROJECT_ID '12345', HOST 'https://eu.posthog.com');

-- Self-hosted
CREATE SECRET ph (TYPE posthog, PERSONAL_API_KEY 'phx_...', PROJECT_ID '1', HOST 'https://posthog.example.com');
```

| Field | Required | Meaning |
|---|---|---|
| `PERSONAL_API_KEY` | yes | Personal API key (`phx_...`), sent as a bearer token. Not the `phc_` project key. Redacted in `duckdb_secrets()`. |
| `PROJECT_ID` | for everything but `metadata.projects` | Numeric project (environment) id. `SELECT id, name FROM posthog.metadata.projects` lists them. |
| `HOST` | no | PostHog app URL. Default `https://us.posthog.com`. |
| `PAGE_SIZE` | no | Rows per HogQL page for the typed tables, 1–50,000 (default 10,000). |
| `TIMEOUT` | no | Per-request timeout in seconds (default 60). |
| `MAX_WAIT` | no | How long to poll an asynchronous query, in seconds (default 300). |

The key is read from the secret on every call. It never enters table-function state, logs or
query text, and it is only ever sent to `HOST`: REST `next` links that point at another host are
rebased onto `HOST` before they are followed.

## Documentation

- **[Orchard: Query PostHog Events, Persons, Sessions and HogQL](https://query.farm/products/orchard/connectors/posthog/)**: every function and table, with examples you can run, and setup for each way to run the worker (release binary, signed Docker image, or your own server).
- [Catalog reference](https://query.farm/products/orchard/connectors/posthog/#catalog): the full list of functions and tables with their arguments and columns.
- [What is VGI?](https://query.farm/vgi/): the protocol that connects workers like this one to DuckDB.

<p align="center">
  <a href="https://query.farm/vgi/"><img src="https://query.farm/media-kit/products/vgi/vgi-logo.png" alt="VGI: Vector Gateway Interface" width="160"></a>
</p>

## Development

```bash
make test-unit                 # unit tests: type mapping, HogQL building, pushdown, client
make test-sql                  # test/sql/*.test through Haybarn (stdio)
make test-sql TRANSPORT=http   # …over HTTP (also: launch)
make check                     # everything CI runs
```

## License

0BSD, see [LICENSE](LICENSE). Written by [Query.Farm](https://query.farm).

Copyright 2026 Query Farm LLC - https://query.farm
