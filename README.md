# OLAP Data Warehousing, ClickHouse, BigQuery & dbt Transformation Rules

OLAP Data Warehousing, ClickHouse, BigQuery & dbt Transformation Rules — curated by Tremo Rseme Tro (@Tremorsemetro) covering clickhouse, bigquery, dbt, sql.

- **Repository**: `Tremorsemetro/clickhouse-dbt-analytics`
- **Skills**: 5 domain-native Agent Skills
- **Stacks**: ClickHouse SQL / MergeTree Ordering Keys, Codecs & AggregatingMergeTree MVs (1), GoogleSQL (BigQuery) / Partition Pruning, Clustering, Nested STRUCTs & Idempotent MERGE (1), PostgreSQL SQL / Keyset Seek Pagination, FOR UPDATE SKIP LOCKED & Window Analytics (1), Python / Pandas 2.x Copy-on-Write & Arrow-Backed DataFrames (1), dbt Core SQL (Jinja) / Incremental Merge Strategy, Enforced Contracts & Staging-Mart DAGs (1)
- **Diagnostic Runtime**: Node.js ESM built-ins only (`node:fs`, `node:path`) — zero external dependencies, zero network calls, zero subprocesses
- **License**: [MIT](./LICENSE)

## Quick Install

Install the full skill pack with the Agent Skills CLI:

```bash
npx skills add Tremorsemetro/clickhouse-dbt-analytics
```

List available skills or install specific skills selectively:

```bash
npx skills add Tremorsemetro/clickhouse-dbt-analytics --list
npx skills add Tremorsemetro/clickhouse-dbt-analytics --skill clickhouse
npx skills add Tremorsemetro/clickhouse-dbt-analytics --skill clickhouse --skill bigquery
```

## Skills Catalog

| # | Skill | Title | Category | Stack Profile | Diagnostic Script | Install Command |
| ---: | :--- | :--- | :--- | :--- | :--- | :--- |
| 1 | [`clickhouse`](./skills/clickhouse/SKILL.md) | ClickHouse | Analytics And OLAP Warehouses | ClickHouse SQL / MergeTree Ordering Keys, Codecs & AggregatingMergeTree MVs | [`check-clickhouse.mjs`](./skills/clickhouse/scripts/check-clickhouse.mjs) | `npx skills add Tremorsemetro/clickhouse-dbt-analytics --skill clickhouse` |
| 2 | [`bigquery`](./skills/bigquery/SKILL.md) | BigQuery | Analytics And OLAP Warehouses | GoogleSQL (BigQuery) / Partition Pruning, Clustering, Nested STRUCTs & Idempotent MERGE | [`check-bigquery.mjs`](./skills/bigquery/scripts/check-bigquery.mjs) | `npx skills add Tremorsemetro/clickhouse-dbt-analytics --skill bigquery` |
| 3 | [`dbt`](./skills/dbt/SKILL.md) | dbt | Analytics And OLAP Warehouses | dbt Core SQL (Jinja) / Incremental Merge Strategy, Enforced Contracts & Staging-Mart DAGs | [`check-dbt.mjs`](./skills/dbt/scripts/check-dbt.mjs) | `npx skills add Tremorsemetro/clickhouse-dbt-analytics --skill dbt` |
| 4 | [`sql`](./skills/sql/SKILL.md) | SQL | ORMs And Relational Databases | PostgreSQL SQL / Keyset Seek Pagination, FOR UPDATE SKIP LOCKED & Window Analytics | [`check-sql.mjs`](./skills/sql/scripts/check-sql.mjs) | `npx skills add Tremorsemetro/clickhouse-dbt-analytics --skill sql` |
| 5 | [`pandas`](./skills/pandas/SKILL.md) | Pandas | Vector & ML Data | Python / Pandas 2.x Copy-on-Write & Arrow-Backed DataFrames | [`check-pandas.mjs`](./skills/pandas/scripts/check-pandas.mjs) | `npx skills add Tremorsemetro/clickhouse-dbt-analytics --skill pandas` |

## Skill Summaries & References

| Skill | Summary | References |
| :--- | :--- | :--- |
| [`clickhouse`](./skills/clickhouse/SKILL.md) | Production ClickHouse columnar OLAP engineering covering low-to-high cardinality `ORDER BY` primary keys, compression codecs, `LowCardinality` dictionary encoding, TTL lifecycle, and incremental materialized views. | [Architecture](./skills/clickhouse/references/architecture-rules.md) · [Checklist](./skills/clickhouse/references/verification-checklist.md) |
| [`bigquery`](./skills/bigquery/SKILL.md) | Production Google BigQuery warehouse engineering covering `require_partition_filter`, multi-column clustering, nested `ARRAY<STRUCT<...>>` modeling, cost-bounded `MERGE` upserts, and slot/bytes governance. | [Architecture](./skills/bigquery/references/architecture-rules.md) · [Checklist](./skills/bigquery/references/verification-checklist.md) |
| [`dbt`](./skills/dbt/SKILL.md) | Production dbt analytics engineering covering staging/intermediate/mart DAG layering, idempotent `incremental_strategy='merge'` lookback watermarks, enforced model contracts, and Slim CI testing. | [Architecture](./skills/dbt/references/architecture-rules.md) · [Checklist](./skills/dbt/references/verification-checklist.md) |
| [`sql`](./skills/sql/SKILL.md) | Production relational SQL engineering covering keyset seek pagination, concurrent transactional outbox claiming with `FOR UPDATE SKIP LOCKED`, sargable predicates, `CREATE INDEX CONCURRENTLY`, and window functions. | [Architecture](./skills/sql/references/architecture-rules.md) · [Checklist](./skills/sql/references/verification-checklist.md) |
| [`pandas`](./skills/pandas/SKILL.md) | Production Pandas 2.x data engineering patterns covering Copy-on-Write hygiene, explicit PyArrow/nullable dtypes, pure vectorized transforms, categorical bounds, and Parquet I/O. | [Architecture](./skills/pandas/references/architecture-rules.md) · [Checklist](./skills/pandas/references/verification-checklist.md) |

## Repository Layout

Every skill lives under `skills/<slug>/` with five self-contained files:

```text
clickhouse-dbt-analytics/
├── README.md
├── LICENSE
├── .gitignore
└── skills/
    └── clickhouse/
        ├── SKILL.md
        ├── package.json
        ├── scripts/check-clickhouse.mjs
        └── references/
            ├── architecture-rules.md
            └── verification-checklist.md
```

## Local Verification

Every diagnostic script runs directly with Node.js (zero `npm install` required) and supports `--json`, `--strict`, `--schema`, and `--cwd <dir>`:

```bash
node --check skills/clickhouse/scripts/check-clickhouse.mjs
node skills/clickhouse/scripts/check-clickhouse.mjs --json --cwd .
node skills/clickhouse/scripts/check-clickhouse.mjs --schema --cwd .
```

## License

MIT — Copyright (c) Tremo Rseme Tro. See [LICENSE](./LICENSE).
