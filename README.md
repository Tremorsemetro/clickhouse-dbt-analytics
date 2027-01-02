# Clickhouse Dbt Analytics

[![Skills Registry](https://img.shields.io/badge/Skills_Registry-Tremorsemetro%2Fclickhouse-dbt-analytics-0A66C2?logo=github)](https://skills.sh/Tremorsemetro/clickhouse-dbt-analytics)
[![Agent Skills Spec](https://img.shields.io/badge/Agent_Skills-v1.12-blue)](https://skills.sh/Tremorsemetro/clickhouse-dbt-analytics)
[![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)](./LICENSE)
[![Agents](https://img.shields.io/badge/Agents-Claude_Code_%7C_Cursor_%7C_Codex_%7C_Windsurf-6E56CF)](https://skills.sh/Tremorsemetro/clickhouse-dbt-analytics)

Production-ready AI coding agent skills for **Clickhouse Dbt Analytics** (`bigquery`, `clickhouse`, `dbt`, `pandas`, `sql`), featuring deterministic workspace baseline diagnostics, architecture boundary rules, and pre-release verification checklists.

## Quick Install & Baseline Verification

Install any skill with the [`skills`](https://www.npmjs.com/package/skills) CLI and run the bundled workspace baseline inspector:

```bash
npx -y skills add Tremorsemetro/clickhouse-dbt-analytics@bigquery -y
node .agents/skills/bigquery/scripts/check-bigquery.mjs --json
```

Or install the complete repository pack:

```bash
npx -y skills add Tremorsemetro/clickhouse-dbt-analytics -y
node .agents/skills/bigquery/scripts/check-bigquery.mjs --json
```

## Included Skills (5)

| # | Skill | Domain | Diagnostic Script | Install Command | Summary |
| ---: | :--- | :--- | :--- | :--- | :--- |
| 1 | **[`bigquery`](./skills/bigquery/SKILL.md)** | Analytics And OLAP Warehouses | [`check-bigquery.mjs`](./skills/bigquery/scripts/check-bigquery.mjs) | `npx -y skills add Tremorsemetro/clickhouse-dbt-analytics@bigquery -y` | Production Google BigQuery warehouse engineering covering `require_partition_filter`, multi-column clustering, nest... |
| 2 | **[`clickhouse`](./skills/clickhouse/SKILL.md)** | Analytics And OLAP Warehouses | [`check-clickhouse.mjs`](./skills/clickhouse/scripts/check-clickhouse.mjs) | `npx -y skills add Tremorsemetro/clickhouse-dbt-analytics@clickhouse -y` | Production ClickHouse columnar OLAP engineering covering low-to-high cardinality `ORDER BY` primary keys, compressi... |
| 3 | **[`dbt`](./skills/dbt/SKILL.md)** | Analytics And OLAP Warehouses | [`check-dbt.mjs`](./skills/dbt/scripts/check-dbt.mjs) | `npx -y skills add Tremorsemetro/clickhouse-dbt-analytics@dbt -y` | Production dbt analytics engineering covering staging/intermediate/mart DAG layering, idempotent `incremental_strat... |
| 4 | **[`pandas`](./skills/pandas/SKILL.md)** | Vector & ML Data | [`check-pandas.mjs`](./skills/pandas/scripts/check-pandas.mjs) | `npx -y skills add Tremorsemetro/clickhouse-dbt-analytics@pandas -y` | Production Pandas 2.x data engineering patterns covering Copy-on-Write hygiene, explicit PyArrow/nullable dtypes, p... |
| 5 | **[`sql`](./skills/sql/SKILL.md)** | ORMs And Relational Databases | [`check-sql.mjs`](./skills/sql/scripts/check-sql.mjs) | `npx -y skills add Tremorsemetro/clickhouse-dbt-analytics@sql -y` | Production relational SQL engineering covering keyset seek pagination, concurrent transactional outbox claiming wit... |

## Workspace Diagnostics

Each skill includes a read-only Node.js ESM workspace inspector under `skills/<slug>/scripts/check-<slug>.mjs` supporting `--json`, `--strict`, `--schema`, and `--cwd <dir>`:

```bash
node skills/bigquery/scripts/check-bigquery.mjs --json
node skills/bigquery/scripts/check-bigquery.mjs --schema
```

## License

MIT License — see [LICENSE](./LICENSE) for details.
