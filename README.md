# Clickhouse Dbt Analytics

[![Skills Registry](https://img.shields.io/badge/Skills_Registry-Tremorsemetro%2Fclickhouse-dbt-analytics-0A66C2?logo=github)](https://skills.sh/Tremorsemetro/clickhouse-dbt-analytics)
[![Agent Skills Spec](https://img.shields.io/badge/Agent_Skills-v1.12-blue)](https://skills.sh/Tremorsemetro/clickhouse-dbt-analytics)
[![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)](./LICENSE)
[![Agents](https://img.shields.io/badge/Agents-Claude_Code_%7C_Cursor_%7C_Codex_%7C_Windsurf-6E56CF)](https://skills.sh/Tremorsemetro/clickhouse-dbt-analytics)

Production-ready AI coding agent skills for **Clickhouse Dbt Analytics** (`clickhouse`, `bigquery`, `dbt`, `sql`, `pandas`), featuring deterministic workspace baseline diagnostics, architecture boundary rules, and pre-release verification checklists.

## Quick Install & Baseline Verification

Install and verify workspace baseline in one command with the [`skills`](https://www.npmjs.com/package/skills) CLI:

```bash
npx -y skills add Tremorsemetro/clickhouse-dbt-analytics@clickhouse -y && node .agents/skills/clickhouse/scripts/check-clickhouse.mjs --json
```

Or install the complete repository pack and run diagnostics:

```bash
npx -y skills add Tremorsemetro/clickhouse-dbt-analytics -y && node .agents/skills/clickhouse/scripts/check-clickhouse.mjs --json
npx -y skills add Tremorsemetro/clickhouse-dbt-analytics --skill clickhouse --skill bigquery -y && node .agents/skills/clickhouse/scripts/check-clickhouse.mjs --json
```

## Included Skills (5)

| # | Skill | Domain | Diagnostic Script | Install Command | Summary |
| ---: | :--- | :--- | :--- | :--- | :--- |
| 1 | **[`clickhouse`](./skills/clickhouse/SKILL.md)** | Analytics And OLAP Warehouses | [`check-clickhouse.mjs`](./skills/clickhouse/scripts/check-clickhouse.mjs) | `npx -y skills add Tremorsemetro/clickhouse-dbt-analytics@clickhouse -y && node .agents/skills/clickhouse/scripts/check-clickhouse.mjs --json` | Production ClickHouse columnar OLAP engineering covering low-to-high cardinality `ORDER BY` primary keys, compressi... |
| 2 | **[`bigquery`](./skills/bigquery/SKILL.md)** | Analytics And OLAP Warehouses | [`check-bigquery.mjs`](./skills/bigquery/scripts/check-bigquery.mjs) | `npx -y skills add Tremorsemetro/clickhouse-dbt-analytics@bigquery -y && node .agents/skills/bigquery/scripts/check-bigquery.mjs --json` | Production Google BigQuery warehouse engineering covering `require_partition_filter`, multi-column clustering, nest... |
| 3 | **[`dbt`](./skills/dbt/SKILL.md)** | Analytics And OLAP Warehouses | [`check-dbt.mjs`](./skills/dbt/scripts/check-dbt.mjs) | `npx -y skills add Tremorsemetro/clickhouse-dbt-analytics@dbt -y && node .agents/skills/dbt/scripts/check-dbt.mjs --json` | Production dbt analytics engineering covering staging/intermediate/mart DAG layering, idempotent `incremental_strat... |
| 4 | **[`sql`](./skills/sql/SKILL.md)** | ORMs And Relational Databases | [`check-sql.mjs`](./skills/sql/scripts/check-sql.mjs) | `npx -y skills add Tremorsemetro/clickhouse-dbt-analytics@sql -y && node .agents/skills/sql/scripts/check-sql.mjs --json` | Production relational SQL engineering covering keyset seek pagination, concurrent transactional outbox claiming wit... |
| 5 | **[`pandas`](./skills/pandas/SKILL.md)** | Vector & ML Data | [`check-pandas.mjs`](./skills/pandas/scripts/check-pandas.mjs) | `npx -y skills add Tremorsemetro/clickhouse-dbt-analytics@pandas -y && node .agents/skills/pandas/scripts/check-pandas.mjs --json` | Production Pandas 2.x data engineering patterns covering Copy-on-Write hygiene, explicit PyArrow/nullable dtypes, p... |

## Workspace Diagnostics

Each skill includes a read-only Node.js ESM workspace inspector under `skills/<slug>/scripts/check-<slug>.mjs` supporting `--json`, `--strict`, `--schema`, and `--cwd <dir>`:

```bash
node skills/clickhouse/scripts/check-clickhouse.mjs --json
node skills/clickhouse/scripts/check-clickhouse.mjs --schema
```

## License

MIT License — see [LICENSE](./LICENSE) for details.
