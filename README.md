# Consumer Intelligence Platform

Databricks-first personal grocery data platform. This public repository contains code and synthetic tests only; never commit personal order data, receipt bodies, tool responses, credentials or exports.

## Scope of this bundle

The first deployable slice collects Mathem data into a restricted Unity Catalog schema as managed Delta tables. It does not create an MCP service, use an LLM, mutate carts, or require Neon/Vercel. Silver, Gold, receipt ingestion and shopping agents are separate subsequent deliverables.

The collector uses the registered MCP Service `workspace.default.mathem` via the Unity Gateway endpoint `/ai-gateway/mcp-services/<catalog>.<schema>.<service>`. It discovers tool contracts at runtime, invokes only allowlisted read operations, and supports structured MCP output and single JSON text blocks.

## Deploy

Prerequisites: a personal/authorized workspace with serverless Jobs compute, a compatible Databricks CLI (>=0.258), the existing MCP service and a run identity with EXECUTE and parent UC access. Complete any Mathem provider OAuth login for that identity. The target catalog must already exist; the job creates its Bronze schema if necessary. Restrict its grants before collecting personal data, including any inherited permissions. The job identity needs USE CATALOG and USE SCHEMA plus CREATE SCHEMA/TABLE as applicable and MODIFY/SELECT on existing tables. The same account_key must refer to the same retailer account on every run.

    databricks auth login --host https://<workspace-host> --profile personal
    databricks bundle validate -t dev --profile personal
    databricks bundle deploy -t dev --profile personal
    databricks bundle run -t dev --profile personal mathem_ingestion --params mode=probe

The probe persists tool discovery and one order page, not just metadata. Inspect restricted Bronze tables before full collection. Override catalog/schema with bundle variables if desired (e.g. --var catalog=consumer_intelligence). Use the same variable values for validate, deploy and run.

    databricks bundle run -t dev --profile personal mathem_ingestion --params mode=backfill,catalogue=true

Optional `detail=true` calls get_order for every discovered order (otherwise get_orders is expected to contain line items, as observed in the connector). A full backfill stops at 50 pages, 20 orders/page; if has_more remains true it fails rather than asserting completeness. Search pages default to 3 per historical SKU. Catalogue search is by historical name but matches only exact retailer product IDs. Not-found and search-cap outcomes are retained. Historical or discontinued products are not silently replaced.

The same job supports `mode=refresh`: default overlapping three most recent order pages, plus saved lists, recipes, current cart, address and recommendation snapshots. This is a bounded refresh, not a completeness guarantee. Run full backfills periodically. Use `catalogue=true` explicitly when collecting prices; refresh mode covers SKUs in the refreshed order window, backfill mode covers SKUs in all fetched orders.

Production schedule is daily at 07:00 Stockholm time, paused by default. After proving unattended provider authentication, deploy the prod target with `schedule_status=UNPAUSED`. Dev and prod should use separate schemas or one writer only. No run_as identity is hard-coded; configure it in the target if needed. Do not schedule until the chosen identity can read the correct personal Mathem account.

## Data contract

| Table | Grain |
| --- | --- |
| consumer_bronze.mcp_observation | One collected tool response or collection outcome |
| consumer_bronze.ingestion_event | One lifecycle event per ingestion run |

The tables live in the configured catalog. Each successful observation keeps the complete SDK result envelope, decoded JSON payload, sanitized-by-construction tool arguments, content hash, timestamps and run ID. Unknown payload fields are preserved. Repeated observations are intentional for price history; the content hash supports downstream deduplication. No raw error messages are persisted because they may carry OAuth links. A failed run can leave useful partial observations; only a SUCCEEDED event marks completion. A hard process kill can leave STARTED without a terminal event and lose at most the unflushed small batch.

Example queries (adapt catalog/schema):

    SELECT operation, status, count(*) AS observations
    FROM workspace.consumer_bronze.mcp_observation
    GROUP BY operation, status;

    SELECT * FROM workspace.consumer_bronze.ingestion_event
    ORDER BY event_at DESC;

See docs/architecture.md for boundaries and planned source-to-target mapping.

## Local tests

    python -m unittest discover -s tests -v

These tests use fake MCP clients and do not call the workspace. The first target-workspace probe is required to validate the actual service's tool names, response shapes and authentication.

## References

- https://docs.databricks.com/aws/en/agents/custom-agents/use-mcp-tools
- https://docs.databricks.com/aws/en/dev-tools/bundles/examples
