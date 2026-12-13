# Architecture and ingestion contracts

## Decisions

Databricks Jobs owns orchestration. Unity Catalog managed Delta tables own the raw source archive. Keep ingestion code independent of the analytical model: raw acquisition must not depend on AI enrichment or UI. Silver and Gold will be native Unity Catalog assets available directly to Genie, SQL and notebooks. Neon is optional for future application state, not the source of truth.

### Collection scope

| Operation | Policy |
| --- | --- |
| tools/list | Every run, preserve input/output schemas |
| get_orders | Full backfill or bounded overlap refresh |
| get_order | Optional per-order detail |
| get_product_lists / get_dinner_lists / get_product_list | All available list pages and details |
| get_liked_recipes / get_purchased_recipes | All available pages |
| get_cart / likely_to_buy / unique_for_you / get_delivery_addresses | Snapshot |
| product_search | Explicit catalogue collection; exact ID match recorded |
| order_tracking / get_delivery_slots | Future active-order / shopping workflow |
| get_category / get_brand / similar_and_related_products / recipe_search | Future on-demand enrichment |
| All write tools | Prohibited in this ingestion job |

MCP service tools may be renamed or filtered; discovery accepts exact names or names ending in a namespace separator plus the logical name. Missing required domains fail the run rather than being silently ignored. Collection outcomes record exact-match coverage. No direct product-by-ID tool was exposed by the sampled connector. The resource categories://tree and provider-specific rate limits have not been verified.

### Planned canonical contracts (not provisioned by this bundle)

Silver: order, order_version, order_line, receipt, receipt_line, financial_adjustment, adjustment_allocation, tax_summary, delivery_event, reconciliation_result; product, product_variant, retailer_listing, listing_version, product_identifier, category, product_relationship; price_observation, cart_snapshot, shopping_list_version, recipe_interaction.

Gold: finalized purchase facts, purchase-line facts, financial adjustment facts, product/brand/category/date dimensions, price observation facts, monthly expenditure, fee efficiency, product price history, promotion effectiveness and replenishment estimates.

Financial records distinguish quoted, invoiced and refunded amounts; do not infer missing fee breakdowns from residuals. Use decimal types and explicit units. Preserve actual weighed quantity from receipts. Keep gross and effective transaction prices separate, and catalogue observations distinct from paid prices. Do not equate products based on name alone. AI claims and preference evidence require provenance, validation status and version.

### Gmail

Gmail is a separate first-class source. The intended implementation will collect original receipt/confirmation messages and parse adjustments, VAT, actual weights and order versions. The target Gmail service and its tool names/output schema are not yet established. No Gmail calls are made by this bundle. Validate the managed Gmail MCP (e.g. system.ai.gmail) or a separately registered service before implementing that adapter. Restrict extraction to Mathem transactional messages; avoid unrelated mail.

### Recovery and privacy

Keep source rows immutable, with SQL permissions restricted to the ingestion and transformation identities. Avoid public Git, job stdout or Genie access to raw PII. Use separate schemas and restricted groups for Gold. For connector independence, export Bronze/ Silver/ Gold and schema definitions periodically to independently controlled encrypted storage. The export job is a future deliverable. Delta time travel alone is not an independent backup.

### Operational safety

The ingestion adapter does not invoke cart/list mutations. Future shopping execution is a separately authorized job and must reconcile before/after state and protect manually added items. No checkout automation.
