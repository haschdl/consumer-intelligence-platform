"""Source-specific collection policies, independent of Spark."""
from mcp_adapter import ContractError


def rows(payload, field):
    value = payload.get(field)
    if not isinstance(value, list) or not all(isinstance(item, dict) for item in value):
        raise ContractError("Expected array of objects: " + field)
    return value


def more(payload):
    value = payload.get("has_more")
    if type(value) is not bool:
        raise ContractError("Missing boolean has_more")
    return value


def collect_pages(client, operation, field, limit, full=True):
    seen = set()
    for page in range(1, limit + 1):
        payload = client.call(operation, {"page": page, "size": 20})
        batch = rows(payload, field)
        fingerprint = repr(batch)
        if fingerprint in seen and more(payload):
            raise ContractError("Repeated page: " + operation)
        seen.add(fingerprint)
        yield from batch
        if not more(payload):
            return
        if not batch:
            raise ContractError("Empty page with has_more: " + operation)
    if full:
        raise ContractError("Pagination cap reached: " + operation)


def purchased_products(orders):
    result = {}
    for order in orders:
        for line in rows(order, "products"):
            product = line.get("product")
            if not isinstance(product, dict) or product.get("id") is None or not product.get("name"):
                raise ContractError("Order line lacks product identity")
            result.setdefault(str(product["id"]), product["name"])
    return result


def lookup_product(client, sink, product_id, name, page_limit):
    # Search is not lookup-by-ID. Never accept a name match as an identity match.
    for page in range(1, page_limit + 1):
        payload = client.call("product_search", {"queries": [name], "page": page, "size": 20})
        groups = rows(payload, "result")
        if len(groups) != 1:
            raise ContractError("Unexpected search result count")
        group = groups[0]
        if any(str(p.get("id")) == product_id for p in rows(group, "products")):
            outcome = "matched"
            break
        if not more(group):
            outcome = "not_found"
            break
    else:
        outcome = "search_cap_reached"
    sink.record("catalogue_lookup_outcome", {"product_id": product_id, "query": name},
                None, {"product_id": product_id, "outcome": outcome})
    return outcome


def collect(client, sink, mode, max_pages, refresh_pages, search_pages, catalogue, detail):
    tools = client.discover()
    if "get_orders" not in tools:
        raise ContractError("get_orders is not exposed by the MCP service")
    if mode == "probe":
        payload = client.call("get_orders", {"page": 1, "size": 1})
        rows(payload, "orders")
        more(payload)
        return
    full = mode == "backfill"
    # Refresh is a bounded overlapping window, not a proof of complete history.
    orders = list(collect_pages(client, "get_orders", "orders",
                               max_pages if full else refresh_pages, full=full))
    if detail:
        orders = [client.call("get_order", {"order_number": o["order_number"]}) for o in orders]
    products = purchased_products(orders)
    failures = []
    for operation, field in (
        ("get_product_lists", "product_lists"), ("get_dinner_lists", "product_lists"),
        ("get_liked_recipes", "recipes"), ("get_purchased_recipes", "recipes"),
    ):
        try:
            items = list(collect_pages(client, operation, field, max_pages))
            if field == "product_lists":
                for item in items:
                    client.call("get_product_list", {"product_list_id": item["id"]})
        except ContractError:
            failures.append(operation)
    for operation in ("get_cart", "likely_to_buy", "unique_for_you", "get_delivery_addresses"):
        try:
            client.call(operation)
        except ContractError:
            failures.append(operation)
    if catalogue:
        for product_id, name in sorted(products.items()):
            lookup_product(client, sink, product_id, name, search_pages)
    sink.record("collection_summary", {"mode": mode}, None, {
        "orders_observed": len(orders), "distinct_purchased_skus": len(products),
        "catalogue_requested": catalogue, "full_history_requested": full,
        "failed_domains": failures,
    })
    if failures:
        raise ContractError("Incomplete domains: " + ", ".join(failures))
