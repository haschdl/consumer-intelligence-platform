"""Deterministic read-only MCP adapter. No Databricks dependency in unit tests."""
import json
import re

READ_TOOLS = frozenset({
    "get_orders", "get_order", "get_cart", "product_search", "get_product_lists",
    "get_dinner_lists", "get_product_list", "get_liked_recipes",
    "get_purchased_recipes", "likely_to_buy", "unique_for_you",
    "get_delivery_addresses", "get_delivery_slots", "order_tracking",
    "get_category", "get_brand", "similar_and_related_products", "recipe_search",
})


class ContractError(RuntimeError):
    pass


def as_dict(obj):
    if isinstance(obj, dict):
        return obj
    if hasattr(obj, "model_dump"):
        return obj.model_dump(mode="json", by_alias=True, exclude_none=True)
    raise ContractError("Unexpected MCP response type")


def decode(raw):
    if raw.get("isError") or raw.get("is_error"):
        raise ContractError("MCP tool reported error (check provider authentication)")
    structured = raw.get("structuredContent", raw.get("structured_content"))
    if isinstance(structured, dict):
        return structured
    blocks = raw.get("content", [])
    if len(blocks) == 1 and blocks[0].get("type") == "text":
        try:
            value = json.loads(blocks[0]["text"])
        except (ValueError, KeyError) as exc:
            raise ContractError("Expected JSON MCP result, got text") from exc
        if isinstance(value, dict):
            return value
    raise ContractError("Expected a single JSON object in MCP result")


class MathemClient:
    def __init__(self, client, sink):
        self.client = client
        self.sink = sink
        self.tools = {}

    def discover(self):
        contracts = [as_dict(tool) for tool in self.client.list_tools()]
        self.sink.record("tools/list", {}, {"tools": contracts}, {"tools": contracts})
        for item in contracts:
            name = item["name"]
            # Exact name, or namespaced name with an explicit separator.
            for logical in READ_TOOLS:
                if name == logical or re.search(r"(?:__|[./:-])" + re.escape(logical) + r"$", name):
                    if logical in self.tools:
                        raise ContractError("Ambiguous read tool: " + logical)
                    self.tools[logical] = item
        return sorted(self.tools)

    def call(self, operation, arguments=None):
        if operation not in READ_TOOLS or operation not in self.tools:
            raise ContractError("Unavailable or prohibited read tool: " + operation)
        args = dict(arguments or {})
        contract = self.tools[operation]
        schema = contract.get("inputSchema", contract.get("input_schema", {}))
        props = schema.get("properties", {})
        if "intent" in props:
            args["intent"] = "Collects personal grocery data for historical analysis."
        if schema.get("required"):
            missing = set(schema["required"]) - set(args)
            if missing:
                raise ContractError("Missing required arguments for " + operation)
        raw = as_dict(self.client.call_tool(contract["name"], arguments=args))
        if raw.get("isError") or raw.get("is_error"):
            # Avoid archiving provider login links or tokens embedded in errors.
            self.sink.record(operation, args, None, None, status="TOOL_ERROR")
            raise ContractError("MCP tool error: " + operation)
        # Preserve unexpected non-error envelopes before attempting interpretation.
        try:
            payload = decode(raw)
        except ContractError:
            # Plain text may contain OAuth sign-in links. Record only the failure.
            self.sink.record(operation, args, None, None, status="DECODE_ERROR")
            raise
        self.sink.record(operation, args, raw, payload)
        return payload
