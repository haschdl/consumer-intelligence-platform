import pathlib
import sys
import unittest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1] / "src"))
from mcp_adapter import MathemClient, ContractError, decode
from collector import collect_pages, lookup_product, purchased_products


class Sink:
    def __init__(self):
        self.records = []

    def record(self, *args, **kwargs):
        self.records.append((args, kwargs))


class Fake:
    def list_tools(self):
        return [{"name": "mathem__get_orders", "inputSchema": {"properties": {}}},
                {"name": "clear_cart", "inputSchema": {}}]

    def call_tool(self, name, arguments):
        return {"structuredContent": {"orders": [], "has_more": False}, "isError": False}


class Pages:
    def __init__(self, values):
        self.values = iter(values)

    def call(self, *args):
        return next(self.values)


class IngestionTests(unittest.TestCase):
    def test_discovery_and_mutation_block(self):
        sink = Sink()
        client = MathemClient(Fake(), sink)
        self.assertEqual(client.discover(), ["get_orders"])
        self.assertEqual(client.call("get_orders"), {"orders": [], "has_more": False})
        self.assertEqual(len(sink.records), 2)
        with self.assertRaises(ContractError):
            client.call("clear_cart")

    def test_text_json(self):
        self.assertEqual(decode({"content": [{"type": "text", "text": '{"ok": true}'}]}), {"ok": True})

    def test_tool_error(self):
        with self.assertRaises(ContractError):
            decode({"isError": True, "structuredContent": {"ok": True}})

    def test_full_pagination_cap(self):
        with self.assertRaises(ContractError):
            list(collect_pages(Pages([{"orders": [{"id": 1}], "has_more": True}]),
                               "get_orders", "orders", 1))

    def test_bounded_refresh(self):
        result = list(collect_pages(Pages([{"orders": [{"id": 1}], "has_more": True}]),
                                    "get_orders", "orders", 1, full=False))
        self.assertEqual(result, [{"id": 1}])

    def test_exact_product_match(self):
        sink = Sink()
        client = Pages([{"result": [{"products": [{"id": 999}], "has_more": False}]}])
        self.assertEqual(lookup_product(client, sink, "123", "Example rice", 1), "not_found")
        self.assertEqual(len(sink.records), 1)

    def test_purchase_identity(self):
        self.assertEqual(purchased_products([{"products": [{"product": {"id": 123, "name": "Example rice"}}]}]),
                         {"123": "Example rice"})


if __name__ == "__main__":
    unittest.main()
