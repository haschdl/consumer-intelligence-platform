"""Serverless job entrypoint: persist MCP observations to managed Delta."""
import argparse
import hashlib
import json
import re
import sys
import uuid
from datetime import datetime, timezone

from collector import collect
from mcp_adapter import MathemClient


def canonical(obj):
    return json.dumps(obj, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False)


def identifier(value):
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", value):
        raise ValueError("Invalid catalog/schema identifier")
    return "`" + value + "`"


def boolean(value):
    if value not in ("true", "false"):
        raise argparse.ArgumentTypeError("Use true or false")
    return value == "true"


def bounded(value):
    result = int(value)
    if not 1 <= result <= 50:
        raise argparse.ArgumentTypeError("Must be between 1 and 50")
    return result


class DeltaSink:
    def __init__(self, spark, catalog, schema, account, service):
        self.spark = spark
        self.account = account
        self.service = service
        self.run_id = str(uuid.uuid4())
        self.prefix = identifier(catalog) + "." + identifier(schema)
        self.table = self.prefix + ".mcp_observation"
        self.run_table = self.prefix + ".ingestion_event"
        self.buffer = []
        self.spark.sql("CREATE SCHEMA IF NOT EXISTS " + self.prefix)
        self.spark.sql(f"""CREATE TABLE IF NOT EXISTS {self.table} (
          observation_id STRING NOT NULL, run_id STRING NOT NULL,
          source_system STRING NOT NULL, account_key STRING NOT NULL,
          mcp_service STRING NOT NULL, operation STRING NOT NULL,
          observed_at TIMESTAMP NOT NULL, status STRING NOT NULL,
          arguments_json STRING NOT NULL, response_json STRING,
          payload_json STRING, content_sha256 STRING
        ) USING DELTA""")
        self.spark.sql(f"""CREATE TABLE IF NOT EXISTS {self.run_table} (
          run_id STRING NOT NULL, account_key STRING NOT NULL,
          event_at TIMESTAMP NOT NULL, mode STRING NOT NULL,
          status STRING NOT NULL, error_type STRING
        ) USING DELTA""")

    def record(self, operation, args, raw, payload, status="OK"):
        content = canonical(payload) if payload is not None else None
        self.buffer.append((
            str(uuid.uuid4()), self.run_id, "mathem", self.account, self.service,
            operation, datetime.now(timezone.utc), status, canonical(args),
            canonical(raw) if raw is not None else None, content,
            hashlib.sha256(content.encode("utf-8")).hexdigest() if content is not None else None,
        ))
        # Persist every order page; buffer smaller calls to reduce Delta commits.
        if len(self.buffer) >= 10 or operation in ("tools/list", "get_orders"):
            self.flush()

    def flush(self):
        if not self.buffer:
            return
        columns = ("observation_id string, run_id string, source_system string, "
                   "account_key string, mcp_service string, operation string, "
                   "observed_at timestamp, status string, arguments_json string, "
                   "response_json string, payload_json string, content_sha256 string")
        frame = self.spark.createDataFrame(self.buffer, columns)
        # Merge on observation_id makes a retry after an ambiguous commit safe.
        from delta.tables import DeltaTable
        DeltaTable.forName(self.spark, self.table).alias("t").merge(
            frame.alias("s"), "t.observation_id = s.observation_id"
        ).whenNotMatchedInsertAll().execute()
        self.buffer.clear()

    def event(self, mode, status, error_type=None):
        frame = self.spark.createDataFrame(
            [(self.run_id, self.account, datetime.now(timezone.utc), mode, status, error_type)],
            "run_id string, account_key string, event_at timestamp, mode string, status string, error_type string",
        )
        frame.write.mode("append").saveAsTable(self.run_table)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--schema", required=True)
    parser.add_argument("--service", required=True)
    parser.add_argument("--account", required=True)
    parser.add_argument("--mode", choices=["probe", "backfill", "refresh"], required=True)
    parser.add_argument("--catalogue", type=boolean, default=False)
    parser.add_argument("--detail", type=boolean, default=False)
    parser.add_argument("--max-pages", type=bounded, default=50)
    parser.add_argument("--refresh-pages", type=bounded, default=3)
    parser.add_argument("--search-pages", type=bounded, default=3)
    args = parser.parse_args()
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*){2}", args.service):
        parser.error("--service must be a three-part UC MCP service name")
    from pyspark.sql import SparkSession
    from databricks.sdk import WorkspaceClient
    from databricks_mcp import DatabricksMCPClient

    spark = SparkSession.builder.getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    sink = DeltaSink(spark, args.catalog, args.schema, args.account, args.service)
    sink.event(args.mode, "STARTED")
    try:
        workspace = WorkspaceClient()
        url = workspace.config.host.rstrip("/") + "/ai-gateway/mcp-services/" + args.service
        client = MathemClient(DatabricksMCPClient(server_url=url, workspace_client=workspace), sink)
        collect(client, sink, args.mode, args.max_pages, args.refresh_pages,
                args.search_pages, args.catalogue, args.detail)
        sink.flush()
    except Exception as exc:
        # Never print raw receipts, responses or OAuth URLs into job logs.
        sink.flush()
        sink.event(args.mode, "FAILED", type(exc).__name__)
        print("Ingestion failed; run_id=" + sink.run_id + " type=" + type(exc).__name__, file=sys.stderr)
        raise RuntimeError("Ingestion failed; inspect restricted Bronze run records") from None
    sink.event(args.mode, "SUCCEEDED")
    print("Ingestion succeeded; run_id=" + sink.run_id)


if __name__ == "__main__":
    main()
