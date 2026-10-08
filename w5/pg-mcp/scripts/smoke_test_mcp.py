"""Start pg_mcp over stdio and verify its tools or run one query."""

import argparse
import asyncio
import json
import os
import sys
from pathlib import Path

from dotenv import load_dotenv
from fastmcp import Client
from fastmcp.client.transports import StdioTransport

PROJECT_ROOT = Path(__file__).resolve().parents[1]


async def run(database: str, question: str, list_only: bool) -> int:
    load_dotenv(PROJECT_ROOT / ".env")
    child_env = dict(os.environ)
    # A running pg_mcp may already own the metrics port; this smoke test does not need it.
    child_env["OBSERVABILITY_METRICS_ENABLED"] = "false"
    transport = StdioTransport(
        command=sys.executable,
        args=["-m", "pg_mcp"],
        cwd=str(PROJECT_ROOT),
        env=child_env,
    )

    async with Client(transport, timeout=120, init_timeout=120) as client:
        tools = await client.list_tools()
        names = [tool.name for tool in tools]
        print("可用工具:", names)
        if "query" not in names:
            print("测试失败: 未找到 query 工具", file=sys.stderr)
            return 1
        if list_only:
            print("连接测试通过 (未调用模型 API)")
            return 0

        result = await client.call_tool(
            "query",
            {"database": database, "question": question, "return_type": "result"},
        )
        payload = result.data if result.data is not None else result.structured_content
        if payload is None:
            payload = [getattr(block, "text", str(block)) for block in result.content]
        print(json.dumps(payload, ensure_ascii=False, indent=2, default=str))

        if result.is_error or (isinstance(payload, dict) and payload.get("success") is False):
            print("查询测试失败", file=sys.stderr)
            return 1
        print("查询测试通过")
        return 0


def main() -> int:
    parser = argparse.ArgumentParser(description="测试 pg_mcp 的 stdio 连接和查询工具")
    parser.add_argument("--database", default="test", help="DATABASES 中的数据库名称")
    parser.add_argument(
        "--question", default="统计 public schema 中的表数量", help="发送给 query 工具的问题"
    )
    parser.add_argument("--list-only", action="store_true", help="只检查连接和工具列表")
    args = parser.parse_args()
    return asyncio.run(run(args.database, args.question, args.list_only))


if __name__ == "__main__":
    raise SystemExit(main())
