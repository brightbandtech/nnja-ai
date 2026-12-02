"""End to end over MCP, in process."""

import json

import pytest
from mcp import Client

from nnja_ai_mcp.server import build_server

pytestmark = pytest.mark.anyio

TOOLS = {
    "search",
    "describe_table",
    "describe_columns",
    "coverage",
    "schema_history",
    "known_issues",
    "update_log",
    "plan_read",
    "review_snippet",
}


async def test_tools_are_listed_read_only(cat):
    async with Client(build_server(cat)) as client:
        tools = (await client.list_tools()).tools
        assert {t.name for t in tools} == TOOLS
        assert all(t.annotations and t.annotations.read_only_hint for t in tools)


async def test_call_tool_structured(cat):
    async with Client(build_server(cat)) as client:
        res = await client.call_tool("search", {"query": "radiosonde"})
        assert not res.is_error
        data = res.structured_content or json.loads(res.content[0].text)
        assert data["tables"][0]["table"] == "conv/prepbufr/ADPUPA"


async def test_plan_read_over_mcp(cat):
    async with Client(build_server(cat)) as client:
        res = await client.call_tool(
            "plan_read", {"tables": ["NC021203"], "start": "2024-07-14", "end": "2024-07-14", "columns": ["LAT"]}
        )
        data = res.structured_content or json.loads(res.content[0].text)
        assert data["plan"]["route"] == "parquet" and data["script"].startswith("# /// script")


async def test_errors_carry_suggestions(cat):
    async with Client(build_server(cat)) as client:
        res = await client.call_tool("describe_table", {"table": "atms/atms/NC021204"})
        assert res.is_error
        assert "atms/atms/NC021203" in res.content[0].text


async def test_resources_and_prompts(cat):
    async with Client(build_server(cat)) as client:
        page = await client.read_resource("nnja://docs/get-started/choose-a-route")
        assert "Choose a route" in page.contents[0].text
        rec = await client.read_resource("nnja://table/atms-atms-nc021203")
        assert json.loads(rec.contents[0].text)["table"] == "atms/atms/NC021203"
        prompts = {p.name for p in (await client.list_prompts()).prompts}
        assert {"explore_a_type", "availability_audit", "validate_against_bufr", "training_cross_section"} <= prompts
