import asyncio

from mcp import ClientSession
from mcp.client.streamable_http import streamable_http_client

MCP_URL = "http://127.0.0.1:8010/mcp"

TEST_ORDER_ID = "fa613bb6-82a0-47d3-a698-0191b39c8efd"


async def main():
    print("Connecting to MCP server...")

    async with streamable_http_client(MCP_URL) as (
        read_stream,
        write_stream,
    ):
        async with ClientSession(read_stream, write_stream) as session:

            # Initialize MCP connection.
            await session.initialize()
            print("MCP handshake successful.")

            # Discover tools.
            result = await session.list_tools()
            tool_names = [tool.name for tool in result.tools]

            print("\nAvailable MCP tools:")

            for name in tool_names:
                print(f"  - {name}")

            required_tools = {
                "get_order",
                "search_orders",
                "list_failures",
                "retry_order",
                "cancel_order",
            }

            missing_tools = required_tools - set(tool_names)

            if missing_tools:
                raise RuntimeError(
                    f"Missing MCP tools: {sorted(missing_tools)}"
                )

            print("\nAll five MCP tools discovered successfully.")

            # Test an existing read-only tool.
            print("\nTesting get_order...")

            order_result = await session.call_tool(
                "get_order",
                {"order_id": TEST_ORDER_ID},
            )

            if order_result.is_error:
                raise RuntimeError(
                    f"get_order failed: {order_result.content}"
                )

            print("get_order executed successfully.")

            for item in order_result.content:
                if hasattr(item, "text"):
                    print(item.text)
                else:
                    print(item)


if __name__ == "__main__":
    asyncio.run(main())