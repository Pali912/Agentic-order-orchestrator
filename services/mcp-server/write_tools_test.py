import asyncio

from mcp import ClientSession
from mcp.client.streamable_http import streamable_http_client


MCP_URL = "http://127.0.0.1:8010/mcp"

TEST_ORDER_ID = "4fc28cd8-f05d-405d-aac6-7487db58de88"

async def main():

    print("Connecting to MCP server...")

    async with streamable_http_client(MCP_URL) as (
        read_stream,
        write_stream,
    ):
        async with ClientSession(read_stream, write_stream) as session:

            await session.initialize()
            print("MCP handshake successful.")

            print("\nTesting cancel_order tool...")

            result = await session.call_tool(
                "cancel_order",
                {
                    "order_id": TEST_ORDER_ID,
                    "reason": "Testing MCP human approval for cancellation",
                    "idempotency_key": "mcp-cancel-test-20261212-03",
                },
            )

            if result.is_error:
                raise RuntimeError(
                    f"cancel_order failed: {result.content}"
                )

            print("\nMCP tool response:")

            for item in result.content:
                if hasattr(item, "text"):
                    print(item.text)
                else:
                    print(item)

            print("\nCancellation approval request submitted successfully.")


if __name__ == "__main__":
    asyncio.run(main())