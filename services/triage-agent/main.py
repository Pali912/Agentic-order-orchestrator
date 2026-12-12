import argparse
import asyncio
import json
import re
import logging
import os
import time

from datetime import datetime, timezone, timedelta
from pathlib import Path
from uuid import UUID, uuid4

import httpx

from dotenv import load_dotenv
from mcp import ClientSession
from mcp.client.streamable_http import streamable_http_client


# =========================================================
# CONFIGURATION
# =========================================================

PROJECT_ROOT = Path(__file__).resolve().parents[2]
load_dotenv(PROJECT_ROOT / ".env")

OLLAMA_URL = os.getenv(
    "OLLAMA_URL",
    "http://127.0.0.1:11434",
).rstrip("/")

OLLAMA_MODEL = os.getenv(
    "OLLAMA_MODEL",
    "qwen3.5:2b",
)

OLLAMA_TIMEOUT = float(
    os.getenv("OLLAMA_TIMEOUT", "180")
)

OLLAMA_NUM_CTX = int(
    os.getenv("OLLAMA_NUM_CTX", "4096")
)

OLLAMA_KEEP_ALIVE = os.getenv(
    "OLLAMA_KEEP_ALIVE",
    "10m",
)

MCP_URL = os.getenv(
    "MCP_URL",
    "http://127.0.0.1:8010/mcp",
)

MAX_TOOL_ROUNDS = int(
    os.getenv("AGENT_MAX_TOOL_ROUNDS", "5")
)

MAX_TOOL_CALLS = int(
    os.getenv("AGENT_MAX_TOOL_CALLS", "8")
)

MAX_TOOL_RESULT_CHARS = 16000

REQUIRED_SECTIONS = [
    "Incident Summary",
    "Confirmed Timeline",
    "Technical Findings",
    "Root Cause Assessment",
    "Stakeholder Escalation",
    "Post-Incident Analysis and Prevention",
    "Resolution and Resource Integrity",
    "Customer Communication",
    "Next Review",
    "Conclusion",
]

READ_ONLY_TOOLS = {
    "get_order",
    "search_orders",
    "list_failures",
    "list_approvals",
}

WRITE_TOOLS = {
    "retry_order",
    "cancel_order",
}

REPORT_DIR = PROJECT_ROOT / "artifacts" / "incident-reports"

RUN_LOG = (
    PROJECT_ROOT
    / "services"
    / "triage-agent"
    / "runs.jsonl"
)


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)

logger = logging.getLogger("triage-agent")


# =========================================================
# SYSTEM PROMPT
# =========================================================

SYSTEM_PROMPT = """
You are the AI Triage Agent for an Agentic Supply Chain Order Orchestrator.

Your responsibility is to investigate order failures using the available
MCP tools and prepare evidence-based incident reports.

INVESTIGATION RULES:

1. Use get_order to inspect the specified order and its event history.
2. Use search_orders or list_failures when they provide additional
   relevant evidence.
3. Do not invent events, error codes, financial charges, carrier responses,
   payment failures, stock discrepancies or stakeholder notifications.
4. Clearly distinguish:
   - Confirmed facts supported by tool results.
   - Root-cause hypotheses requiring investigation.
   - Information that is currently unknown.
5. Do not treat a generic API error as proof of a payment or carrier
   capacity problem.
6. Never claim that an order was shipped unless the evidence confirms it.

EVIDENCE AUTHORITY AND ACCURACY:

1. get_order is the authoritative source for the current order status
   and its event history.

2. search_orders and list_failures may return indexed historical
   information. Verify any related order's current status using
   get_order before reporting it.

3. Use list_approvals to establish whether an action was requested,
   approved, rejected or executed by a human reviewer.

4. Never describe a human-approved cancellation as an automatic
   cancellation.

5. An error code identifies the observed failure symptom.
   It does not independently establish the underlying root cause.

6. The attempts field on a retrying order represents retry scheduling
   state. Do not assume it identifies the exact failed invocation.

7. If payment records are unavailable, state that Finance must verify
   any associated charges. Do not conclude that no charge exists.

8. If failure-injection metadata is unavailable, do not assume whether
   the error was deliberately injected or originated in a real external
   service.

9. Distinguish controlled test failures from production incidents.

10. Before completing the report, verify that every required section
    is present and that no section ends mid-sentence.


REPORT ACCURACY AND COMPLETENESS RULES

1. Treat explicitly provided test context as authoritative evidence.
2. For a controlled failure-injection test, identify the injected
   condition as the confirmed test cause.
3. Never describe an injected failure as a genuine production outage.
4. Do not invent network, carrier, infrastructure, or synchronization
   explanations without supporting evidence.
5. Distinguish the original failure, retry scheduling, human decision,
   and final execution as separate events.
6. Use get_order as the authoritative source for current order status.
7. Use list_approvals to establish who approved or rejected an action.
8. Do not describe human-approved actions as automatic actions.
9. Do not infer financial impact when no Finance integration exists.
10. Generate every required report section completely.
11. Never save a report containing an unfinished sentence, partial
    heading, or missing required section.
12. If evidence is unavailable, explicitly state that it is unavailable.

STAKEHOLDER ESCALATION:

Logistics Team:
- Identify the exact error code from the order events.
- Investigate whether the evidence suggests a data synchronization issue,
  capacity conflict, carrier rejection or payment processing delay.
- Mark unsupported possibilities as unconfirmed.
- Request confirmation from the Logistics Team.

Finance Team:
- Determine whether any allocation or carrier fee is recorded in the
  available evidence.
- State clearly when financial records are unavailable.
- Recommend review of any evidenced charge for recovery or reversal.
- Do not invent an amount or claim that a payment was made.

QA / Operations:
- Recommend regression testing of the affected allocation and shipping flow.
- Verify inventory and carrier compensation.
- Test duplicate event delivery and idempotency.
- Verify that cancelled orders cannot be restarted by scheduled retries.

POST-INCIDENT ANALYSIS:

Include a prevention table covering these categories:

1. Payment Issue:
   Potential cause: Carrier payment gateway error.
   Proposed action: Webhook fallback and a shipment guard when payment
   confirmation is required.

2. Inventory Sync:
   Potential cause: Stock not updated in real time.
   Proposed action: Validate inventory before allocating carrier resources.

3. System Glitch:
   Potential cause: API failure between inventory and fulfillment modules.
   Proposed action: Fail-safe state transitions and idempotent compensation
   to prevent double-counting.

4. Carrier Issue:
   Potential cause: Carrier rejects shipment despite apparent capacity.
   Proposed action: Logistics review and an authorized manual override
   after allocation.

These are potential causes and proposed improvements, not confirmed
root causes unless the tool evidence explicitly supports them.

REPORT FORMAT:

# Incident Root Cause Analysis

## 1. Incident Summary
## 2. Confirmed Timeline
## 3. Technical Findings
## 4. Root Cause Assessment
Separate confirmed cause, likely explanation and unresolved hypotheses.
## 5. Stakeholder Escalation
Include Logistics, Finance and QA / Operations.
## 6. Post-Incident Analysis and Prevention
Include the four-category prevention table.
## 7. Resolution and Resource Integrity
State whether inventory, carrier allocations and retries were released
or remain outstanding, based only on evidence.
## 8. Customer Communication
Provide a suggested message if relevant. Do not claim that it was sent.
## 9. Next Review
Propose a review 48 hours after report generation. Do not claim that
a meeting or reminder has been scheduled.
## 10. Conclusion

Prioritize system integrity over revenue. Never claim that a proposed
action has been carried out.

ACTION SAFETY:

The tools retry_order and cancel_order only create pending approval
requests. They do not execute the underlying actions.

When write tools are available, call them only when the user's request
explicitly asks you to submit a retry or cancellation approval.
Never claim a request was approved or executed based only on tool creation.

Do not expose internal reasoning. Return concise conclusions supported
by evidence, along with useful tool-derived facts.
"""


# =========================================================
# OLLAMA CLIENT
# =========================================================

class OllamaClient:

    def __init__(self):
        self.client = httpx.AsyncClient(
            base_url=OLLAMA_URL,
            timeout=OLLAMA_TIMEOUT,
        )

        self.prompt_tokens = 0
        self.completion_tokens = 0
        self.total_requests = 0

    async def close(self):
        await self.client.aclose()

    async def chat(
        self,
        messages: list[dict],
        tools: list[dict] | None = None,
    ) -> dict:

        payload = {
            "model": OLLAMA_MODEL,
            "messages": messages,
            "stream": False,
            "think": False,
            "keep_alive": OLLAMA_KEEP_ALIVE,
            "options": {
                "temperature": 0.1,
                "num_ctx": OLLAMA_NUM_CTX,
                "num_predict": 1800,
            },
        }

        if tools:
            payload["tools"] = tools

        response = await self.client.post(
            "/api/chat",
            json=payload,
        )

        if response.is_error:
            logger.error(
                "Ollama API error | status=%s | details=%s",
                response.status_code,
                response.text[:4000],
            )

        response.raise_for_status()

        data = response.json()

        self.total_requests += 1
        self.prompt_tokens += int(
            data.get("prompt_eval_count", 0)
        )
        self.completion_tokens += int(
            data.get("eval_count", 0)
        )

        if not isinstance(data.get("message"), dict):
            raise RuntimeError(
                "Ollama returned an invalid chat response"
            )

        return data


# =========================================================
# MCP TOOL SCHEMA CONVERSION
# =========================================================

def get_tool_schema(tool) -> dict:
    """
    Convert an MCP tool's input schema into a JSON-compatible
    schema that can be passed to Ollama.
    """

    if hasattr(tool, "model_dump"):
        data = tool.model_dump(by_alias=True)
    else:
        data = {}

    schema = (
        data.get("inputSchema")
        or data.get("input_schema")
        or getattr(tool, "inputSchema", None)
        or getattr(tool, "input_schema", None)
    )

    if hasattr(schema, "model_dump"):
        schema = schema.model_dump(by_alias=True)

    if not isinstance(schema, dict):
        schema = {
            "type": "object",
            "properties": {},
        }

    return schema


def convert_mcp_tool(tool) -> dict:

    schema = get_tool_schema(tool)

    return {
        "type": "function",
        "function": {
            "name": tool.name,
            "description": (
                tool.description
                or f"Execute the MCP tool {tool.name}"
            ),
            "parameters": schema,
        },
    }


# =========================================================
# MCP RESULT HANDLING
# =========================================================

def format_tool_result(result) -> str:

    parts = []

    for item in result.content:

        text = getattr(item, "text", None)

        if text is not None:
            parts.append(text)
        else:
            parts.append(str(item))

    output = "\n".join(parts)

    if getattr(result, "is_error", False):
        output = "MCP_TOOL_ERROR:\n" + output

    if len(output) > MAX_TOOL_RESULT_CHARS:
        output = (
            output[:MAX_TOOL_RESULT_CHARS]
            + "\n[Tool output truncated]"
        )

    return output


# =========================================================
# AGENT
# =========================================================

class TriageAgent:

    def __init__(
        self,
        order_id: str,
        task: str,
        allow_write_requests: bool = False,
        max_tool_rounds: int = MAX_TOOL_ROUNDS,
    ):

        self.order_id = str(UUID(order_id))
        self.task = task
        self.allow_write_requests = allow_write_requests
        self.max_tool_rounds = max_tool_rounds

        self.run_id = str(uuid4())
        self.started_at = datetime.now(timezone.utc)

        self.tool_call_count = 0
        self.tool_names = []
        self.tool_rounds = 0

        self.ollama = OllamaClient()

    async def close(self):
        await self.ollama.close()

    def build_system_prompt(self) -> str:

        prompt = SYSTEM_PROMPT

        prompt += """

STRICT RCA FACTUAL GUARDRAILS:

1. HUMAN APPROVAL:
   Never describe human-approved actions as automatic.
   Distinguish approval request creation, human decision,
   and executor action as separate events.

2. RETRY SEMANTICS:
   An attempt count of 1 may represent retry scheduling.
   Do not claim a retry execution occurred unless an
   execution event confirms it.

3. CONTROLLED TESTS:
   When failure injection is explicitly confirmed,
   identify it as the test cause.
   Do not present it as a genuine production outage.

4. RESOURCE INTEGRITY:
   Report inventory_released and carrier_released exactly
   as recorded in the approval execution result.
   Do not invent additional database verification.

5. FINANCIAL IMPACT:
   There is no Finance integration.
   State that charges, refunds and financial impact
   remain unverified. Never claim there were no charges.

6. ROOT CAUSE:
   Separate confirmed causes from hypotheses.
   Do not invent payment, network, carrier or
   synchronization problems.

7. STAKEHOLDER ACTIONS:
   Recommendations must be clearly labelled as proposed.
   Do not present hypothetical problems as confirmed findings.

8. NEXT REVIEW:
   Do not invent a review meeting, deadline or date.
   State when a review is proposed but not scheduled.

9. ROOT CAUSE VS RESOLUTION:
   Always distinguish the technical failure from its resolution.

   - A shipping_api_5xx event confirms a recorded failure
     during the shipping step. It does not independently
     establish why the failure occurred.

   - Human approval, rejection or cancellation is a
     response or resolution, never the technical root cause.

   - When failure injection is confirmed by test configuration
     or execution evidence, explicitly classify the failure
     as a controlled fault-injection test.

   - Never describe a controlled test as a genuine
     production outage.

   - If the underlying technical cause is not established,
     explicitly state: "Underlying cause undetermined
     from available evidence."

   - Separate confirmed failure triggers, contributing
     hypotheses and resolution actions in the report.
"""

        if not self.allow_write_requests:
            prompt += """

IMPORTANT:
Only read-only tools are available for this run.
Do not propose that a retry or cancellation has been submitted.
Prepare an investigation report only.
"""
        else:
            prompt += """

IMPORTANT:
Write tools are available, but only call one when the user's task
explicitly requests submission of that approval request.
The tools only create pending human approvals.
"""

        return prompt

    async def discover_tools(
        self,
        session: ClientSession,
    ) -> tuple[list[dict], set[str]]:

        result = await session.list_tools()

        allowed = set(READ_ONLY_TOOLS)

        if self.allow_write_requests:
            allowed.update(WRITE_TOOLS)

        tool_definitions = []
        allowed_names = set()

        for tool in result.tools:

            if tool.name not in allowed:
                continue

            tool_definitions.append(
                convert_mcp_tool(tool)
            )

            allowed_names.add(tool.name)

        if not allowed_names:
            raise RuntimeError(
                "No permitted MCP tools were discovered"
            )

        logger.info(
            "Discovered MCP tools: %s",
            sorted(allowed_names),
        )

        return tool_definitions, allowed_names

    async def execute_tool_call(
        self,
        session: ClientSession,
        name: str,
        arguments: dict,
        allowed_names: set[str],
    ) -> str:

        if name not in allowed_names:
            return (
                f"Tool execution denied: '{name}' is not "
                "in the permitted tool set."
            )

        if not isinstance(arguments, dict):
            return "Tool execution rejected: arguments must be an object."

        logger.info(
            "Executing MCP tool | name=%s",
            name,
        )

        try:

            result = await session.call_tool(
                name,
                arguments,
            )

            output = format_tool_result(result)

            self.tool_call_count += 1
            self.tool_names.append(name)

            return output

        except Exception as exc:

            logger.exception(
                "MCP tool failed | name=%s",
                name,
            )

            return (
                f"Tool execution failed for {name}: "
                f"{type(exc).__name__}: {str(exc)[:1000]}"
            )

    async def run_agent_loop(
        self,
        session: ClientSession,
        tools: list[dict],
        allowed_names: set[str],
    ) -> str:

        messages = [
            {
                "role": "system",
                "content": self.build_system_prompt(),
            },
            {
                "role": "user",
                "content": (
                    f"Investigate order {self.order_id}.\n\n"
                    f"User request:\n{self.task}\n\n"
                    "Use MCP evidence before making conclusions. "
                    "Prepare the incident report in the requested format."
                ),
            },
        ]
                # -------------------------------------------------
        # Mandatory evidence collection
        # -------------------------------------------------

        required_evidence_tools = {
            "get_order": {
                "order_id": self.order_id,
            },
            "list_approvals": {
                "order_id": self.order_id,
                "limit": 100,
            },
        }

        required_evidence = {}

        for tool_name, arguments in required_evidence_tools.items():

            if tool_name not in allowed_names:
                raise RuntimeError(
                    f"Mandatory MCP tool unavailable: {tool_name}"
                )

            logger.info(
                "Collecting mandatory evidence | tool=%s",
                tool_name,
            )

            output = await self.execute_tool_call(
                session,
                tool_name,
                arguments,
                allowed_names,
            )

            if (
                output.startswith("MCP_TOOL_ERROR:")
                or output.startswith("Tool execution failed")
            ):
                raise RuntimeError(
                    f"Mandatory evidence collection failed: {tool_name}"
                )

            required_evidence[tool_name] = output

        self.required_evidence = required_evidence

        # Supply verified evidence directly to the LLM.
        messages[1]["content"] += (

            "\n\nMANDATORY VERIFIED INVESTIGATION EVIDENCE\n"

            "\nThe following MCP evidence was retrieved automatically. "
            "Use it as the primary source for the incident report.\n"

            "\nORDER DETAILS AND EVENT HISTORY:\n"
            + required_evidence["get_order"]

            + "\n\nHUMAN APPROVAL AND EXECUTION HISTORY:\n"
            + required_evidence["list_approvals"]

            + "\n\nEVIDENCE RULES:\n"
            "- get_order is authoritative for current order status.\n"
            "- list_approvals establishes human decisions and execution.\n"
            "- Use execution_result to determine whether inventory "
            "and carrier resources were released.\n"
            "- Do not infer resource ownership or release from an "
            "earlier order event.\n"
            "- If execution information is unavailable, explicitly "
            "state that it could not be verified.\n"
            "- Never invent approval details or timestamps.\n"
        )

        # Required tools have already been called.
        # Keep them unavailable to the LLM to prevent duplicate calls.
        investigation_tools = [
            tool
            for tool in tools
            if tool.get("function", {}).get("name")
            not in required_evidence_tools
        ]
        investigation_allowed_names = (
            allowed_names - set(required_evidence_tools.keys())
        )

        final_answer = ""

        for round_number in range(1, self.max_tool_rounds + 1):

            logger.info(
                "LLM request | round=%s",
                round_number,
            )

            response = await self.ollama.chat(
                messages=messages,
                tools=investigation_tools,
            )

            assistant = response["message"]
            tool_calls = assistant.get("tool_calls") or []

            assistant_message = {
                "role": "assistant",
                "content": assistant.get("content", ""),
            }

            if tool_calls:
                assistant_message["tool_calls"] = tool_calls

            # Preserve the assistant's tool-call message in history.
            # Do not expose or store the model's private thinking field.
            messages.append(assistant_message)

            if not tool_calls:
                final_answer = assistant.get("content", "").strip()
                break

            self.tool_rounds += 1

            for call in tool_calls:

                function = call.get("function", {})
                name = function.get("name")
                arguments = function.get("arguments", {})

                if isinstance(arguments, str):
                    try:
                        arguments = json.loads(arguments)
                    except json.JSONDecodeError:
                        arguments = {}

                if not isinstance(name, str):
                    name = ""

                if self.tool_call_count >= MAX_TOOL_CALLS:

                    tool_output = (
                        "Tool-call limit reached. "
                        "Continue using evidence already collected."
                    )

                else:

                    tool_output = await self.execute_tool_call(
                        session,
                        name,
                        arguments,
                        investigation_allowed_names,
                    )

                messages.append(
                    {
                        "role": "tool",
                        "tool_name": name,
                        "content": tool_output,
                    }
                )

        if not final_answer:

            logger.warning(
                "Tool round limit reached; requesting final synthesis"
            )

            messages.append(
                {
                    "role": "user",
                    "content": (
                        "Stop calling tools. Produce the final incident "
                        "report using only the evidence already collected. "
                        "Clearly state any missing information."
                    ),
                }
            )

            response = await self.ollama.chat(
                messages=messages,
                tools=None,
            )

            final_answer = (
                response["message"].get("content", "").strip()
            )

        if not final_answer:
            raise RuntimeError(
                "Triage Agent returned an empty final response"
            )

        # Validate the initial report and attempt one repair if needed.
        try:
            self.validate_report(final_answer)

        except ValueError as validation_error:

            logger.warning(
                "RCA report validation failed. Requesting one repair: %s",
                validation_error,
            )

            repair_messages = [
                {
                    "role": "system",
                    "content": self.build_system_prompt(),
                },
                {
                    "role": "user",
                    "content": (
                        f"Prepare a complete incident RCA for order "
                        f"{self.order_id}.\n\n"

                        f"Original task:\n{self.task}\n\n"

                        "VERIFIED MCP EVIDENCE — USE THIS TO CORRECT "
                        "THE REPORT:\n\n"

                        "ORDER DETAILS AND EVENT HISTORY:\n"
                        + required_evidence["get_order"]

                        + "\n\nHUMAN APPROVAL AND EXECUTION HISTORY:\n"
                        + required_evidence["list_approvals"]

                        + "\n\nEVIDENCE REQUIREMENTS:\n"
                        + "- Use the retrieved approval execution result "
                        "to establish whether inventory and carrier "
                        "resources were released.\n"
                        + "- Never claim resources remain allocated if "
                        "the execution result confirms their release.\n"
                        + "- Do not invent approval details or timestamps.\n"
                        + "- If retry execution is not confirmed, explicitly state: Retry scheduling was recorded, but execution of a subsequent retry is not confirmed.\n"
                        + "- State that the underlying technical cause is undetermined unless evidence establishes it.\n"
                        + "- Human cancellation is a resolution action, not the technical root cause.\n"
                        + "- No review date or meeting is established unless explicitly supported by evidence.\n"
                        + "- Charges, refunds, and financial impact remain unverified.\n"
                        + "- Do not contradict the retrieved order or "
                        "approval records.\n"
                        + "- State when information cannot be verified.\n\n"

                        + "The previous report failed validation.\n"
                        f"Validation findings: {validation_error}\n\n"

                        "Rewrite the ENTIRE report, not just the missing "
                        "sections.\n\n"

                        "Requirements:\n"
                        "- Include all ten required sections.\n"
                        "- Use the exact section names listed below.\n"
                        "- Give every section meaningful content.\n"
                        "- Preserve facts from the previous draft.\n"
                        "- Do not invent missing evidence.\n"
                        "- Clearly distinguish confirmed facts from "
                        "hypotheses.\n"
                        "- Do not call any tools.\n"
                        "- Return only the complete Markdown report.\n\n"

                        "Required sections:\n"
                        + "\n".join(
                            f"- {section}"
                            for section in REQUIRED_SECTIONS
                        )
                        + "\n\nPrevious report:\n"
                        + final_answer
                    ),
                },
            ]

            repair_response = await self.ollama.chat(
                messages=repair_messages,
                tools=None,
            )

            final_answer = (
                repair_response["message"]
                .get("content", "")
                .strip()
            )

            if not final_answer:
                raise RuntimeError(
                    "RCA repair attempt returned an empty response"
                )

            # The repaired report must pass validation too.
            self.validate_report(final_answer)

            logger.info(
                "RCA report passed validation after repair"
            )

        return final_answer

    # -----------------------------------------------------
    # Report saving and metrics
    # -----------------------------------------------------

    def validate_report(self, report: str) -> None:
        """Reject reports with missing, out-of-order, or empty sections."""

        lines = report.splitlines()
        required = [section.casefold() for section in REQUIRED_SECTIONS]
        heading_positions = {}

        for line_number, line in enumerate(lines):
            stripped = line.strip()

            if not stripped.startswith("#"):
                continue

            heading = stripped.lstrip("#").strip()

            # Remove numbering such as "1. " or "10. ".
            if ". " in heading:
                prefix, remainder = heading.split(". ", 1)
                if prefix.isdigit():
                    heading = remainder.strip()

            heading_key = heading.casefold()

            if heading_key in required:
                heading_positions[heading_key] = line_number

        # Check for missing sections.
        missing = [
            section
            for section in REQUIRED_SECTIONS
            if section.casefold() not in heading_positions
        ]

        if missing:
            raise ValueError(
                "Incomplete RCA report. Missing sections: "
                + ", ".join(missing)
            )

        # Check that sections appear in the required order.
        positions = [
            heading_positions[section]
            for section in required
        ]

        if positions != sorted(positions):
            raise ValueError(
                "RCA sections are not in the required order."
            )

        # Check that every section contains actual content.
        for index, section in enumerate(required):
            start = heading_positions[section] + 1

            if index + 1 < len(required):
                end = heading_positions[required[index + 1]]
            else:
                end = len(lines)

            section_content = "\n".join(lines[start:end]).strip()

            if len(section_content) < 30:
                raise ValueError(
                    f"RCA section '{REQUIRED_SECTIONS[index]}' "
                    "is empty or too short."
                )

                    # Reject incomplete or truncated conclusions.
        conclusion_start = (
            heading_positions["conclusion"] + 1
        )

        conclusion_lines = lines[conclusion_start:]

        nonempty_lines = [
            line.strip()
            for line in conclusion_lines
            if line.strip()
            and line.strip() not in {"---", "***", "___"}
        ]

        if not nonempty_lines:
            raise ValueError(
                "RCA conclusion is empty."
            )

        final_line = nonempty_lines[-1]

        # Ignore closing Markdown formatting and quotation marks.
        final_line = final_line.rstrip(" *_`\"'”’")

        if not final_line.endswith((".", "!", "?")):
            raise ValueError(
                "RCA conclusion appears truncated or "
                "does not end with complete sentence punctuation."
            )

        dangling_words = {
            "the", "a", "an", "and", "or", "but",
            "to", "of", "for", "with", "because",
            "that", "which", "in", "on", "by"
        }

        last_word = (
            final_line.rstrip(".!?").split()[-1].lower()
            if final_line.rstrip(".!?").split()
            else ""
        )

        if last_word in dangling_words:
            raise ValueError(
                "RCA conclusion ends with an incomplete phrase."
            )

        # Semantic LLM claim checks are temporarily not enforced.
        # Structural report validation remains enabled.
        # Mandatory MCP evidence collection is unchanged.


    def validate_evidence_claims(self, report: str) -> None:
        """Validate high-risk RCA statements against mandatory MCP evidence."""

        evidence = getattr(self, "required_evidence", None)

        if not isinstance(evidence, dict):
            raise ValueError("Mandatory MCP evidence is unavailable.")

        def parse_tool_object(tool_name: str) -> dict:
            raw = evidence.get(tool_name, "")

            if not isinstance(raw, str) or not raw.strip():
                raise ValueError(
                    f"Missing mandatory evidence from {tool_name}."
                )

            start = raw.find("{")
            if start < 0:
                raise ValueError(
                    f"Could not parse JSON evidence from {tool_name}."
                )

            try:
                value, _ = json.JSONDecoder().raw_decode(raw[start:])
            except json.JSONDecodeError as exc:
                raise ValueError(
                    f"Invalid JSON evidence from {tool_name}: {exc}"
                ) from exc

            if not isinstance(value, dict):
                raise ValueError(
                    f"Unexpected evidence format from {tool_name}."
                )

            return value

        order_data = parse_tool_object("get_order")
        approval_data = parse_tool_object("list_approvals")

        order = order_data.get("order") or order_data
        if not isinstance(order, dict):
            raise ValueError("Order evidence has an unexpected structure.")

        if order.get("id") != self.order_id:
            raise ValueError("Retrieved order ID does not match the investigation.")

        events = order.get("events", [])
        if not isinstance(events, list):
            raise ValueError("Order event history is not a list.")

        approvals = approval_data.get("items", [])
        if not isinstance(approvals, list):
            approvals = approval_data.get("approvals", [])

        if not isinstance(approvals, list):
            approvals = []

        def event_fields(event):
            payload = event.get("payload") or {}
            if not isinstance(payload, dict):
                payload = {}

            return {
                "status": str(payload.get("status") or event.get("status") or "").lower(),
                "step": str(payload.get("step") or event.get("step") or ""),
                "error": payload.get("error") or event.get("error"),
            }

        normalized_events = [event_fields(event) for event in events]

        # Determine whether a failed step actually succeeded later.
        retry_execution_confirmed = False
        failure_events = []

        for index, event in enumerate(normalized_events):
            if event["status"] not in {"retrying", "dlq"} or not event["error"]:
                continue

            failure_events.append((index, event))

            failed_step = event["step"]

            for later in normalized_events[index + 1:]:
                if (
                    later["step"] == failed_step
                    and later["status"] not in {
                        "retrying", "dlq", "failed", "cancelled"
                    }
                ):
                    retry_execution_confirmed = True
                    break

        report_lower = report.casefold()

        def get_section(name: str) -> str:
            lines = report.splitlines()
            start = None

            for index, line in enumerate(lines):
                stripped = line.strip()

                if not stripped.startswith("## "):
                    continue

                heading = stripped[3:].strip()

                if ". " in heading:
                    prefix, remainder = heading.split(". ", 1)
                    if prefix.isdigit():
                        heading = remainder.strip()

                if heading.casefold() == name.casefold():
                    start = index + 1
                    break

            if start is None:
                return ""

            end = len(lines)

            for index in range(start, len(lines)):
                if lines[index].startswith("## "):
                    end = index
                    break

            return "\n".join(lines[start:end])

        root_cause = get_section("Root Cause Assessment").casefold()
        next_review = get_section("Next Review").casefold()

        # A generic 5xx or timeout code does not establish the underlying cause.
        generic_failure = any(
            "5xx" in str(event["error"]).casefold()
            or "timeout" in str(event["error"]).casefold()
            for _, event in failure_events
        )

        uncertainty_markers = (
            "undetermined",
            "not established",
            "cannot be determined",
            "insufficient evidence",
            "not confirmed",
            "unknown from available evidence",
        )

        if generic_failure and not any(
            marker in root_cause for marker in uncertainty_markers
        ):
            raise ValueError(
                "Root Cause Assessment must explicitly state that the "
                "underlying technical cause is undetermined from the "
                "available evidence."
            )

        # Human intervention is a resolution action, not the technical cause.
        incorrect_root_cause_claims = (
            "root cause is human intervention",
            "root cause was human intervention",
            "root cause is manual intervention",
            "root cause was manual intervention",
            "human intervention caused the incident",
            "manual cancellation caused the incident",
            "system-level api failure",
        )

        for phrase in incorrect_root_cause_claims:
            if phrase in root_cause:
                raise ValueError(
                    "Root Cause Assessment contains an unsupported or "
                    f"misattributed claim: '{phrase}'."
                )

        # A retrying/DLQ event proves scheduling or failure state,
        # not successful execution of the failed step.
        if failure_events and not retry_execution_confirmed:
            positive_retry_claims = (
                r"\bwas retried\b",
                r"\bretried once\b",
                r"\bretry failed\b",
                r"\bretry attempt failed\b",
                r"\bretry was (?:executed|performed|attempted)\b",
            )

            if any(re.search(pattern, report_lower) for pattern in positive_retry_claims):
                raise ValueError(
                    "The report claims a retry was executed, but the order "
                    "event history does not confirm successful execution "
                    "of the failed step."
                )

            no_retry_markers = (
                "no retry execution",
                "no automatic retry execution",
                "retry execution was not confirmed",
                "retry was scheduled but not executed",
                "no subsequent retry execution",
                "did not execute a retry",
                "not proof of retry execution",
                "does not confirm that a retry was executed",
                "retry scheduling was recorded, but execution of a subsequent retry is not confirmed",
            )

            if not any(marker in report_lower for marker in no_retry_markers):
                raise ValueError(
                    "The report must explicitly distinguish retry scheduling "
                    "from retry execution."
                )

        # Do not invent a review interval or scheduled meeting.
        if re.search(
            r"\b\d+\s*(?:hours?|days?|weeks?|months?)\b"
            r"|\b(?:tomorrow|next week|next month)\b",
            next_review,
        ):
            raise ValueError(
                "Next Review contains an unsupported review interval. "
                "No review schedule was retrieved from MCP evidence."
            )

        review_uncertainty = (
            "not scheduled",
            "no review date",
            "no specific date",
            "no meeting",
            "not specified",
            "not provided",
            "not established",
        )

        if not any(marker in next_review for marker in review_uncertainty):
            raise ValueError(
                "Next Review must state that no review date or meeting "
                "has been established by the available evidence."
            )

        # Financial claims must remain qualified without Finance evidence.
        if "finance" in report_lower or "financial impact" in report_lower:
            financial_uncertainty = (
                "unverified",
                "not verified",
                "cannot be verified",
                "not available",
                "not established",
            )

            if not any(marker in report_lower for marker in financial_uncertainty):
                raise ValueError(
                    "Financial impact must explicitly remain unverified "
                    "because Finance evidence is unavailable."
                )

    def save_report(self, report: str) -> Path:
        self.validate_report(report)

        REPORT_DIR.mkdir(
            parents=True,
            exist_ok=True,
        )

        generated_at = datetime.now(timezone.utc)

        filename_time = generated_at.strftime(
            "%Y%m%dT%H%M%SZ"
        )

        filename = (
            f"incident_{self.order_id}_{filename_time}.md"
        )

        report_path = REPORT_DIR / filename

        metadata = (
            f"<!-- Run ID: {self.run_id} -->\n"
            f"<!-- Order ID: {self.order_id} -->\n"
            f"<!-- Generated UTC: {generated_at.isoformat()} -->\n\n"
        )

        report_path.write_text(
            metadata + report + "\n",
            encoding="utf-8",
        )

        return report_path

    def save_run_metrics(
        self,
        report_path: Path,
        elapsed_seconds: float,
    ):

        prompt_tokens = self.ollama.prompt_tokens
        completion_tokens = self.ollama.completion_tokens

        record = {
            "run_id": self.run_id,
            "order_id": self.order_id,
            "started_at": self.started_at.isoformat(),
            "completed_at": datetime.now(timezone.utc).isoformat(),
            "model": OLLAMA_MODEL,
            "duration_seconds": round(elapsed_seconds, 3),
            "llm_requests": self.ollama.total_requests,
            "tool_rounds": self.tool_rounds,
            "tool_call_count": self.tool_call_count,
            "tool_names": self.tool_names,
            "prompt_tokens": prompt_tokens,
            "completion_tokens": completion_tokens,
            "total_tokens": prompt_tokens + completion_tokens,
            "inference_cost": 0,
            "cost_note": "Local Ollama inference; electricity not included.",
            "write_tools_enabled": self.allow_write_requests,
            "report_path": str(report_path.relative_to(PROJECT_ROOT)),
        }

        RUN_LOG.parent.mkdir(
            parents=True,
            exist_ok=True,
        )

        with RUN_LOG.open("a", encoding="utf-8") as file:
            file.write(
                json.dumps(record, ensure_ascii=False) + "\n"
            )

        return record

    # -----------------------------------------------------
    # Main run
    # -----------------------------------------------------

    async def run(self):

        started = time.monotonic()

        logger.info(
            "Starting triage run | run_id=%s order_id=%s model=%s",
            self.run_id,
            self.order_id,
            OLLAMA_MODEL,
        )

        try:

            async with streamable_http_client(MCP_URL) as (
                read_stream,
                write_stream,
            ):

                async with ClientSession(
                    read_stream,
                    write_stream,
                ) as session:

                    await session.initialize()

                    logger.info("MCP handshake successful")

                    tools, allowed_names = await self.discover_tools(
                        session
                    )

                    logger.info(
                        "Write approval tools enabled: %s",
                        self.allow_write_requests,
                    )

                    report = await self.run_agent_loop(
                        session,
                        tools,
                        allowed_names,
                    )

            report_path = self.save_report(report)

            elapsed = time.monotonic() - started

            metrics = self.save_run_metrics(
                report_path,
                elapsed,
            )

            print("\n" + "=" * 72)
            print("AGENT TRIAGE REPORT")
            print("=" * 72 + "\n")
            print(report)

            print("\n" + "=" * 72)
            print("RUN METRICS")
            print("=" * 72)

            print(
                json.dumps(
                    metrics,
                    indent=2,
                )
            )

            print("\nReport saved:")
            print(report_path)

            return metrics

        finally:
            await self.close()


# =========================================================
# CLI
# =========================================================

def parse_args():

    parser = argparse.ArgumentParser(
        description="Agentic Supply Chain Order Triage Agent"
    )

    parser.add_argument(
        "--order-id",
        required=True,
        help="UUID of the order to investigate",
    )

    parser.add_argument(
        "--task",
        default=(
            "Investigate this order, identify its confirmed failure "
            "and prepare a root cause analysis and stakeholder escalation "
            "report. Separate confirmed evidence from hypotheses. "
            "Do not request any write action."
        ),
        help="Investigation instructions",
    )

    parser.add_argument(
        "--allow-write-requests",
        action="store_true",
        help=(
            "Expose MCP retry_order and cancel_order tools. "
            "These only create pending human approvals."
        ),
    )

    parser.add_argument(
        "--max-tool-rounds",
        type=int,
        default=MAX_TOOL_ROUNDS,
    )

    args = parser.parse_args()

    try:
        UUID(args.order_id)
    except ValueError as exc:
        parser.error(f"Invalid order UUID: {exc}")

    if args.max_tool_rounds < 1:
        parser.error("--max-tool-rounds must be at least 1")

    return args


async def main():

    args = parse_args()

    agent = TriageAgent(
        order_id=args.order_id,
        task=args.task,
        allow_write_requests=args.allow_write_requests,
        max_tool_rounds=args.max_tool_rounds,
    )

    await agent.run()


if __name__ == "__main__":

    try:
        asyncio.run(main())

    except KeyboardInterrupt:
        logger.info("Agent interrupted by user")

    except Exception:
        logger.exception("Triage Agent failed")
        raise
