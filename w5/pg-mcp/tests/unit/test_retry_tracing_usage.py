"""Regression tests for retry behavior, tracing, and model token accounting."""

import asyncio
import logging
from unittest.mock import AsyncMock, MagicMock, call, patch

import pytest

from pg_mcp.config.settings import (
    OpenAIConfig,
    ResilienceConfig,
    SecurityConfig,
    ValidationConfig,
)
from pg_mcp.models.query import QueryRequest
from pg_mcp.observability.tracing import (
    get_llm_usage,
    get_request_id,
    record_llm_usage,
    request_context,
    trace_async,
)
from pg_mcp.resilience.retry import RetryPolicy, retry_async
from pg_mcp.services.orchestrator import QueryOrchestrator
from pg_mcp.services.result_validator import ResultValidator
from pg_mcp.services.sql_generator import SQLGenerator
from pg_mcp.services.sql_validator import SQLValidator


@pytest.mark.asyncio
async def test_retry_module_uses_backoff_and_preserves_last_error() -> None:
    attempts: list[int] = []

    async def operation(attempt: int) -> str:
        attempts.append(attempt)
        raise ValueError("temporary")

    with (
        patch("pg_mcp.resilience.retry.asyncio.sleep", new_callable=AsyncMock) as sleep,
        pytest.raises(ValueError, match="temporary"),
    ):
        await retry_async(
            operation,
            policy=RetryPolicy(max_retries=2, retry_delay=0.25, backoff_factor=2),
            should_retry=lambda error: isinstance(error, ValueError),
        )

    assert attempts == [0, 1, 2]
    sleep.assert_has_awaits([call(0.25), call(0.5)])


@pytest.mark.asyncio
async def test_trace_spans_keep_concurrent_request_ids_separate(
    caplog: pytest.LogCaptureFixture,
) -> None:
    original_factory = logging.getLogRecordFactory()

    @trace_async("sample_operation")
    async def operation() -> None:
        await asyncio.sleep(0)
        assert get_request_id() is not None

    async def run(request_id: str) -> None:
        async with request_context(request_id):
            await operation()

    with caplog.at_level(logging.DEBUG, logger="pg_mcp.trace"):
        await asyncio.gather(run("request-a"), run("request-b"))

    spans = [
        record
        for record in caplog.records
        if record.name == "pg_mcp.trace" and record.getMessage() == "Trace completed"
    ]
    assert {record.request_id for record in spans} == {"request-a", "request-b"}
    assert {record.operation for record in spans} == {"sample_operation"}
    assert logging.getLogRecordFactory() is original_factory
    assert get_request_id() is None


def make_completion(content: str, tokens: int) -> MagicMock:
    return MagicMock(
        choices=[MagicMock(message=MagicMock(content=content))],
        usage=MagicMock(total_tokens=tokens),
    )


@pytest.mark.asyncio
async def test_query_reports_generation_and_result_validation_tokens(
    caplog: pytest.LogCaptureFixture,
) -> None:
    llm_config = OpenAIConfig(api_key="sk-test")
    generator = SQLGenerator(llm_config)
    generator.client.chat.completions.create = AsyncMock(
        return_value=make_completion("SELECT COUNT(*) FROM items;", 12)
    )
    validator = ResultValidator(llm_config, ValidationConfig())
    validator.client.chat.completions.create = AsyncMock(
        return_value=make_completion('{"confidence":95,"explanation":"matches"}', 7)
    )
    schema = MagicMock(tables={})
    schema.to_prompt_context.return_value = "public.items(id integer)"
    cache = MagicMock()
    cache.get.return_value = schema
    executor = AsyncMock()
    executor.execute.return_value = ([{"count": 2}], 1)
    metrics = MagicMock()
    orchestrator = QueryOrchestrator(
        sql_generator=generator,
        sql_validator=SQLValidator(SecurityConfig()),
        sql_executor=executor,
        result_validator=validator,
        schema_cache=cache,
        pools={"test": MagicMock()},
        resilience_config=ResilienceConfig(max_retries=0),
        validation_config=ValidationConfig(),
        metrics=metrics,
    )

    with caplog.at_level(logging.DEBUG, logger="pg_mcp.trace"):
        response = await orchestrator.execute_query(
            QueryRequest(question="Count items", database="test")
        )

    assert response.success
    assert response.tokens_used == 19
    assert response.to_dict()["tokens_used"] == 19
    metrics.increment_llm_tokens.assert_has_calls(
        [call("generate_sql", 12), call("validate_result", 7)], any_order=True
    )
    completed = {
        record.operation: record.request_id
        for record in caplog.records
        if record.name == "pg_mcp.trace" and record.getMessage() == "Trace completed"
    }
    assert {"generate_sql", "validate_sql", "validate_result"} <= completed.keys()
    assert len(set(completed.values())) == 1
    assert get_llm_usage() == {}


@pytest.mark.asyncio
async def test_token_usage_accumulates_across_retries() -> None:
    generator = SQLGenerator(OpenAIConfig(api_key="sk-test"))
    generator.client.chat.completions.create = AsyncMock(
        side_effect=[
            make_completion("DELETE FROM items;", 4),
            make_completion("SELECT COUNT(*) FROM items;", 6),
        ]
    )
    schema = MagicMock(tables={})
    schema.to_prompt_context.return_value = "public.items(id integer)"
    cache = MagicMock()
    cache.get.return_value = schema
    executor = AsyncMock()
    executor.execute.return_value = ([{"count": 2}], 1)
    metrics = MagicMock()
    orchestrator = QueryOrchestrator(
        sql_generator=generator,
        sql_validator=SQLValidator(SecurityConfig()),
        sql_executor=executor,
        result_validator=AsyncMock(),
        schema_cache=cache,
        pools={"test": MagicMock()},
        resilience_config=ResilienceConfig(max_retries=1, retry_delay=0.1),
        validation_config=ValidationConfig(enabled=False),
        metrics=metrics,
    )

    response = await orchestrator.execute_query(
        QueryRequest(question="Count items", database="test")
    )

    assert response.success
    assert response.tokens_used == 10
    metrics.increment_llm_tokens.assert_called_once_with("generate_sql", 10)
    assert generator.client.chat.completions.create.await_count == 2


@pytest.mark.asyncio
async def test_usage_falls_back_to_prompt_and_completion_counts() -> None:
    completion = MagicMock(usage=MagicMock(total_tokens=None, prompt_tokens=5, completion_tokens=3))
    async with request_context():
        assert record_llm_usage("generate_sql", completion) == 8
        assert get_llm_usage() == {"generate_sql": 8}


@pytest.mark.asyncio
async def test_failed_query_retains_tokens_from_model_response() -> None:
    generator = SQLGenerator(OpenAIConfig(api_key="sk-test"))
    generator.client.chat.completions.create = AsyncMock(
        return_value=make_completion("DELETE FROM items;", 4)
    )
    schema = MagicMock(tables={})
    schema.to_prompt_context.return_value = "public.items(id integer)"
    cache = MagicMock()
    cache.get.return_value = schema
    metrics = MagicMock()
    orchestrator = QueryOrchestrator(
        sql_generator=generator,
        sql_validator=SQLValidator(SecurityConfig()),
        sql_executor=AsyncMock(),
        result_validator=AsyncMock(),
        schema_cache=cache,
        pools={"test": MagicMock()},
        resilience_config=ResilienceConfig(max_retries=0),
        validation_config=ValidationConfig(enabled=False),
        metrics=metrics,
    )

    response = await orchestrator.execute_query(
        QueryRequest(question="Count items", database="test")
    )

    assert not response.success
    assert response.tokens_used == 4
    metrics.increment_llm_tokens.assert_called_once_with("generate_sql", 4)
