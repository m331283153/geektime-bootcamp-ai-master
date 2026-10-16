"""Regression tests for database routing and request cross-cutting behavior."""

from unittest.mock import AsyncMock, MagicMock, call, patch

import pytest

from pg_mcp import server
from pg_mcp.config.settings import (
    DatabaseConfig,
    ObservabilityConfig,
    OpenAIConfig,
    ResilienceConfig,
    SecurityConfig,
    Settings,
    ValidationConfig,
)
from pg_mcp.models.errors import LLMError, SecurityViolationError
from pg_mcp.models.query import QueryRequest
from pg_mcp.observability.tracing import get_request_id
from pg_mcp.resilience.circuit_breaker import CircuitState
from pg_mcp.resilience.rate_limiter import MultiRateLimiter
from pg_mcp.services.orchestrator import QueryOrchestrator
from pg_mcp.services.result_validator import ResultValidator


def make_orchestrator(
    *,
    rate_limiter: MultiRateLimiter | None = None,
    metrics: MagicMock | None = None,
    resilience: ResilienceConfig | None = None,
    include_executor_map: bool = True,
) -> tuple[QueryOrchestrator, AsyncMock, AsyncMock, AsyncMock]:
    generator = AsyncMock()
    generator.generate.return_value = "SELECT source FROM items"
    validator = MagicMock()
    cache = MagicMock()
    cache.get.return_value = MagicMock(tables={})
    first = AsyncMock()
    first.execute.return_value = ([{"source": "db1"}], 1)
    second = AsyncMock()
    second.execute.return_value = ([{"source": "db2"}], 1)
    orchestrator = QueryOrchestrator(
        sql_generator=generator,
        sql_validator=validator,
        sql_executor=first,
        sql_executors={"db1": first, "db2": second} if include_executor_map else None,
        result_validator=AsyncMock(),
        schema_cache=cache,
        pools={"db1": MagicMock(), "db2": MagicMock()},
        resilience_config=resilience or ResilienceConfig(),
        validation_config=ValidationConfig(enabled=False),
        metrics=metrics,
        rate_limiter=rate_limiter,
    )
    return orchestrator, generator, first, second


@pytest.mark.asyncio
async def test_request_uses_selected_database_executor_and_records_metrics() -> None:
    metrics = MagicMock()
    limiter = MultiRateLimiter(query_limit=1, llm_limit=1)
    orchestrator, generator, first, second = make_orchestrator(
        rate_limiter=limiter, metrics=metrics
    )
    trace_ids: list[str | None] = []

    async def generate(**_kwargs: object) -> str:
        trace_ids.append(get_request_id())
        return "SELECT source FROM items"

    generator.generate.side_effect = generate
    response = await orchestrator.execute_query(QueryRequest(question="source?", database="db2"))

    assert response.success
    assert response.data is not None and response.data.rows == [{"source": "db2"}]
    first.execute.assert_not_called()
    second.execute.assert_awaited_once_with("SELECT source FROM items")
    assert trace_ids[0] is not None
    assert get_request_id() is None
    metrics.increment_query_request.assert_called_once_with("success", "db2")
    metrics.observe_db_query_duration.assert_called_once()
    metrics.increment_llm_call.assert_called_once_with("generate_sql")
    assert limiter.query_limiter.get_stats()["total_requests"] == 1
    assert limiter.llm_limiter.get_stats()["total_requests"] == 1


@pytest.mark.asyncio
async def test_query_concurrency_timeout_returns_rate_limit_error() -> None:
    limiter = MultiRateLimiter(query_limit=1, llm_limit=1)
    orchestrator, _, _, second = make_orchestrator(
        rate_limiter=limiter,
        resilience=ResilienceConfig(acquire_timeout=0.01),
    )
    assert await limiter.query_limiter.acquire()
    try:
        response = await orchestrator.execute_query(
            QueryRequest(question="source?", database="db2")
        )
    finally:
        limiter.query_limiter.release()

    assert not response.success
    assert response.error is not None and response.error.code == "rate_limit_exceeded"
    second.execute.assert_not_called()


@pytest.mark.asyncio
async def test_validation_retries_use_configured_backoff() -> None:
    orchestrator, generator, _, _ = make_orchestrator(
        resilience=ResilienceConfig(max_retries=2, retry_delay=0.25, backoff_factor=2)
    )
    orchestrator.sql_validator.validate_or_raise.side_effect = [
        SecurityViolationError("first"),
        SecurityViolationError("second"),
        None,
    ]
    with patch("pg_mcp.resilience.retry.asyncio.sleep", new_callable=AsyncMock) as sleep:
        await orchestrator._generate_sql_with_retry("question", MagicMock(), "request-id")

    assert generator.generate.await_count == 3
    sleep.assert_has_awaits([call(0.25), call(0.5)])


@pytest.mark.asyncio
async def test_transient_llm_error_retries() -> None:
    orchestrator, generator, _, _ = make_orchestrator(
        resilience=ResilienceConfig(max_retries=1, retry_delay=0.1)
    )
    generator.generate.side_effect = [LLMError("temporary"), "SELECT 1"]
    with patch("pg_mcp.resilience.retry.asyncio.sleep", new_callable=AsyncMock) as sleep:
        sql, _, _ = await orchestrator._generate_sql_with_retry("question", MagicMock(), "id")

    assert sql == "SELECT 1"
    assert generator.generate.await_count == 2
    sleep.assert_awaited_once_with(0.1)


@pytest.mark.asyncio
async def test_open_circuit_stops_retries_within_same_request() -> None:
    orchestrator, generator, _, _ = make_orchestrator(
        resilience=ResilienceConfig(
            max_retries=3,
            retry_delay=0.1,
            circuit_breaker_threshold=1,
        )
    )
    generator.generate.side_effect = LLMError("model unavailable")

    with patch("pg_mcp.resilience.retry.asyncio.sleep", new_callable=AsyncMock) as sleep:
        response = await orchestrator.execute_query(
            QueryRequest(question="source?", database="db2")
        )

    assert not response.success
    assert generator.generate.await_count == 1
    assert orchestrator.circuit_breaker.state == CircuitState.OPEN
    sleep.assert_not_awaited()


@pytest.mark.asyncio
async def test_server_builds_one_executor_per_configured_database() -> None:
    settings = Settings(
        openai=OpenAIConfig(api_key="sk-test"),
        databases=[DatabaseConfig(name="db1"), DatabaseConfig(name="db2")],
        security=SecurityConfig(blocked_tables=["private_data"], blocked_columns=["password"]),
        validation=ValidationConfig(enabled=False),
        observability=ObservabilityConfig(metrics_enabled=False),
    )
    pools = {"db1": MagicMock(), "db2": MagicMock()}
    cache = MagicMock()
    cache.load = AsyncMock(return_value=MagicMock(tables={}))
    first, second = AsyncMock(), AsyncMock()
    first.execute.return_value = ([{"source": "db1"}], 1)
    second.execute.return_value = ([{"source": "db2"}], 1)

    with (
        patch.object(server, "Settings", return_value=settings),
        patch.object(server, "create_pools", new_callable=AsyncMock, return_value=pools) as create,
        patch.object(server, "close_pools", new_callable=AsyncMock),
        patch.object(server, "SchemaCache", return_value=cache),
        patch.object(server, "SQLGenerator") as generator_class,
        patch.object(server, "SQLExecutor", side_effect=[first, second]) as executor_class,
        patch.object(server, "ResultValidator"),
    ):
        generator_class.return_value.generate = AsyncMock(return_value="SELECT source FROM items")
        async with server.lifespan(server.mcp):
            create.assert_awaited_once_with(settings.databases)
            assert executor_class.call_count == 2
            assert server._orchestrator is not None
            assert server._orchestrator.sql_validator.blocked_tables == {"private_data"}
            response = await server._orchestrator.execute_query(
                QueryRequest(question="source?", database="db2")
            )
            assert response.success
            second.execute.assert_awaited_once()
            first.execute.assert_not_called()
    assert server._orchestrator is None


@pytest.mark.asyncio
async def test_server_enforces_configured_question_length() -> None:
    settings = Settings(
        openai=OpenAIConfig(api_key="sk-test"),
        validation=ValidationConfig(max_question_length=5),
    )
    orchestrator = MagicMock()
    with (
        patch.object(server, "_settings", settings),
        patch.object(server, "_orchestrator", orchestrator),
    ):
        response = await server.query(question="too long")

    assert response["success"] is False
    assert response["error"]["code"] == "QUESTION_TOO_LONG"
    orchestrator.execute_query.assert_not_called()


@pytest.mark.asyncio
async def test_multi_database_without_executor_map_fails_closed() -> None:
    orchestrator, _, _, _ = make_orchestrator(include_executor_map=False)
    response = await orchestrator.execute_query(QueryRequest(question="source?", database="db2"))
    assert not response.success
    assert response.error is not None and response.error.code == "database_error"


@pytest.mark.asyncio
async def test_min_confidence_score_affects_result_acceptance() -> None:
    validator = ResultValidator(
        OpenAIConfig(api_key="sk-test"),
        ValidationConfig(min_confidence_score=80, confidence_threshold=70),
    )
    completion = MagicMock()
    completion.choices = [MagicMock(message=MagicMock(content='{"confidence":75}'))]
    validator.client.chat.completions.create = AsyncMock(return_value=completion)
    result = await validator.validate(
        "count users", "SELECT COUNT(*) FROM users", [{"count": 2}], 1
    )
    assert result.confidence == 75
    assert result.is_acceptable is False
