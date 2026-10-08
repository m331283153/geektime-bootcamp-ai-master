"""Provider selection and OpenAI-compatible Zhipu API integration tests."""

from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from pydantic import ValidationError

from pg_mcp import server
from pg_mcp.config.settings import (
    DatabaseConfig,
    ObservabilityConfig,
    Settings,
    ValidationConfig,
    ZhipuConfig,
)
from pg_mcp.services.result_validator import ResultValidator
from pg_mcp.services.sql_generator import SQLGenerator


def test_zhipu_settings_do_not_require_openai_key(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("OPENAI_API_KEY", raising=False)
    monkeypatch.setenv("LLM_PROVIDER", "zhipu")
    monkeypatch.setenv("ZHIPU_API_KEY", "zhipu-test-key")
    monkeypatch.setenv("ZHIPU_MODEL", "glm-4.5")

    settings = Settings(_env_file=None)

    assert settings.openai is None
    assert isinstance(settings.llm_config, ZhipuConfig)
    assert settings.llm_config.api_key.get_secret_value() == "zhipu-test-key"
    assert settings.llm_config.model == "glm-4.5"


def test_zhipu_config_rejects_missing_key_and_invalid_endpoint() -> None:
    with pytest.raises(ValidationError, match="Zhipu API key must not be empty"):
        ZhipuConfig(api_key="")
    with pytest.raises(ValidationError, match="must use HTTPS"):
        ZhipuConfig(api_key="zhipu-test", base_url="http://example.com/api/paas/v4/")
    with pytest.raises(ValidationError, match="must use HTTPS"):
        ZhipuConfig(api_key="zhipu-test", base_url="http://10.11.203.232:3030/v1")
    with pytest.raises(ValidationError, match="must use HTTPS"):
        ZhipuConfig(
            api_key="zhipu-test",
            base_url="http://example.com/v1",
            allow_insecure_http=True,
        )
    with pytest.raises(ValidationError):
        ZhipuConfig(api_key="zhipu-test", temperature=0.0)


def test_zhipu_config_allows_explicit_private_http_relay(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("LLM_PROVIDER", "zhipu")
    monkeypatch.setenv("ZHIPU_API_KEY", "relay-test-key")
    monkeypatch.setenv("ZHIPU_BASE_URL", "http://10.11.203.232:3030/v1")
    monkeypatch.setenv("ZHIPU_ALLOW_INSECURE_HTTP", "true")

    config = Settings(_env_file=None).llm_config

    assert isinstance(config, ZhipuConfig)
    assert config.base_url == "http://10.11.203.232:3030/v1"
    assert str(SQLGenerator(config).client.base_url).rstrip("/") == config.base_url
    validator = ResultValidator(config, ValidationConfig())
    assert str(validator.client.base_url).rstrip("/") == config.base_url


@pytest.mark.asyncio
async def test_generator_uses_zhipu_endpoint_model_and_temperature() -> None:
    config = ZhipuConfig(api_key="zhipu-test-key", model="glm-4.5")
    generator = SQLGenerator(config)
    assert str(generator.client.base_url).rstrip("/") == config.base_url.rstrip("/")

    completion = MagicMock()
    completion.choices = [MagicMock(message=MagicMock(content="SELECT 1;"))]
    generator.client.chat.completions.create = AsyncMock(return_value=completion)
    schema = MagicMock()
    schema.to_prompt_context.return_value = "public.items(id integer)"

    sql = await generator.generate("count items", schema)

    assert sql == "SELECT 1;"
    call_kwargs = generator.client.chat.completions.create.call_args.kwargs
    assert call_kwargs["model"] == "glm-4.5"
    assert call_kwargs["temperature"] == 0.1


@pytest.mark.asyncio
async def test_result_validator_uses_zhipu_json_mode_and_temperature() -> None:
    config = ZhipuConfig(api_key="zhipu-test-key")
    validator = ResultValidator(config, ValidationConfig())
    assert str(validator.client.base_url).rstrip("/") == config.base_url.rstrip("/")

    completion = MagicMock()
    completion.choices = [MagicMock(message=MagicMock(content='{"confidence":95}'))]
    validator.client.chat.completions.create = AsyncMock(return_value=completion)

    result = await validator.validate(
        "count items", "SELECT COUNT(*) FROM items", [{"count": 2}], 1
    )

    assert result.is_acceptable
    call_kwargs = validator.client.chat.completions.create.call_args.kwargs
    assert call_kwargs["model"] == "glm-4.5"
    assert call_kwargs["temperature"] == 0.1
    assert call_kwargs["response_format"] == {"type": "json_object"}


@pytest.mark.asyncio
async def test_server_wires_selected_zhipu_config_to_both_services() -> None:
    zhipu = ZhipuConfig(api_key="zhipu-test-key")
    settings = Settings(
        llm_provider="zhipu",
        zhipu=zhipu,
        databases=[DatabaseConfig(name="test")],
        observability=ObservabilityConfig(metrics_enabled=False),
    )
    cache = MagicMock()
    cache.load = AsyncMock(return_value=MagicMock(tables={}))
    with (
        patch.object(server, "Settings", return_value=settings),
        patch.object(
            server, "create_pools", new_callable=AsyncMock, return_value={"test": MagicMock()}
        ),
        patch.object(server, "close_pools", new_callable=AsyncMock),
        patch.object(server, "SchemaCache", return_value=cache),
        patch.object(server, "SQLGenerator") as generator_class,
        patch.object(server, "ResultValidator") as validator_class,
    ):
        async with server.lifespan(server.mcp):
            generator_class.assert_called_once_with(zhipu)
            validator_class.assert_called_once_with(
                llm_config=zhipu,
                validation_config=settings.validation,
            )
