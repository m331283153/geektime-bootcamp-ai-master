# CSV 数据导出功能设计

## 背景

`db_query` 是一个数据库查询工具，用户可以通过它执行 SQL 并查看查询结果。
在本次改造前，agent 可以调用查询接口拿到 JSON 格式的查询结果，但缺少一个
专门把查询数据导出成文件的能力。

新增的数据导出功能面向下面的 agent 使用流程：

1. agent 先执行 SQL 查询，并把查询结果展示给用户。
2. agent 询问用户是否需要导出数据。
3. 如果用户确认需要导出，agent 使用同一段 SQL 调用 CSV 导出接口。
4. 后端重新执行该 SQL，并返回一个可下载的 CSV 文件。

## 方案选择

本功能采用无状态导出接口：

```http
POST /api/v1/dbs/{databaseName}/query/export
Content-Type: application/json

{
  "sql": "SELECT * FROM users LIMIT 100"
}
```

没有选择缓存上一次查询结果，也没有选择让 agent 把 rows 再传回后端。主要原因是：

- 不需要新增查询结果缓存、结果 ID 或额外的数据模型。
- 导出接口可以复用现有数据库连接、SQL 校验、数据库适配器、行数限制和查询历史逻辑。
- agent 只需要保留刚才执行过的 SQL，调用方式简单。
- CSV 在服务端统一生成，可以保证转义规则和下载响应头一致。

## 后端流程

导出接口实现在 `backend/app/api/v1/queries.py` 中。

1. 根据 `{databaseName}` 查询数据库连接配置。
2. 如果数据库连接不存在，返回 `404`。
3. 通过 `execute_query_with_service` 执行传入 SQL。
4. 由现有查询服务继续负责 SELECT-only 校验和默认行数限制。
5. 使用 Python 标准库 `csv` 将 `QueryResult` 转换为 CSV 文本。
6. 返回 `text/csv` 响应，并设置 `Content-Disposition: attachment`。

导出的文件名格式如下：

```text
{databaseName}-query-{UTC_TIMESTAMP}.csv
```

示例：

```text
todo-query-20260804T120000Z.csv
```

## CSV 格式

CSV 的列顺序来自 `QueryResult.columns`，也就是数据库适配器返回的查询结果列定义。
每一行数据按照该列顺序写入。

实现上使用 `csv.DictWriter`，因此包含逗号、引号等特殊字符的值会按照 CSV 规则
自动转义。行数据中多余的字段会被忽略，缺失字段会写成空单元格。

## 错误处理

导出接口尽量与普通查询接口保持一致：

- 数据库连接不存在：返回 `404`。
- SQL 不合法或不安全，例如非 SELECT 语句：返回 `400`。
- 数据库执行失败或 CSV 导出失败：返回 `500`。

接口只有在导出成功时返回 CSV 内容；失败时仍然返回 JSON 格式的错误响应。

## Agent 使用建议

agent 不应该在每次查询后自动导出数据。推荐流程是：

1. 先调用 `POST /api/v1/dbs/{databaseName}/query` 执行普通查询。
2. 将查询结果展示或总结给用户。
3. 询问用户是否需要导出数据。
4. 如果用户明确表示需要导出，再调用
   `POST /api/v1/dbs/{databaseName}/query/export`，并传入同一段 SQL。

这样可以确保导出行为基于用户明确意图，避免不必要地生成文件。

## 验证

该功能已补充后端查询 API 测试，覆盖以下场景：

- CSV 导出成功。
- 返回 `text/csv` 内容类型。
- 返回下载响应头 `Content-Disposition`。
- 正确处理逗号和引号等 CSV 转义场景。
- 数据库不存在时返回错误。
- SQL 校验失败时返回错误。

验证命令：

```bash
OPENAI_API_KEY=test DB_QUERY_DATA_DIR=/private/tmp/db-query-test .venv/bin/python -m pytest tests/unit/test_api_queries.py -q
```

验证结果：

```text
23 passed, 6 warnings
```
