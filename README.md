# 流转 · 投递中心

接收投递请求，分配可过期的执行租约并核对完成回执。

运行 `make setup` 安装依赖，`make run` 启动服务。OpenAPI 规范位于 `/openapi.json`，交互式接口文档位于 `/docs`。运行 `make test` 检查服务契约。

```sh
curl http://127.0.0.1:8000/api/health
curl -X POST http://127.0.0.1:8000/api/dispatch/jobs -H 'Content-Type: application/json' -d '{"reference":"RADIO-017","message":"发送排期"}'
curl -X POST http://127.0.0.1:8000/api/dispatch/claim -H 'Content-Type: application/json' -d '{"worker":"node-01"}'
curl http://127.0.0.1:8000/api/dispatch/jobs
```

用领取响应中的 `id` 与 `token` 向 `POST /api/dispatch/jobs/{id}/ack` 发送完成回执。租约有效期为 60 秒。重复投递相同编号及内容会返回原记录，编号冲突或租约失效返回 HTTP 409。数据保存在 `backend/runtime/`。`POST /api/intake/{模块}` 按各模块的字段契约登记资料。

## 分段重放

重放申请支持一次提交多段区间（`分段` 数组，每段含 `起始序号/截止序号`），也兼容单一起止序号。值班岗调用 `POST /api/replay/{id}/actions`，动作为 `核准重放`，并在请求体携带 `值班岗位`：

```sh
curl -X POST http://127.0.0.1:8000/api/intake/replay -H 'Content-Type: application/json' -d '{
  "重放原因": "批量补投",
  "分段": [{"起始序号": 101, "截止序号": 104}, {"起始序号": 103, "截止序号": 107}]
}'
curl -X POST http://127.0.0.1:8000/api/replay/1/actions -H 'Content-Type: application/json' \
  -d '{"action": "核准重放", "值班岗位": "值班一岗"}'
```

核准按区间逐段签发「分段重放回执」（`replay_receipt` 模块，`GET /api/replay_receipt` 查询），每个序号逐项给出结论与说明：

- **已签发**：重放投递实际入队，回执回写投递队列的真实主键（实际队列编号），重放引用按序号固定为 `REPLAY-S{序号}`。
- **重叠已重放**：交叠序号已由另一岗位/回执签发，本岗不重复入队，回执记录执行者、执行回执编号与同一队列编号，供两岗核对等待或补批。
- **办理中**：原投递仍在执行（租约未到期），只追加租约证据，不假报重放成功，待原投递签收后可续办。
- **不可办理**：原投递尚未签收（无完成回执），暂不可重放。
- **空段**：该序号不存在原投递，不创建重放投递。
- **中断**：入队接口中断时该序号未入队，已完成的段先落盘，申请保持「待确认」；对同一申请重试即可续办，已发序号不会重复入队。

重放受理把实际队列编号回写到两份交叠申请的 `办理明细` 与各自回执；任一序号在全局只会被签发一次（投递队列唯一约束 + 核准锁双重保证）。
