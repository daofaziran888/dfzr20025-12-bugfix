# 矿产资源开采审批调度服务

接收矿区登记、开采方案与安全核查请求，分配可过期的审批租约并核对回执。

运行 `make setup` 安装依赖，`make run` 启动服务。OpenAPI 规范位于 `/openapi.json`，交互式接口文档位于 `/docs`。运行 `make test` 检查服务契约。

```sh
curl http://127.0.0.1:8000/api/health
curl -X POST http://127.0.0.1:8000/api/dispatch/jobs -H 'Content-Type: application/json' -d '{"reference":"RADIO-017","message":"发送排期"}'
curl -X POST http://127.0.0.1:8000/api/dispatch/claim -H 'Content-Type: application/json' -d '{"worker":"node-01"}'
curl http://127.0.0.1:8000/api/dispatch/jobs
curl http://127.0.0.1:8000/api/dispatch/pending
```

用领取响应中的 `id` 与 `token` 向 `POST /api/dispatch/jobs/{id}/ack` 发送完成回执。租约有效期为 60 秒。重复投递相同编号及内容会返回原记录，编号冲突或租约失效返回 HTTP 409。数据保存在 `backend/runtime/`。`POST /api/intake/{模块}` 按各模块的字段契约登记资料。

## 待领积压查询

- `GET /api/dispatch/jobs` 不带参数时保持最近投递视图：按提交顺序倒序返回最多 100 条。
- `GET /api/dispatch/pending`（别名 `/api/dispatch/backlog`，或 `/api/dispatch/jobs?scope=pending`）返回接收端此刻真正可以领取的完整积压，按最早提交在前、不设条数上限。已到期但旧的 `worker` 仍留在队列记录中的任务会以 `claim_status=已到期`、`previous_worker` 出现，并由 `holder` 区分当前实际持有者；此时 `can_request_receipt` 为 `false`，不能向旧 worker 索要回执。
- 两个视图都支持游标分页：把上一页的 `next_cursor`（或最后一条的 `cursor`）传回即可继续。游标固定本轮快照，分页期间新增的投递和已办回执不会让已核对任务在下一页重复出现；新投递留待下一轮。
- `POST /api/dispatch/verify`、`POST /api/dispatch/jobs/{id}/verify` 用本轮 `token`/`receipt` 复查任务：`仍能领` / `执行中` / `已办` / `不存在`，并写入核对台账。`POST /api/dispatch/{记录id}/actions` 的 `核对待领`、`核对签收` 动作可凭登记复核派发记录，并把实际处置写回记录（`实际处置`、`核对回执`、`复查人`）。

