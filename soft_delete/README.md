# `soft_delete` — 可撤回的软删除与恢复层（Tornado）

把“后台删除直接抹掉、刷新找不回”的物理删除，换成**带删除标记、可撤回、
持久化、幂等**的软删除层。核心存储 `soft_delete.store.ItemStore` 不依赖
数据库或第三方包，只用 Python 标准库 + 本地文件；HTTP 层基于仓库自带的
Tornado。

它针对题目里每一类事故给出确定性保证：

| 旧做法的问题 | 本模块的保证 |
| --- | --- |
| 删除即物理抹除，误删刷新后无法找回 | `delete` 只置 `deleted` 标记并保留完整记录；`restore` 一键撤回，`GET /api/trash` 列出可恢复项 |
| 两人同时删同一条，两个列表结论不一致 | 删除是“锁内重读最新快照 + 按 id 的状态 CAS”；跨进程 `flock` 串行化，重复删除收敛为同一个已删状态（第二次 `changed=false`） |
| 服务重启后刚删的记录又冒出来 | 状态经临时文件 + `fsync` + 原子 `os.replace` 落入 `state.json`，变更追加 `events.jsonl`；新进程/新实例打开同一目录结论完全一致 |
| 老系统的删除标记升级后读不出，历史删除复活 | `soft_delete.legacy` 识别多种旧标记（`deleted/<id>.del` 空文件/时间戳/JSON、记录内 `deleted/is_deleted/status` 字段、`deleted_ids.txt`、`deletions.json` 等），首次打开一次性迁移并写 `migration.json` 台账 |
| 列表接口和详情接口各查各的，结论打架 | 列表 `list_items()` 与详情 `get_item()` 走同一个存储、同一个 `deleted` 判定；已删 id 的详情与不存在的 id 一样返回 404 |
| 重复恢复把别的记录也放出来，或把刚恢复的又删掉 | 恢复只针对单个 id 做“已删→未删”的直接置位（不是布尔翻转）；重复调用是 no-op，`changed=false`，不写盘、不触碰其他记录 |
| 恢复后列表不刷新/不出现 | 恢复提交后同一存储立即可见；HTTP 恢复响应返回最新条目，随后 `GET /api/items` 立刻包含它，重启后依然在 |

## 存储布局

```text
<store>/
  state.json          # 权威当前快照：{format, seq, records:[...]}，原子替换
  events.jsonl        # 追加审计：created / deleted / restored / legacy_migrated
  migration.json      # 旧标记迁移台账（存在即不再重复导入）
  store.lock          # 跨进程 flock，串行化写事务
  items/<id>.json     # （仅老格式）旧系统的逐条记录
  deleted/<id>.del    # （仅老格式）旧系统删除标记：空文件/时间戳/JSON
  deleted_ids.txt     # （仅老格式）一行一个 id 的删除清单
```

读路径通过 `state.json` 的 `(设备, inode, mtime_ns, 大小)` 签名发现其他实例的
提交（原子替换一定会换 inode）；写事务在 `flock` 内重读最新快照后再改，
因此多进程、多实例不会丢更新。

## Python API

```python
from soft_delete import ItemStore

store = ItemStore("/var/lib/soft-delete")

item = store.create_item({"title": "周报", "body": "..."}, item_id="note-1")

store.delete_item("note-1")          # 软删除；重复调用返回 changed=False
store.list_items()                   # 只剩未删除记录
store.get_item("note-1")             # 抛 ItemNotFound（已删与不存在同等待遇）
store.list_trash()                   # 可撤回的记录（含 deleted_at/deleted_by）

result = store.restore_item("note-1")  # changed=True；再调一次 changed=False
store.get_item("note-1")             # 恢复后立刻可读

# 重启 / 换实例：对同一目录再构造一个 ItemStore 即可，结论一致
store2 = ItemStore("/var/lib/soft-delete")
```

## HTTP 接口（Tornado）

启动服务：

```bash
python -m soft_delete serve --store /tmp/sd-demo --host 127.0.0.1 --port 8123 --seed-demo
```

`--seed-demo` 在全新目录里先写入一套**老系统布局**（含两条历史删除标记），
首次启动自动迁移，随后播种新格式演示数据。

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| `GET` | `/healthz` | 健康检查与 `active/deleted/total` 计数，含 `migrated_legacy` |
| `GET` | `/api/state` | 存储状态与迁移台账 |
| `GET` | `/api/items` | 活动列表（已删不出现） |
| `POST` | `/api/items` | 创建，body 为任意 JSON 字段，可选 `"id"` |
| `GET` | `/api/items/<id>` | 活动详情；已删/不存在均为 `404 {"error":"not_found"}` |
| `DELETE` | `/api/items/<id>` | 软删除，幂等；返回 `changed` 与删除后视图 |
| `POST` | `/api/items/<id>/restore` | 恢复单条，幂等；返回 `restored` 是否发生状态变化 |
| `POST` | `/api/restore` | 别名，body `{"id": "<id>"}` |
| `GET` | `/api/trash` | 回收站列表（撤回入口） |

操作人可通过 `X-Operator` 头或 body 的 `"by"` 记录到 `deleted_by`。

## 命令行

```bash
python -m soft_delete state   --store /tmp/sd-demo
python -m soft_delete list    --store /tmp/sd-demo
python -m soft_delete trash   --store /tmp/sd-demo
python -m soft_delete create  --store /tmp/sd-demo --id note-x --data '{"title":"x"}'
python -m soft_delete delete  --store /tmp/sd-demo note-x
python -m soft_delete restore --store /tmp/sd-demo note-x
```

`--store` 缺省取 `$SOFT_DELETE_STORE`、`$SD_STORE` 或 `./.soft-delete-store`。

## 测试（删除那组：列表、恢复、重启、旧标记、幂等、并发）

测试文件：`tornado/test/soft_delete_test.py`，全部为 `unittest` 用例，
同时可被 pytest 收集；HTTP 用例走真实 Tornado `AsyncHTTPTestCase`，
重启用例以子进程启动 `python -m soft_delete serve` 做端到端验证。

```bash
# 只跑删除这一组（推荐）
python -m pytest tornado/test/soft_delete_test.py -q

# 或用 unittest / Tornado 自带运行器
python -m unittest tornado.test.soft_delete_test -v
python -m tornado.test.runtests tornado.test.soft_delete_test
```

覆盖点：

- 删除后列表与详情都不可见、记录仍保留在回收站、可以恢复；
- 恢复后立即回到列表和详情；重复恢复幂等（`changed=False`）、不翻转、不波及其他 id；
- 并发/重复删除收敛为同一已删状态，事件日志只有一次状态转移；
- 两个 `ItemStore` 实例（同目录）读结论一致；
- 子进程服务删除/恢复后 kill 重启，状态与首次启动完全一致；
- 五种旧标记格式迁移、迁移只执行一次、旧标记记录恢复后重启不再复活；
- `state.json` 损坏时可由 `events.jsonl` 重放恢复。
