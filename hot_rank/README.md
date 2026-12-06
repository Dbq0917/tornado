# hot_rank — 多机合并的热门链接榜

前台改版后的热门榜重建模块。每台机器先在自己的分片里计数，再由带文件锁的合并
事务把所有机器分片、当日批次和旧版行式文件折进**一份**原子替换的缓存
`cache.json`；重启后从磁盘接着原来的合计继续；排行口只吐前十，并列条目每次
展示互换前后；坏一份来源只跳过它自己，其余链接照常有名次。

核心只依赖 Python 标准库；HTTP 层基于仓库自带的 Tornado。

## 缓存目录布局

```
<dir>/
  cache.json            # 唯一的合并结果缓存（每次合并末尾一次 os.replace 落盘）
  cache.lock            # 合并读-改-写事务的跨进程 fcntl 锁
  intake.jsonl          # 批次到达序列（seq 即先来后到顺序）
  intake.lock           # 批次登记锁
  batches/<batch>.json  # 按 batch_id 持久化的当日变动批次
  nodes/<node>.json     # 每台机器的累计计数分片（甲机十回、乙机三回……）
  nodes/<node>.lock     # 单机器分片的读写锁
  quarantine/           # 无法解码的主缓存被隔离到这里
  legacy/               # 旧行式榜单文件（示例）
```

## 跑排行测试组

在仓库根目录（本文件的上两级）执行，两种方式都可以：

```sh
python3 -m unittest tornado.test.hot_rank_test -v
python3 -m tornado.test.runtests tornado.test.hot_rank_test
```

测试组共 40 个用例，覆盖旧格式解析、多机合并、跨进程并发不重算、重启续算、
坏分片/坏批次/坏主缓存隔离、前十截断、并列互换、批次 FIFO 与去重、事件 ID
重投去重、HTTP 接口、CLI 以及真实子进程服务重启。

## 命令行

```sh
# 生成甲机 10 / 乙机 3 的演示目录（含坏分片、旧行式文件和并列对）
python3 -m hot_rank --dir /tmp/hr-demo demo

# 每台机器各自计数（写本机分片，重启不丢）
python3 -m hot_rank --dir /tmp/hr-demo record --link https://hot.example.com/a --count 10 --node machine-jia
python3 -m hot_rank --dir /tmp/hr-demo record --link https://hot.example.com/a --count 3  --node machine-yi

# 把所有分片和待合并批次收进一份缓存（可重复执行，幂等）
python3 -m hot_rank --dir /tmp/hr-demo merge

# 从排行口看前十（--json 输出结构化结果）
python3 -m hot_rank --dir /tmp/hr-demo rank
python3 -m hot_rank --dir /tmp/hr-demo rank --json

# 导入早年的行式榜单（每行“链接 + 后缀数字”）
python3 -m hot_rank --dir /tmp/hr-demo import-legacy --file old_rank.txt --source-id old-system

# 登记并合并一天的变动批次（同 batch_id 重投只算一次）
python3 -m hot_rank --dir /tmp/hr-demo submit-batch --file day-batch.json --merge

# 起 Tornado 排行服务（启动时自动合并一次）
python3 -m hot_rank --dir /tmp/hr-demo serve --host 127.0.0.1 --port 8899
```

## HTTP 接口

启动服务后：

- `GET /rank`（别名 `/api/rank`）：排行口，固定最多前十；连续两次请求会让
  并列条目互换前后。`?limit=n` 可缩小条数，超过 10 仍按 10 截断，非法值返回
  400。
- `GET /`：服务端渲染的中文榜单页（内置 5 秒轮询 `/rank`）。
- `GET /healthz`：健康检查与存储统计。
- `POST /track`（别名 `/report`）：上报一次/一批访问。
  - 不带 `node`：直接进合并缓存，如 `{"link": "https://x/a", "count": 3}`；
  - 带 `node`：落入该机器的持久分片，例如
    `{"link": "https://x/a", "count": 10, "node": "machine-jia"}`，之后
    `POST /merge` 才折进榜单；
  - 支持 `{"items": [{"link": "...", "count": 1}, {"url": "...", "n": 2}]}`。
- `POST /batch`：登记当日变动批次，请求体即 `Batch`：
  `{"batch_id": "day-2026-12-07", "day": "2026-12-07",
   "items": [{"link": "https://x/a", "delta": 2, "event_id": "evt-1"}]}`；
  外层也可传 `{"batches": [...]}`；带 `"merge": true` 或 `?merge=1` 会在登记
  后立即合并。相同 `batch_id` 重投返回 `duplicate: true`。
- `POST /merge`：执行一次加锁合并，返回 `MergeReport`。
- `POST /import-legacy`：导入旧行式文本。`Content-Type: text/plain` 时 body
  直接是行式文本；`application/json` 时取 `{"text": "...", "source_id": "..."}`。

`/rank` 返回示例：

```json
{
  "ok": true,
  "limit": 10,
  "count": 10,
  "generated_at": "2026-12-07T05:40:00Z",
  "ranks": [
    {"rank": 1, "link": "https://legacy.example.com/classic-1", "count": 20,
     "seq": 12, "sources": {"legacy:old_rank": 20}}
  ]
}
```

## 旧行式格式

每行一个链接、末尾带一个非负整数，兼容：

- 空白/制表符分隔：`https://a.example/x 10`、`https://a.example/y\t3`
- 逗号/分号/竖线：`https://a.example/z,12`、`https://a.example/p;7`
- 括号后缀：`https://a.example/r (14)`
- `#数字` 片段后缀：`https://a.example/s#21`
- 紧贴的数字后缀：`https://a.example/t22`（端口 `:8080` 不会误判）

支持 UTF-8 BOM、GB18030、UTF-16 解码；`#`、`//` 开头为注释；无法解析的行
记入 `errors`（含行号与原因），不影响其余行合并；重复行的数字累加。

## 关键语义

- **一次落缓存**：每次合并在 `cache.lock` 的跨进程排他锁内完成读-改-写，
  最后只做一次临时文件 + `os.replace` 的原子发布。
- **增量合并**：累计分片按“本次总量 − 上次已合并基线”只并入变动差值，重复
  合并或多个进程同时合并都不会重算。
- **先来后到**：批次按 `intake.jsonl` 的到达序号 `seq` 排序应用，载荷里的
  `day`/`order_hint` 不参与顺序；链接首次出现的 `seq` 决定并列时的初始次序。
- **去重**：`batch_id` 幂等；同一批次内同链接的变动按链接聚合；带
  `event_id` 的重投事件通过缓存中的 `seen_events` 台账只算一次（先到先得）。
- **并列轮换**：`HotRankStore.rankings()` 每次调用翻转并列组的排序方向
  （首次按首现 `seq` 正序，其后反序），仅影响展示，不写缓存；每个服务进程
  各自维护该展示奇偶位。
- **故障隔离**：单个坏分片、坏批次、坏外部文件或坏行只进入 `MergeReport.skipped`
  （坏批次同时记入 `dead_batches`）；主缓存损坏会移入 `quarantine/` 并可从
  持久分片与批次重建。
