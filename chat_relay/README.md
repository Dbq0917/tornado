# `chat_relay` — 客服对话链的可靠续传层（Tornado + 标准库）

客服对话窗在地下车库动不动断链：信号歇两秒，对面发来六条，恢复后一条
也补不上；链路重建就换一个新的连接号，和旧会话对不上；同一张工单开
两个窗口，一个往下接、一个卡在断开那一刻；服务重启后接收位置全丢，
只能从头来；早年按行存的“序号+内容”新程序读成乱码，缺的消息类型空在
那里；一次写一半跳闸，半截记录把后面的全堵住。

`chat_relay` 把这条链子修成一组确定性保证。核心只依赖 Python 标准库 +
本地文件；HTTP/WebSocket 层基于仓库自带的 Tornado。

| 故事里的毛病 | 本模块的保证 |
| --- | --- |
| 断网两秒发来六条，重连后一条没补 | 每个工单一条 gapless 序号日志；重连按稳定订阅者的持久游标 `connect()`，`backlog` 精确返回 `seq > cursor` 的漏发区间（测试里就是 4..9 六条） |
| 链路一重建就换新连接号，旧的对不上号 | 连接号 `link_id` 是一次性传输身份，每次 `connect`/WS 都新造；关联身份是 `(ticket_id, subscriber_id)`，与连接号无关 |
| 同一张工单开两边，一边接得上一边卡住 | 每个 `(工单, 窗口)` 独立游标；两个 `Subscription` 各拉各的区间，历史同一份日志，最终收敛到同一有序序列 |
| 重样消息出现多次（重发/重叠补拉） | 发布带稳定 `message_id` 即幂等（重复返回原消息、不占新序号）；`OrderedInbox`/`dedupe_messages` 按 `id` 和 `seq` 去重，重样只渲染一次 |
| 先后顺序乱、后来的插队 | 序号在全局事务锁（线程锁 + 跨进程 `flock`）内分配，严格先到先得；订阅与收件箱只按 `seq` 升序放行连续前缀 |
| 服务重启后位置全没，只能打头来 | 日志逐条 `flush+fsync`；游标写 `cursors.json`（临时文件 + fsync + 原子 `os.replace`）；同目录新建 `ChatRelay` 即从原处继续 |
| 早年按行存序号和内容，读出来是乱的 | `legacy` 自动识别 UTF-8/带 BOM/UTF-16/GB18030(GBK)；支持 `Tab`、`\|`、`：:`、`[12]`、`seq=1`、JSON 行等旧形状 |
| 没有的“类型”空在那里 | 旧行只有序号+内容时，`type` 缺省归一为 `"text"`、`sender` 缺省 `"unknown"`；空字符串同样落默认 |
| 写一半跳闸，半截把后面全堵住 | 日志逐行 JSON + CRC32；坏行/校验和错/半截尾行只被报告并跳过；中间坏行不影响后续记录；半截尾行被精确截断后可继续追加 |

## 存储布局

```text
<store>/
  relay.lock                 # 跨进程 flock，串行化所有写事务
  cursors.json               # 原子替换的投递游标：ticket -> sub -> {seq, updated_at, link_id}
  legacy_migrations.json     # 旧文件迁移台账（路径+大小+mtime+sha1 签名）
  tickets/
    <percent-encoded-ticket>.log   # 每工单一个 JSONL 追加日志，每行一个带 crc 的信封
  legacy/                   # 演示播种的旧系统文件（GBK 等）
```

日志信封示例：

```json
{"v":1,"seq":4,"id":"outage-4","ticket":"WO-2026-001","content":"…","sender":"customer",
 "type":"text","ts":1765000004.0,"origin":"new","crc":1234567890}
```

## Python API

```python
from chat_relay import ChatRelay, OrderedInbox, import_legacy_file

relay = ChatRelay("/var/lib/chat-relay")          # 重启后对同一目录再构造一次即可

# 对面发消息；message_id 是生产者幂等键，重复发送返回 duplicate=True
result = relay.publish("WO-2026-001", "发票抬头开错了",
                       message_id="msg-1001", sender="customer", type="text")

# 客服窗口（稳定身份 win-desk-1）连接/重连：自动补拉游标之后的全部漏消息
sub = relay.connect("WO-2026-001", "win-desk-1", link_id="link-new-xxxx")
for message in sub.backlog:                       # 断线期间的六条就在这里
    render(message)
sub.ack(sub.position)                              # 持久化“接到的位置”

# 窗口侧再兜底一次去重 + 严格保序（重叠重拉也不怕）
inbox = OrderedInbox(after_seq=3)
for ready in inbox.add_many(relay.messages_after("WO-2026-001", 3)):
    render(ready)

# 认早年的按行存储（GBK/多种分隔符/缺字段给默认），迁移一次、重复导入不重复
report = import_legacy_file(relay, "/data/old_chat_gbk.txt", "WO-2026-001")
print(report.encoding, report.imported, report.skipped)

relay.state("WO-2026-001")   # head_seq / message_count / corrupt_lines / repaired_tail / cursors
```

关键类型：`ChatRelay.publish / connect / messages_after / ack / cursor /
state / list_tickets`，`Subscription.backlog / poll / wait_for / ack /
position / link_id`，`OrderedInbox.add / add_many`，`dedupe_messages`，
`read_legacy_file`，`import_legacy_file`，`TicketJournal`、`CorruptLine`。

## HTTP 接口（Tornado）

启动服务（可加 `--seed-demo` 播种一整套事故场景）：

```bash
python -m chat_relay serve --store /tmp/cr-demo --host 127.0.0.1 --port 8231 --seed-demo
```

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| `GET` | `/healthz` | 健康检查与工单列表 |
| `GET` | `/api/tickets` | 所有工单的状态摘要 |
| `GET` | `/api/tickets/<t>/state` | 头序号、游标、坏行清单、尾修复记录 |
| `GET` | `/api/tickets/<t>/messages?after=N&limit=M` | 按序补拉 `seq>N` |
| `POST` | `/api/tickets/<t>/messages` | 发布；body `{"content", "message_id"?, "sender"?, "type"?}`，同 `message_id` 幂等（200 `duplicate:true`，新消息 201） |
| `GET` | `/api/tickets/<t>/cursor?sub=S` | 读订阅者持久游标 |
| `POST` | `/api/tickets/<t>/ack` | `{"sub":"S","seq":N,"link_id"?}` 推进断点（单调不减） |
| `POST` | `/api/connect` | `{"ticket","sub"?,"link_id"?,"after"?}`，返回新 `link_id`、`cursor` 与 `messages` 补拉区间 |
| `POST` | `/api/legacy/import` | `{"path":"/abs/old.txt","ticket":"T"}` 导入旧行文件 |
| `WS` | `/ws?ticket=T&sub=S&after=N` | 见下 |

WebSocket 协议：连上后先收 `{"type":"hello","link_id":…,"cursor":…,"backlog_count":…}`，
随后是逐条 `{"type":"message","message":{…}}` 补拉与实时消息；客户端可发
`{"type":"ack","seq":N}` 落断点、`{"type":"send","content":…}` 发言、
`{"type":"ping"}` 收 `pong`。断线后用**同一个 `ticket`+`sub`** 发起新的
WebSocket（服务端会分配新 `link_id`），即从上次断点补齐。

curl 示例：

```bash
curl -s localhost:8231/api/tickets/WO-1/messages?after=3
curl -s -X POST localhost:8231/api/tickets/WO-1/ack \
  -H 'Content-Type: application/json' -d '{"sub":"win-1","seq":9}'
curl -s -X POST localhost:8231/api/connect \
  -H 'Content-Type: application/json' \
  -d '{"ticket":"WO-1","sub":"win-1"}'
```

## 命令行

```bash
python -m chat_relay seed   --store /tmp/cr-demo
python -m chat_relay publish --store /tmp/cr --ticket WO-1 --content "你好" --id m-1
python -m chat_relay list    --store /tmp/cr --ticket WO-1 --after 3
python -m chat_relay state   --store /tmp/cr --ticket WO-1
python -m chat_relay ack     --store /tmp/cr --ticket WO-1 --sub win-1 --seq 9
python -m chat_relay cursor  --store /tmp/cr --ticket WO-1 --sub win-1
python -m chat_relay import-legacy --store /tmp/cr --ticket WO-1 --file old_gbk.txt
python -m chat_relay tickets --store /tmp/cr
```

`--store` 放在子命令前后都可以；缺省取 `$CHAT_RELAY_STORE` 或
`./.chat-relay-store`。

## 旧格式与坏记录的边界

* 旧行解析按“首个分隔符”切出序号与内容，内容里允许再出现分隔符；
  支持的行形状见 `chat_relay/legacy.py` 的正则与别名表。
* 解码候选顺序：UTF-8 BOM → UTF-16 BOM → `utf-8-sig/utf-8` 严格 →
  `gb18030`（覆盖 GBK/GB2312）→ `big5` → 替换兜底。
* 日志读取逐行独立：JSON 失败、字段缺失、序号非法、CRC 不符都记为
  `CorruptLine(line_no, offset, reason, preview)` 并跳过；坏行本身不删
  （中间坏行保留字节、读时隔离），只有崩溃造成的**无换行半截尾行**会在
  打开时精确截断到最后一个完整行。

## 测试

测试文件：`tornado/test/chat_relay_test.py`（34 个 `unittest` 用例，
已注册进 `tornado/test/runtests.py`），覆盖：旧格式编码/分隔符/默认值、
坏行与半截写隔离、六条补漏 + 新链路号、幂等与收件箱去重保序、8 线程
并发序号、双窗口独立游标、两次进程级重启续传、HTTP 全流程、WebSocket
断线重连补六条、子进程真实重启、CLI。

```bash
python -m unittest tornado.test.chat_relay_test -v
python -m tornado.test.runtests tornado.test.chat_relay_test
```

两者均应全绿；后者还以“警告即错误 + 无日志/stderr 杂散输出”的严格方式运行。
