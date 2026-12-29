# galeed-logs

[English](README.en.md)

galeed-logs 是 Galeed、Zikaron、Eravon 三个应用共用的日志索引服务。它把这几个应用要读的链上日志存进本地库，应用问整段历史的 `eth_getLogs` 时一问答完。

任何人都可以在自己的云主机或电脑上跑一份，再把地址填进应用的端点表。几家互不相干的人各跑一份，应用读宽范围日志时就有了几家可以互相对照的来源。

## 公共实例

`logs.galeed.xyz` 是本项目维护方运营的一份，免费开放，不需要令牌：

| 链 | 地址 |
|---|---|
| 以太坊主网 | `https://logs.galeed.xyz/mainnet` |
| OP 主网 | `https://logs.galeed.xyz/optimism` |
| Base | `https://logs.galeed.xyz/base` |
| Sepolia | `https://logs.galeed.xyz/sepolia` |
| OP Sepolia | `https://logs.galeed.xyz/op-sepolia` |
| Base Sepolia | `https://logs.galeed.xyz/base-sepolia` |

在应用的网络设置里，把对应的地址加进每条链的端点表，原有的公共节点照旧留着。网页也能直接查：公开接口的每个答复都允许任何来源的网页读取。

运行状态、连接地址与收录范围见 [logs.galeed.xyz](https://logs.galeed.xyz)。自己部署的服务在根路径上也有同样的页面。

## 原理

### 要解决的问题

三个应用的很多读取，要从合约部署的那一块一直读到链头：一位判官的全部账本、一把钥匙的全部存证、一个卖家的全部订单。公共节点一次只肯答一千到一万块，Sepolia 上这样一段有几十万块，应用只能切成几十上百段去问。节点一限流、一裁剪旧历史，整次读取就失败。

galeed-logs 把这几个应用的日志事先收进本地库。整段历史的读取变成一次按索引的查库，毫秒级答完；公共节点只剩「答一小段新块」这件它们一直肯做的事。

### 收录什么

收录规则在 [`rules/galeed.toml`](rules/galeed.toml)，编进了可执行文件，分四类：

- **固定合约：**各链上的登记合约、换钥簿、公告板、名册簿、标准合约等，从部署块起收它们的全部日志。
- **事件签名：**`Anchored`、`Seated`、`Opened`、`Posted` 等，不论哪个合约发出都收，从这条链上最早的部署块起收。应用不带地址去问的那些查询，比如按卖家钥匙找订单，靠这一类答。公共分账合约每付出一份就发的 `Paid` 也在这一类，应用按分账地址加总已付的数额。钱包追踪的跨链事件同样在内：一层桥的 `ETHDepositInitiated`、`ERC20DepositInitiated`，CCTP 的 `DepositForBurn`，二层的 `MessagePassed`、`WithdrawalInitiated`。
- **代码类别：**发出上面这些事件的合约，运行时代码哈希落在某个类别里（Eravon 订单、Miknah 合同、Chelek 公司及其钱包与交易簿、上一代公司合约），就认作这一类的成员，它的全部日志都能按地址查。新订单不用登记，第一条日志出来就认出：开案的订单凭 `Opened`，付了款没开案就退款的凭 `Refunded`。规则添了新的凭据，库里已有的日志会重新认一遍。合约部署了、还没发过日志的那一段，靠查询来认：有人按地址问到不认识的地址，服务当场读它的代码，属于这种类别就登记并从库里答，没有日志就答空。对不上的记住不再读，每次查询最多读 64 个，每条链每分钟最多 600 个。类别写明了成员代码会发的全部事件时（Eravon 订单和 Miknah 合同各写了 23 个），这些事件按签名收，按成员地址的查询从签名库里筛出来答，跟头不带成员地址，订单再多每轮也只问一次。没写的类别（上一代公司合约），成员按地址跟，从诞生块起收。
- **提及：**某个事件在指定的 topic 位置上写着某个代码类别合约的地址，不论哪个合约发出都收。现有两类：任何代币转入 Eravon 订单实例的 `Transfer`，任何代币转入和转出 Miknah 合同的 `Transfer`。先说订单。订单实例的地址在部署之前由订单确定，货款先到、早几块，所以每个实例的转入从诞生前一天收起，每单的补课量固定，与链长和订单数无关。应用从更早的块读起、并写明代币时，索引查这个地址在那一天起点前一块的代码与该代币余额：没有代码，就没有任何逻辑能把代币转出；余额为 0，就说明此前没有这种代币转入，于是从库里答。提及每 30 秒跟到链头一次，查询碰到时当场跟上。订单了结后只有转出算数，所以实例发出 `Closed` 后退出转入跟踪，转入收到 `Closed` 那一块为止；读到那一块之后的查询转给上游节点。Miknah 合同的做法相同，转入与转出各收一份，从诞生前一小时收到 `Closed` 那一块。跟踪的开销只随同时进行中的订单与合同数变化。

一次 `eth_getLogs` 满足下面任一条，就从本地库答：过滤里的每个地址都在收录范围内、且已覆盖到 `toBlock`；或者过滤的事件签名都在收录范围内、且 `fromBlock` 不早于起始块；或者过滤在提及的位置上给出的地址都在收录范围内、且 `fromBlock` 不早于这个地址的收录起点，或者更早的那段已按上面的余额办法证明为空。其余的查询（比如转给别的地址的代币 `Transfer`）转给上游节点代问，一次最多 20 万块；节点已追到所问的最后一块，它的答案才算数，各节点都没追到就答错误。超出的拒答，错误里的 `data.addresses` 列出过滤里没收录的地址，去掉它们再问，其余的就能从库里答。

### 存储与查询

全部数据在一个 SQLite 文件里，WAL 模式，一个写连接、一组读连接。日志按原始字节存，配八条索引，覆盖「按地址」「按地址加事件」「按事件加某个主体」这些问法。每条查询都用 `INDEXED BY` 写明走哪条索引：库里没有统计信息时，SQLite 的规划器会对这张表整表扫描。按一个主体查，数据量涨到几百万条也是毫秒级。

答出的日志与 geth 逐字节相同：地址与哈希小写，数量不带前导零，按 (块号, 序号) 升序，带 `removed: false`，上游给了 `blockTimestamp` 就照带。批量请求逐项作答。

### 跟进链头与回填

- **跟进：**每条链一个循环向上游问最新块，Base 与 Base Sepolia 每 0.5 秒问一次，其他 L2 每秒一次，主网与 Sepolia 每 4 秒一次，把新块里收录范围内的日志入库。跟头的请求 1 秒内没答就换下一个上游。链头停住超过两个查询间隔（至少 1 秒），或者每过 10 秒，服务就同时问这条链的全部上游各自的最新块：链头停住时，当前上游没有更新的块而别家有，就改跟报得最新的那一家；每 10 秒那一次，当前上游连别家上一次报的块都还没追上，也改跟最新的那一家。节点给旧块、答得慢、不答，都按这条换；平时不去问别家，别家的额度留到要换的时候用。被限流的节点先歇 5 秒，歇完一分钟内又被限就加倍，最长一分钟，这期间只问其他节点；答 402（额度用完）的歇 10 分钟。其他节点都在歇时，跟进每 3 秒最多问一次备用节点，把这几秒的块一次收齐；没有备用可问，就每秒试一次最先歇完的那家。落后时每次最多追 1000 块，追完一段存一段，中途被限流只重读当前一段。每一轮核对新块的父哈希与库里的链头，对不上就判为分叉，回滚到上一个终局块重取；终局块本身对不上时停止跟进并报警。
- **回填：**第一次启动、规则加行、新认出一个合约时，从各自的起点补到链头。落后的条目合并成一次请求，按上游肯答的宽度切段。遇到拒答，或者宽段 3 秒内答不完，就把宽度减半重问；遇到限流、失败，或者 100 块以内的窄段 3 秒内也答不完，就换下一个上游。全部上游都不答时，已读到的部分照样入库，下次从断处接着补。长段（一千块以上）遇到节点在歇就等它歇完，不动用备用节点。回填与跟进同时进行，只有离链头不到 100 块的最后一段才让跟进停下来等它，所以要补多长、节点肯答多宽，都不影响链头。
- **尾段现取：**查询的 `toBlock` 比已入库的链头高时，服务当场追一轮再答，最多等 5 秒；还追不上就答 `header not found`，与 geth 对还没出的块的答法相同。

### 只答日志

服务只答 `eth_getLogs`、`eth_blockNumber`、`eth_chainId`，其余方法一律答错误 `-32601`。三个应用按地址区分来源，要两家逐字节一致才算多源。服务若替公共节点转答合约状态、回执、交易，同一家节点的答案就会被算成两家。所以这些请求照旧由应用向端点表里的公共节点多家读取。服务只照问题答原始日志，不提供按发出方、按条数的汇总。

### 信任与边界

每一段历史只从一个上游取，入库前核形状：每条日志 8 个比对字段齐全、格式合法，块号落在所问区间，地址或事件签名与所问的相符，同一块内序号不重复；不合格的整段丢弃，换上游重取。配了两个以上上游的链，启动 10 分钟后、此后每 6 小时，用当前没在跟的上游重读新近终局的那一段，与库逐条对比。节点有时报了新块而那一块的日志还没备好，会答成没有；库里缺的日志，再有一家常用上游也给出同样的，就补进库里。其余的不一致报警，已入库的日志从不改写。对比每次最多 5000 块，优先问肯答得最宽的一家，对完一段记一段，被拒答或服务重启后从断处接着对；对到哪一块看 `/health` 的 `checked`。

日志在三个应用里主要起索引作用，告诉应用去看哪个合约、哪一笔交易；合约的内容由应用向公共节点读状态、多家比对。只发事件、不存状态的合约（Galeed 与 Zikaron 的登记合约）上，上游漏答一条而形状无误时，应用没有别处可以对照。多跑几份由不同人运营的服务、在应用里一并填上，这一层也就成了多家对照。

## 使用

### 在自己电脑上跑

需要 Rust 1.80 以上。

```sh
git clone https://github.com/kaptonia/galeed-logs
cd galeed-logs
cargo build --release
cp config.example.toml config.toml      # 把 data_dir 改成本机的目录
./target/release/galeed-logs check       # 核对配置，并向每个上游问一次链头
./target/release/galeed-logs run
```

第一次启动从各链当前链头开始跟进，同时在后台回填历史。用公共节点回填六条链，实测约半小时。进度看 `http://127.0.0.1:8545/health`，各链的 `backfilling` 都为 0 就是回填完了。

然后在应用的网络设置里，给每条链的端点表加一行 `http://127.0.0.1:8545/<链名>`，例如 Sepolia 是 `http://127.0.0.1:8545/sepolia`。链名与链号可以互换：`mainnet`（1）、`optimism`（10）、`base`（8453）、`sepolia`（11155111）、`op-sepolia`（11155420）、`base-sepolia`（84532）。

### 部署到云主机

下面以 Ubuntu 24.04 为例，1 核、4 GB 内存、50 GB 盘足够起步。

**1. 构建。**在主机上装 Rust 后构建，或在别处构建 `x86_64-unknown-linux-gnu` 版再拷过去：

```sh
curl -sSf https://sh.rustup.rs | sh -s -- -y --profile minimal
. "$HOME/.cargo/env"
sudo apt-get install -y build-essential pkg-config
git clone https://github.com/kaptonia/galeed-logs && cd galeed-logs
cargo build --release
```

**2. 安装。**

```sh
sudo sh deploy/install.sh target/release/galeed-logs
```

脚本建系统用户 `galeed-logs`，配置放 `/etc/galeed-logs/config.toml`，机密放 `/etc/galeed-logs/galeed-logs.env`（权限 0600），数据放 `/var/lib/galeed-logs`，装好 systemd 单元并启动。再跑一次就是升级：换掉可执行文件、重启，配置不动。日志用 `journalctl -u galeed-logs -f` 看。

**3. 对外。**服务默认只听 `127.0.0.1`。对外有两种做法：

- **Cloudflare Tunnel：**主机主动连出，不开入站端口，不暴露源站 IP，证书由 Cloudflare 管。在主机上装好 `cloudflared` 后：

  ```sh
  cloudflared tunnel login                     # 在浏览器里授权你的域名
  cloudflared tunnel create galeed-logs
  cloudflared tunnel route dns galeed-logs logs.example.com
  ```

  再写 `/etc/cloudflared/config.yml`：

  ```yaml
  tunnel: <隧道 ID>
  credentials-file: /etc/cloudflared/<隧道 ID>.json
  ingress:
    - hostname: logs.example.com
      service: http://127.0.0.1:8545
    - service: http_status:404
  ```

  把 `~/.cloudflared/<隧道 ID>.json` 拷到 `/etc/cloudflared/`，然后 `sudo cloudflared service install`。按 IP 限流可在 Cloudflare 的 WAF 里设。

- **Caddy：**自带 HTTPS 证书。放行 80 与 443 端口，`/etc/caddy/Caddyfile` 写：

  ```
  logs.example.com {
      encode gzip
      reverse_proxy 127.0.0.1:8545
  }
  ```

`/health` 可以对外公开，里面不含令牌与地址。管理接口只听 `127.0.0.1:8546`，经 SSH 使用。

**4. 访问令牌（可选）。**`tokens` 为空时，地址是 `https://logs.example.com/<链名>`；填了令牌，地址变成 `https://logs.example.com/<令牌>/<链名>`，不带令牌的请求一律 404。令牌写在环境文件里，配置里写 `tokens = ["env:GALEED_LOGS_TOKEN"]`。

## 配置

完整的说明在 [`config.example.toml`](config.example.toml)。要点：

- **上游表：**每条链按优先级列上游节点，建议至少三家，服务始终跟报得最新的那家。额度小的带密钥节点可以标 `standby = true`：只在其他上游这一轮都失败时才问，不参加块高比对，也不留作当前上游；再写 `reconcile_calls = 5000`，每 6 小时的对账在其他上游都拒答后可以改问它，每个 UTC 日最多问这么多次，不写就从不为对账问它。回填要从起始块读起，排在前面的上游必须保留完整历史；只留近期块的节点放在后面，只用来跟进链头。`max_blocks` 写这个节点一次肯答的块数，服务遇到拒答会自己减半，写个大概即可。
- **机密：**任何字符串写成 `env:名字`，就从同名环境变量读取。令牌、存储密钥、报警地址、带密钥的上游地址都这样写，值放在环境文件里。
- **改规则：**`rules = "builtin"` 用编进程序的规则；要改，就把 `rules` 指向自己的规则文件，改完 `systemctl reload galeed-logs`，新加的合约与事件自动回填。上游表与监听地址的改动要重启。
- **命令：**`galeed-logs check` 核对配置并逐个问上游；`galeed-logs rules` 列出每条链实际生效的规则。

## 备份与恢复

配了 `[backup]`，服务每天在指定的 UTC 时刻做一次快照：

1. `VACUUM INTO` 写出一致的副本，zstd 压缩；
2. 本机 `data_dir/backup/` 只留最近一份；
3. 配了 `[backup.s3]` 就上传到兼容 S3 的存储（Cloudflare R2、Backblaze B2、MinIO、AWS S3 都行），保留最近 7 份日快照和 12 份周快照（周日那份），过期的自动删掉。

快照进程降低了优先级，放在半夜跑基本碰不到查询。手动做一次：`curl -X POST 127.0.0.1:8546/admin/backup`。

**恢复：**停服务，把快照解压成 `data_dir/galeed-logs.db`，再起服务。跟进器从快照里的链头追到当前，只差不到一天的块，公共节点都还有这段历史。

```sh
sudo systemctl stop galeed-logs
zstd -d galeed-logs-2026-12-15-daily.db.zst -o /var/lib/galeed-logs/galeed-logs.db
sudo chown galeed-logs: /var/lib/galeed-logs/galeed-logs.db
sudo systemctl start galeed-logs
```

## 报警

配了 `[alarm]`，以下情况向 Webhook 发一条 JSON（`{"text": …, "content": …}`，Slack、Discord 与 Telegram 的 `sendMessage?chat_id=` 地址都收），同一情况一小时内只发一次：

- 某条链最新已收块的年龄超过 `lag_seconds`，不论停在什么原因上；
- 某条链的终局块与上游对不上，跟进停下等人处理；
- 某条链只配了一个上游；
- 数据盘用量超过 `disk_percent`；
- 收录范围外的宽查询一小时内被拒超过 100 次；
- 每 6 小时的对账与另一个上游不一致而又补不上，或者一整天没能对上任何一段；
- 当日备份失败。

服务整个挂掉时自己报不出来，另用一个外部探测（例如 UptimeRobot）每分钟访问 `/health`：有链停下或落后时它答 503。

## 管理接口

只听 `127.0.0.1:8546`：

| 请求 | 用途 |
|---|---|
| `GET /admin/watch?chain=<链号>` | 列出这条链收录的合约、事件签名与提及，各自覆盖到哪一块，库里有多少条日志 |
| `POST /admin/watch` `{"chain":1,"address":"0x…","from":123,"label":"…"}` | 手工加一个合约，从 `from` 块起回填 |
| `POST /admin/watch` `{"chain":1,"signature":"Event(address,uint256)"}` | 手工加一个事件签名，从起始块起回填 |
| `GET /admin/calls?days=<天数>` | 按日（UTC）、按链、按上游、按用途列出问了多少次、其中多少次被限流，默认只列当天，最多迟一分钟，保留 30 天。用途有跟进 `follow`、回填 `backfill`、转账 `mentions`、认合约 `code`、证明此前无转账 `proof`、对账 `compare`、转发 `forward`、问链头 `heads` |
| `POST /admin/backup` | 立刻做一次快照 |
| `POST /admin/explain` `{"chain":1,"filter":{…}}` | 看一个过滤条件的查询计划，核对走了哪条索引 |

## 核对

[`tools/compare.py`](tools/compare.py) 拿一个上游节点逐条核对服务的答案：每个收录的合约从部署块读到链头，服务一问、上游分段，8 个字段逐字节比；再用库里的日志造一批不带地址的按主体查询，同样比一遍。

```sh
python3 tools/compare.py --service http://127.0.0.1:8545/sepolia \
  --upstream https://rpc.sepolia.ethpandaops.io --admin http://127.0.0.1:8546 --chain 11155111
```

## 资源

每条日志连同八条索引约占 2.1 KB。六条链合计约两万条。一笔 Eravon 订单连带约 15 条日志，每天一千笔订单约增 30 MB。1 核、4 GB、50 GB 的主机能放约 800 万条。

## 许可

MIT，见 [`LICENSE`](LICENSE)。
