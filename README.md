# galeed-logs

[English](README.en.md)

galeed-logs 是 Galeed、Zikaron、Eravon 三个应用共用的日志索引服务。它把这几个应用要读的链上日志存进本地库，应用问整段历史的 `eth_getLogs` 时一次答完，用不着对着公共节点的块数上限一段段切。

谁都可以在自己的云主机或电脑上跑一份，再把地址填进应用的端点表。几家互不相干的人各跑一份，应用读宽范围日志时就有了几家可以互相对照的来源。

## 它答什么

服务只答三种请求，其余一律答错误 `-32601`：

| 方法 | 回答 |
|---|---|
| `eth_getLogs` | 收录范围内的从本地库答；范围外的转给上游节点代问，一次最多 20 万块 |
| `eth_blockNumber` | 已入库的链头 |
| `eth_chainId` | 这条链的链号 |

合约状态、回执、交易这些请求，服务一律不答。应用按地址区分来源，服务若替公共节点转答这些请求，同一家节点就会被算成两家；所以这些请求照旧由应用向端点表里的公共节点多家读取。

答出的日志字段与 geth 逐字节相同：地址与哈希小写，数量不带前导零，按 (块号, 序号) 升序，带 `removed: false`，上游给了 `blockTimestamp` 就照带。批量请求逐项作答。

## 收录什么

收录规则在 [`rules/galeed.toml`](rules/galeed.toml)，编进了可执行文件，分三类：

- **固定合约：**各链上的登记合约、继任簿、公告板等，从部署块起收它们的全部日志。
- **事件签名：**`Anchored`、`Seated`、`Opened`、`Posted` 等，不论哪个合约发出都收，从这条链上最早的部署块起收。应用不带地址去问的那些查询，靠这一类答。
- **代码类别：**发出上面事件的合约，运行时代码哈希落在类别里（Eravon 订单实例、公司合约），就升格为固定合约，从它的诞生块起收全部日志。新订单不用登记，第一条日志出来就进库。

服务只照问题答原始日志，不提供按发出方、按条数的汇总。

## 在自己电脑上跑

需要 Rust 1.80 以上。

```sh
git clone https://github.com/kaptonia/galeed-logs
cd galeed-logs
cargo build --release
cp config.example.toml config.toml      # 把 data_dir 改成本机的目录
./target/release/galeed-logs check       # 核对配置，并向每个上游问一次链头
./target/release/galeed-logs run
```

第一次启动从各链当前链头开始跟进，同时在后台回填历史。用公共节点回填五条链，实测约半小时。进度看 `http://127.0.0.1:8545/health`，`backfilling` 为 0 就是回填完了。

然后在应用的网络设置里，给每条链的端点表加一行 `http://127.0.0.1:8545/<链名>`，例如 Sepolia 是 `http://127.0.0.1:8545/sepolia`。链名与链号可以互换：`mainnet`（1）、`optimism`（10）、`base`（8453）、`sepolia`（11155111）、`op-sepolia`（11155420），`/11155111` 与 `/sepolia` 是同一个地址。原有的公共节点留着：合约状态、回执、交易还靠它们。

## 部署到云主机

下面以 Ubuntu 24.04 为例，1 核、4 GB 内存、50 GB 盘足够起步。

**1. 构建。**在主机上装 Rust 后构建，或在别处构建 `x86_64-unknown-linux-gnu` 版再拷过去：

```sh
cargo build --release
```

**2. 安装。**

```sh
sudo sh deploy/install.sh target/release/galeed-logs
```

脚本建系统用户 `galeed-logs`，配置放 `/etc/galeed-logs/config.toml`，机密放 `/etc/galeed-logs/galeed-logs.env`（权限 0600），数据放 `/var/lib/galeed-logs`，装好 systemd 单元并启动。再跑一次就是升级：换掉可执行文件、重启，配置不动。

**3. 对外。**服务默认只听 `127.0.0.1`。对外有两种做法：

- **Cloudflare Tunnel：**主机主动连出，不开入站端口，不暴露源站 IP，证书由 Cloudflare 管。在 Cloudflare Zero Trust 里建隧道，把你的域名（例如 `logs.example.com`）指向 `http://127.0.0.1:8545`，按提示在主机上装 `cloudflared`。按 IP 限流可在 Cloudflare 的 WAF 里设。
- **Caddy：**自带 HTTPS 证书。放行 80 与 443 端口，`/etc/caddy/Caddyfile` 写：

  ```
  logs.example.com {
      encode gzip
      reverse_proxy 127.0.0.1:8545
  }
  ```

`/health` 可以对外公开，里面不含令牌与地址。管理接口只听 `127.0.0.1:8546`，经 SSH 使用。

**4. 访问令牌（可选）。**`tokens` 为空时，地址是 `https://logs.example.com/<链名或链号>`；填了令牌，地址变成 `https://logs.example.com/<令牌>/<链名或链号>`，不带令牌的请求一律 404。令牌写在环境文件里，配置里写 `tokens = ["env:GALEED_LOGS_TOKEN"]`。

## 配置

完整的说明在 [`config.example.toml`](config.example.toml)。要点：

- **上游表：**每条链按优先级列上游节点。回填要从起始块读起，排在前面的上游必须保留完整历史；只留近期块的节点放在后面，只用来跟进链头。`max_blocks` 写这个节点一次肯答的块数，服务遇到拒答会自己减半，写个大概即可。
- **机密：**任何字符串写成 `env:名字`，就从同名环境变量读取。令牌、存储密钥、报警地址、带密钥的上游地址都这样写，值放在环境文件里。
- **改规则：**改了规则文件后，`systemctl reload galeed-logs`，新加的合约与事件自动回填。上游表与监听地址的改动要重启。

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

- 某条链落后上游链头超过 `lag_seconds`；
- 某条链的终局块与上游对不上，跟进停下等人处理；
- 某条链只配了一个上游；
- 数据盘用量超过 `disk_percent`；
- 收录范围外的宽查询一小时内被拒超过 100 次；
- 每 6 小时用另一个上游重读新近终局的那一段、与库逐条对比，结果不一致；
- 当日备份失败。

服务整个挂掉时自己报不出来，另用一个外部探测（例如 UptimeRobot）每分钟访问 `/health`：有链停下或落后时它答 503。

## 管理接口

只听 `127.0.0.1:8546`：

| 请求 | 用途 |
|---|---|
| `GET /admin/watch?chain=<链号>` | 列出这条链收录的合约与事件签名，各自覆盖到哪一块，库里有多少条日志 |
| `POST /admin/watch` `{"chain":1,"address":"0x…","from":123,"label":"…"}` | 手工加一个合约，从 `from` 块起回填 |
| `POST /admin/watch` `{"chain":1,"signature":"Event(address,uint256)"}` | 手工加一个事件签名，从起始块起回填 |
| `POST /admin/backup` | 立刻做一次快照 |
| `POST /admin/explain` `{"chain":1,"filter":{…}}` | 看一个过滤条件的查询计划，核对走了哪条索引 |

## 正确性与它的边界

- **入库前核形状：**每条日志 8 个字段齐全、格式合法，块号落在所问区间，地址或事件签名与所问的相符，同一块内序号不重复。不合格的整段丢弃，换下一个上游重取。
- **分叉：**每一轮核对新块的父哈希与库里的链头，对不上就回滚到上一个终局块重取。终局块本身对不上时停止跟进并报警。
- **尾段现取：**查询的 `toBlock` 高于已入库链头时，服务当场追一轮再答，最多等 5 秒；还追不上就答 `header not found`，与 geth 对未出块的答法相同。
- **单源：**每一段历史只从一个上游取。上游漏答一条而形状无误时，入库时发现不了；配了两个以上上游的链，每 6 小时用另一个上游重读新近终局的那一段对一遍，不一致就报警。日志在三个应用里主要起索引作用，合约的内容由应用向公共节点读状态、多家比对；只发事件不存状态的合约（Galeed 与 Zikaron 的登记合约）漏掉一条时，应用没有别处可以对照。多跑几份由不同人运营的服务、在应用里一并填上，就能把这一层也变成多家对照。

## 资源

每条日志连同八条索引约占 2.1 KB。现在五条链合计一万多条。一笔 Eravon 订单连带约 15 条日志，每天一千笔订单约增 30 MB。1 核、4 GB、50 GB 的主机能放约 800 万条。

## 许可

MIT，见 [`LICENSE`](LICENSE)。
