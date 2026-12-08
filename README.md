# CTP Recorder

CTP Recorder 是国内期货与期权市场的独立、无界面行情采集服务。它通过官方 VeighNa CTP Gateway 登录行情前置，并用交易前置进行认证、登录和只读合约查询。默认尝试订阅柜台返回的全部未过期合约，原始行情快照保存为 Zstandard 压缩的 Parquet。

需要 CPython 3.13。推荐 Linux x86-64 与本机 SSD，支持 Windows x64 前台运行。离线查询环境可只安装 `pip install .`，实盘采集需要 `pip install ".[ctp]"`。Linux 上 `vnpy_ctp` 可能从源码构建，需要 C++ 编译器和可用的 Python 开发工具链。Windows 使用官方 CPython 3.13 wheel。

## 快速启动

```bash
python3.13 -m venv .venv
.venv/bin/python -m pip install ".[ctp]"
cp config.example.toml ./config.toml
```

在 `config.toml` 填入期货公司提供的两条前置地址、经纪商代码、柜台类型和需要的 AppID。通过进程环境提供 `CTP_USER_ID`、`CTP_PASSWORD`，配置 AppID 时还需要 `CTP_AUTH_CODE`。连接、认证以及查询使用相同账户。凭据文件放在受限配置目录，由服务管理器加载。

```bash
.venv/bin/ctp-recorder --config config.toml validate-config --check-credentials
.venv/bin/ctp-recorder --config config.toml run
```

没有指定 `--config` 时，CLI 使用下表的默认配置。TOML 内的相对路径以配置文件所在目录解析。示例中的 100 GiB 告警和 20 GiB 停止阈值适合大容量录制盘，可按目标数据卷容量调整。

项目内复制的示例配置使用 `runtime/state`。录制器在导入 vn.py 前创建
`runtime/state/vnpy/.vntrader` 并切换至其父目录。查询和报告显式将 DuckDB 扩展、
溢写临时文件和持久化密钥目录设为状态目录下的 `duckdb-extensions`、`duckdb-temp`
和 `duckdb-secrets`。修改已有配置前，请保留原状态目录及其中仍需使用的文件。

| 用途 | Linux 用户进程 | Windows 用户进程 |
| --- | --- | --- |
| 配置 | `${XDG_CONFIG_HOME:-~/.config}/ctp-recorder/config.toml` | `%APPDATA%\ctp-recorder\config.toml` |
| 行情和元数据 | `${XDG_DATA_HOME:-~/.local/share}/ctp-recorder/market-data` | `%LOCALAPPDATA%\ctp-recorder\market-data` |
| 心跳、锁、CTP 流文件及 DuckDB 溢写 | `${XDG_STATE_HOME:-~/.local/state}/ctp-recorder` | `%LOCALAPPDATA%\ctp-recorder\State` |
| 结构化日志 | 状态目录下的 `log/` | `%LOCALAPPDATA%\ctp-recorder\Logs` |

Linux 的 XDG 值需要是绝对路径。macOS 离线工具使用 `~/Library/Application Support/ctp-recorder` 下的数据与状态目录以及 `~/Library/Logs/ctp-recorder`。数据根下的 `staging`、`raw`、`quarantine` 须在同一个支持硬链接的本机文件系统上。

## Linux systemd

先安装 CPython 3.13，将代码和虚拟环境部署到 `/opt/ctp-recorder`。创建无登录权限的 `ctp-recorder` 系统账户，并在数据卷上创建可由该账户读写的 `/srv/ctp-recorder/market-data`。systemd 会创建 `/var/lib/ctp-recorder` 和 `/var/log/ctp-recorder`。

将示例配置安装到 `/etc/ctp-recorder/config.toml`，使服务账户可读。把 `[paths]` 中的
`state` 改为 `/var/lib/ctp-recorder`，并启用 `data` 和 `log` 的绝对路径示例。将环境变量放入 root 所有、权限为 `0600` 的 `/etc/ctp-recorder/credentials.env`，采用 systemd `EnvironmentFile` 的 `KEY=value` 格式。若改变数据盘路径，同步修改服务单元的 `ReadWritePaths`。

```bash
sudo install -m 0644 deploy/ctp-recorder.service /etc/systemd/system/ctp-recorder.service
sudo systemctl daemon-reload
sudo systemctl enable --now ctp-recorder.service
sudo journalctl -u ctp-recorder.service -f
```

用 `systemctl stop ctp-recorder.service` 停止采集。部署时确认 NAS 的挂载与 systemd 服务启动顺序，确保指定数据路径实际落在录制盘上。

## Windows

CS34 的长期录制使用 Windows 服务。安装、升级、密文转换和生产验收见
[CS34 Windows 部署](docs/cs34-deployment.md)。以下命令适用于前台运行。

在已安装 CPython 3.13 x64 的 PowerShell 中执行以下命令。venv 安装路径可放在项目目录，生产运行应使用上述配置和数据目录。

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install '.[ctp]'
Copy-Item config.example.toml config.toml
$env:CTP_USER_ID = Read-Host 'CTP user ID'
$env:CTP_PASSWORD = [System.Net.NetworkCredential]::new('', (Read-Host 'CTP password' -AsSecureString)).Password
# 柜台要求认证时，在同一进程环境中安全提供 CTP_AUTH_CODE。
.\.venv\Scripts\ctp-recorder.exe --config config.toml validate-config --check-credentials
.\.venv\Scripts\ctp-recorder.exe --config config.toml run
```

按 Ctrl+C 停止并等待缓冲写完。长期运行可由现有 Windows 服务管理器启动同一命令，运行账户需拥有配置、状态与数据目录的权限，且退出时应先向进程发送控制信号。原生 CTP 流文件路径需要可编码为 GBK。数据盘建议使用 NTFS。

## 状态与查询

```bash
ctp-recorder --config config.toml status
ctp-recorder --config config.toml status --subscriptions
ctp-recorder --config config.toml list-instruments --date 2026-12-07
ctp-recorder --config config.toml inspect-data --date 2026-12-07
ctp-recorder --config config.toml report --date 2026-12-07
```

`status` 提供连接、订阅、队列、吞吐、接收与写入计数、已知丢弃、CPU、RSS、磁盘和心跳年龄。`--subscriptions` 显示每个合约的回执、重试和首笔行情状态。`report` 按交易所、品种与合约汇总，并将 JSON 保存到 `reports/`。服务跨交易日后自动生成已结束交易日的报告，关停也会结算当前已有日期。

可直接在 DuckDB 查询已发布文件。用实际数据根替换示例路径。

```sql
SELECT exchange, trading_date, product_id, InstrumentID, count(*) AS ticks
FROM read_parquet('/srv/ctp-recorder/market-data/raw/ctp/ticks/**/*.parquet',
                  hive_partitioning = true)
GROUP BY ALL
ORDER BY ticks DESC;
```

## 验证

```bash
python -m pip install '.[ctp,test]'
python -m pytest -q
python -m scripts.benchmark --seconds 4 --output docs/benchmark-results.json
```

实盘验收需使用期货公司授权的两条 CTP 前置，在有行情的时段验证登录、全量发现、订阅回执、连续落盘、交易日切换和断线后的重新订阅。验收时将 `inspect-data` 计数与状态心跳、分区文件和缺口日志交叉核对。当前交付记录的性能结果为模拟推送。

- [架构、故障语义与限制](docs/architecture.md)
- [Parquet Schema](docs/parquet-schema.md)
- [模拟性能测试报告](docs/performance.md)
- [官方 vnpy_ctp](https://github.com/vnpy/vnpy_ctp)
