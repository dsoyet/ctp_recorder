# CS34 Windows 生产部署

录制器作为 `CTPRecorder` Windows 服务运行，显示名为 `CTP Market Data Recorder`，
身份为 `NT SERVICE\CTPRecorder`。程序和版本化环境位于
`%ProgramFiles%\CTPRecorder`。配置、凭据密文、日志和状态位于
`%ProgramData%\CTPRecorder` 的 `config`、`secrets`、`logs` 和 `state`。
独立数据卷路径通过 `-DataDirectory` 指定。CS34 选用 `F:\MarketData\CTP`，
该卷为独立 NTFS NVMe。部署和回滚保留数据目录，并拒绝隐式变更已使用的数据路径。

## 凭据

`.sops.yaml` 仅列出 CS34 的机器公钥。`secrets/cs34-ctp.json` 是录制器专用 SOPS
二进制 JSON 密文。转换时在已授权的控制端将源机器和 CS34 对应的 Share Vault
备份限定在受控子进程中，使用
`scripts/convert_ctp_secret.py --sops <sops.exe> --source <Trading Server SOPS JSON>`
转换录制器所需字段，再用 CS34 身份验收结果。脚本拒绝覆盖已有文件。部署管理员用 CS34 既有的
`%ProgramData%\sops\age\keys.txt` 解开 SOPS 密文，在内存中转换为受本机 DPAPI
保护的副本。副本目录只授予系统、管理员和录制服务账号访问，服务通过匿名管道读取
解密结果。机器级 age 私钥的 ACL 保持原样。服务启动日志和参数中没有凭据值。
Share Vault Service Account Token 由控制端保管，部署和启动使用 CS34 本机身份。

## 安装和升级

用项目级 Git 配置从开发机导出已经审核的 Git SHA。将归档通过已校验 SSH 主机密钥的
连接传到 CS34 的临时目录，并校验归档 SHA-256。以管理员身份在已解包的目录执行以下命令，
其中 `-ToolDirectory` 可选，目录可提供已固定 SHA-256 的 SOPS、WinSW 和 uv 安装包。
`-WheelDirectory` 可选，提供与 `deploy/windows-requirements.txt` 匹配的本地 wheel。

```powershell
$revision = '替换为已审核的 40 位 Git SHA'
powershell.exe -NoProfile -File deploy/windows/service.ps1 -Action deploy -Revision $revision `
    -DataDirectory 'F:\MarketData\CTP' -StageOnly
powershell.exe -NoProfile -File deploy/windows/service.ps1 -Action status
powershell.exe -NoProfile -File deploy/windows/service.ps1 -Action start
```

服务脚本支持 Windows PowerShell 5.1。首次使用 `-StageOnly` 可以安装服务并验证
凭据解密、行情和交易前置 TCP 连通性，以及原生 CTP 模块导入，再独立控制首次登录时机。
`start` 通过新心跳后启用延迟自动启动。升级时传入新归档的 SHA 和相同的数据目录，
可直接运行 `deploy`。使用 `stop` 发起有缓冲刷新的一致停机，`restart` 检查新心跳，
`rollback` 恢复上一个版本。所有操作均保留已发布 Parquet。

## 生产验收

首次登录前后从 CS89 核对服务、CTP 行情与交易前置、账户及持仓初始化状态。
录制器通过交易前置进行认证、登录和只读合约发现。若 CS89 出现新增冲突，立即停止
CS34 并复查 CS89。原生模块导入、TCP 可达性和心跳只能验证启动链路。

用录制器的 `status --subscriptions`、`list-instruments`、`inspect-data` 和 `report`
验证合约发现、各交易所期货与期权覆盖、订阅回执、实际收到行情的合约、Tick 速率与
已知丢弃。使用 DuckDB 查询发布后的 Parquet，保留交易日及前后重启的文件和行数证据。
未发布真实 Tick 时，按待验收记录夜盘时间戳和数据完整性。
