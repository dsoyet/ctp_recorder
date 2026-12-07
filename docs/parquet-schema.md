# Parquet Schema v1

Parquet 文件包含 `ctp_recorder.schema_version=1` 与 `ctp_recorder.kind` 元数据。字段及类型以源代码的固定 Arrow 定义为准。原始 CTP 字段使用接口大小写，派生字段使用小写。缺少字段写为 NULL，原始空字符串保留。升级时固定已有版本，消费端可按文件元数据做兼容。

## Tick

路径为 `raw/ctp/ticks/exchange=<exchange>/trading_date=<YYYY-MM-DD>/part-*.parquet`。缺少交易所或可靠交易日时分区值为 `_unknown`。分区值以转义后的路径存储。

| 类型 | 原始字段 |
| --- | --- |
| UTF-8 | `TradingDay`, `ActionDay`, `UpdateTime`, `InstrumentID`, `ExchangeID`, `ExchangeInstID`, `reserve1`, `reserve2` |
| int64 | `UpdateMillisec`, `Volume`, `BidVolume1..5`, `AskVolume1..5` |
| float64 | `LastPrice`, `PreSettlementPrice`, `PreClosePrice`, `PreOpenInterest`, `OpenPrice`, `HighestPrice`, `LowestPrice`, `Turnover`, `OpenInterest`, `ClosePrice`, `SettlementPrice`, `UpperLimitPrice`, `LowerLimitPrice`, `PreDelta`, `CurrDelta`, `AveragePrice`, `BandingUpperPrice`, `BandingLowerPrice`, `BidPrice1..5`, `AskPrice1..5` |

| 派生字段 | 类型 | 定义 |
| --- | --- | --- |
| `receive_ns` | int64 | Unix epoch 纳秒表示的本地墙钟 |
| `receive_seq` | uint64 | 进程内入队顺序，Tick 和公共合约状态共用序号；溢出会造成可解释的空洞 |
| `run_id` | UTF-8 | 进程实例 UUID |
| `market_ts` | timestamp(ms, Asia/Shanghai) | 标准化行情时间，无法解析时为 NULL |
| `market_date_source` | UTF-8 | `action_day`、`receive_nearest` 或 `invalid` |
| `trading_date_source` | UTF-8 | `tick`、`session` 或 `unknown` |
| `resolved_exchange`, `product_id`, `vt_symbol` | UTF-8 | 从原始行情及合约目录确定的标识 |
| `invalid_fields` | list<UTF-8> | 无效原始字段名，含特殊浮点值、关键标识或日期异常及异常量值 |
| `valid_bid_levels`, `valid_ask_levels` | uint8 | 每侧有效价格且挂量为正的档数 |
| `extra_raw_json` | large UTF-8 | Gateway 追加字段的 JSON 字典 |

原始 `TradingDay` 优先用于交易日分区，缺失才回退至已知柜台交易日。标准化行情时间基于北京时间的自然日与 `UpdateTime`、`UpdateMillisec`。DCE 的自然日与缺失或明显不合理的其他交易所 `ActionDay` 回退至接收日前、中、后三个候选中的最近时间。夜盘自然日与交易日可不同。回退依赖接收时钟同步与实时推送，不能替代缺失的交易所原始日期。DBL_MAX、非有限浮点数及无效量值保留原值并记录异常字段。消费端应使用异常标记及有效档位规则排除无效盘口价格。

## 合约快照

路径为 `raw/ctp/instruments/trading_date=<YYYY-MM-DD>/part-*.parquet`，每份成功的完整查询生成独立快照。柜台未提供交易日时使用 `_unknown`。

| 类型 | 字段 |
| --- | --- |
| UTF-8 | `InstrumentID`, `ExchangeID`, `ExchangeInstID`, `ProductID`, `InstrumentName`, `ProductClass`, `CreateDate`, `OpenDate`, `ExpireDate`, `StartDelivDate`, `EndDelivDate`, `InstLifePhase`, `PositionType`, `PositionDateType`, `MaxMarginSideAlgorithm`, `UnderlyingInstrID`, `OptionsType`, `CombinationType`, `reserve1..4` |
| int64 | `DeliveryYear`, `DeliveryMonth`, `MaxMarketOrderVolume`, `MinMarketOrderVolume`, `MaxLimitOrderVolume`, `MinLimitOrderVolume`, `VolumeMultiple`, `IsTrading` |
| float64 | `PriceTick`, `LongMarginRatio`, `ShortMarginRatio`, `StrikePrice`, `UnderlyingMultiple` |
| 派生 | `snapshot_ns`（int64），`run_id`（UTF-8），`extra_raw_json`（large UTF-8） |

## 合约状态

路径为 `raw/ctp/instrument_status/trading_date=<YYYY-MM-DD>/part-*.parquet`。字段为 CTP 的 `ExchangeID`、`ExchangeInstID`、`InstrumentID`、`InstrumentStatus`、`EnterTime`、`EnterReason`、`SettlementGroupID`、`reserve1`、`reserve2`（UTF-8），`TradingSegmentSN`（int64），以及 `receive_ns`（int64）、`receive_seq`（uint64）、`run_id`（UTF-8）与 `extra_raw_json`（large UTF-8）。数据取决于柜台是否推送公共状态。
