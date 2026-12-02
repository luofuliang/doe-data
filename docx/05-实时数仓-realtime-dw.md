# 05 实时数仓：realtime-dw

## 1. 模块概况

依赖：Flink 1.14.4（DataStream、Table Planner、Kafka、JDBC、JSON/CSV、HBase 2.2 连接器、CEP）、lib 下的 mysql-cdc 和 doris 连接器、hadoop-client 3.1.4、GeoHash 1.4.0、lombok。

| 包 | 文件 | 作用 |
|---|---|---|
| `etl` | `MallAppEventsPreprocess` | **主作业**：日志预处理，生成 GUID、集成地域，写 Doris 和 Kafka |
| `etl.functions` | `JsonToEventBeanMapFunction`、`EventsDataFilterFunction`、`GuidGenerateFunction`、`GeoHashAreaQueryFunction` | 预处理作业的各个算子 |
| `utils` | `GuidUtils`、`SqlHolder` | GUID 的 HBase/MySQL 操作；SQL 常量 |
| `etl` | `MallAppTrafficDwsEtl` + `functions/TrafficAnalyseFunc` | 流量分析中间层：会话切割、页面插值 |
| `etl` | `MallAppTrafficReport1/2/3` | 三个流量实时报表 |
| `etl` | `MallOrderItemCdcdDwsEtl` | 订单明细 CDC + 商品维度打宽 |
| `etl` | `MallOrderBrandTopnHour` | 每小时品牌成交额 TopN |
| `etl` | `AdShowClickPatternRecognize` | 广告曝光-点击模式识别（MATCH_RECOGNIZE） |
| `pojo` | `EventBean`、`TrafficBean`、`DeviceAccountBindInfo` | 数据对象 |
| `src/test` | `CepTest`、`Test` | 练习 |

## 2. 作业之间的关系

```mermaid
flowchart TD
    K0{{mall-events}} --> PRE[MallAppEventsPreprocess]
    PRE --> DORIS[(Doris dwd.app_log_detail)]
    PRE --> K1{{dwd-applog-detail}}
    PRE -- 侧输出 --> KG{{unknown-gps}}
    HB[(HBase)] <--> PRE
    MY[(MySQL ums_member)] --> PRE

    K1 --> DWS[MallAppTrafficDwsEtl]
    DWS --> K2{{dws-traffic-analyse}}
    K2 --> R1[Report1 每日累计] --> M1[(rt_traffic_rpt1)]
    K2 --> R2[Report2 10分钟滑动] --> M2[(rt_traffic_rpt2)]
    K2 --> R3[Report3 当日累计窗口] --> M3[(rt_traffic_rpt3)]

    OI[(MySQL oms_order_item)] -- CDC --> OW[MallOrderItemCdcdDwsEtl]
    PP[(MySQL pms_product)] -- CDC --> OW
    OW --> K3{{dws-oms-order-wide}} --> TOP[MallOrderBrandTopnHour] --> M4[(brand_order_topn_hour)]

    KA{{dwd-ad-events}} --> AD[AdShowClickPatternRecognize] --> P[print]
```

流量分析作业读的就是预处理作业写出的 `dwd-applog-detail`。这个 Topic 里的明细只有 `propsJson` 字段（JSON 字符串），没有 `properties` map，所以 `MallAppTrafficDwsEtl` 解析 JSON 之后先调用 `EventBeanUtils.restoreProperties`，把 `propsJson` 还原成 `properties`，再交给 `TrafficAnalyseFunc`。`TrafficAnalyseFunc` 取 pageId 时也做了保护，`properties` 为 null 时 pageId 按 null 处理（见第 6 节）。

## 3. 主作业：MallAppEventsPreprocess

文件：`etl/MallAppEventsPreprocess.java`

### 3.1 处理步骤

1. **读 Kafka**：`KafkaSource` 读 `mall-events`，从最新位点开始，`SimpleStringSchema`。
2. **JSON 解析**：`JsonToEventBeanMapFunction` 用 fastjson 转成 `EventBean`，失败返回 null。
3. **过滤脏数据**：`EventsDataFilterFunction`，要求 bean 非空且 `deviceid`、`sessionid` 非空。
4. **按 deviceid keyBy，生成 GUID**：`GuidGenerateFunction`（下一节详解）。
5. **生成 propsJson**：Doris 不支持 Map 类型，把 `properties` 转成 JSON 字符串存到 `propsJson`。
6. **算 geohash**：5 位精度。
7. **按 geohash keyBy，查地域**：`GeoHashAreaQueryFunction`。按 geohash 分区的目的是让相同格子的数据落到同一个 subtask，方便以后在算子内做缓存（当前代码每条都查 HBase，还没加缓存）。
8. **输出主流**：把流注册成临时视图 `logdetail`，加一个计算列 `dw_date = date_format(from_unixtime(timestamp/1000),'yyyy-MM-dd')`，然后用 `SqlHolder` 里的 DDL/DML 同时写两个 sink：
   - Doris `dwd.app_log_detail`（`sink.label-prefix=mall_app_events`）
   - Kafka `dwd-applog-detail`（JSON）
9. **输出侧流**：地域解析失败的 `lat,lng` 用 `KafkaSink` 写到 `unknown-gps`。

### 3.2 运行配置

checkpoint 2 秒一次、EXACTLY_ONCE、`HashMapStateBackend`、并行度 1。Doris sink 依赖 checkpoint 提交数据。

## 4. GUID 生成算法（重点）

文件：`etl/functions/GuidGenerateFunction.java`、`utils/GuidUtils.java`

### 4.1 要解决的问题

同一个人可能用多台设备，可能登录也可能不登录；一台设备也可能被多个账号登录。分析时需要一个全局用户标识 GUID：
- 登录用户：GUID = 会员表里的 user_id。
- 未登录但这台设备以前被某账号登录过：GUID = 这台设备"最可能的主人"的 user_id。
- 从没登录过的匿名设备：分配一个临时 GUID。

### 4.2 用到的存储

| 存储 | 结构 | 作用 |
|---|---|---|
| MySQL `rtmk.ums_member` | id、account、register_time | 账号 → user_id、注册时间 |
| HBase `device_account_bind` | rowkey=deviceId，`f:q` = `[{"account","weight","user_id","register_time"}, ...]` | 设备上登录过的账号及权重 |
| HBase `device_tmp_guid` | rowkey=deviceId，`f:q` = `{"tmpId":..,"ft":首访时间}` | 匿名设备的临时 GUID |
| HBase `device_tmp_maxid` | rowkey=`r`，计数器列 `f:q` | 临时 GUID 发号器（`incrementColumnValue` 原子自增） |
| Flink MapState × 3 | account→(user_id,注册时间)；device→(account,user_id,注册时间)；device→(tmpId,首访时间) | 本地缓存，减少外部查询。状态名分别是 `account-id`、`device-account-id`、`device-tmp-id` |

计数器在第一次运行前要在 HBase shell 里初始化：

```shell
incr 'device_tmp_maxid','r','f:q',100000000
```

初始值是 1 亿，每发一个号加 1，所以临时 GUID 从 100000001 开始，和会员表里的真实 user_id 区分开。`GuidUtils.getNewTmpId` 自增的也是 `f:q` 这一列。

### 4.3 判断流程

```mermaid
flowchart TD
    A[事件到达 按deviceid分区] --> B{有account?}
    B -- 是 --> C{state缓存有该account?}
    C -- 有 --> D[取user_id和注册时间]
    C -- 无 --> E[查MySQL ums_member 并放入缓存]
    D --> F[更新HBase设备绑定权重]
    E --> F
    B -- 否 --> G{state缓存有该设备的绑定账号?}
    G -- 有 --> H[用绑定账号的user_id]
    G -- 无 --> I{HBase设备绑定表有记录?}
    I -- 有 --> J[取权重最大的账号 放入缓存]
    I -- 无 --> K{state缓存有临时GUID?}
    K -- 有 --> L[用临时GUID]
    K -- 无 --> M{HBase临时GUID表有记录?}
    M -- 有 --> N[用它 放入缓存]
    M -- 无 --> O[计数器自增得到新临时GUID 写HBase和缓存 首访时间=事件时间]
```

### 4.4 绑定权重

`GuidUtils.deviceAccountBindWeightHandle`（第 69~78 行）在每次登录事件时执行：读出 HBase 里这台设备的绑定数组，交给纯函数 `GuidUtils.updateBindWeights`（第 97~138 行）计算新数组，再写回 HBase。计算规则：

| 情况 | 处理 |
|---|---|
| 设备没有任何绑定记录 | 新建一条，只含本次登录的账号，权重 100 |
| 已有记录，且包含本次登录的账号 | 本次登录的账号权重 +1，其他账号权重 ×0.9 衰减 |
| 已有记录，但不包含本次登录的账号 | 其他账号权重 ×0.9 衰减，再追加本次登录的账号，权重 100 |

结果中每个账号只出现一次（历史数据里如有重复账号，只保留第一条）。`updateBindWeights` 不访问 HBase，返回新数组、不修改入参，所以可以脱离外部组件测试，测试在 `src/test/java/cn/doitedu/rtdw/utils/GuidUtilsBindWeightTest.java`，包括示例测试和性质测试（账号唯一、权重更新规则）。

选主人时（`getMaxBindWeigtAccountInfo`）按权重降序，权重相同按注册时间降序（更晚注册的优先），取第一个。

这个设计的含义是："最近经常在这台设备上登录的账号"被认为是设备主人，未登录时的行为归给他。

### 4.5 新老用户

`EventBean` 上有 `registerTime`（会员）和 `firstAccessTime`（匿名设备）两个字段，下游据此判断新老访客。预处理作业本身没有给 `isNew` 赋值，所以写进 Doris 的 `isNew` 都是 0。`TrafficAnalyseFunc` 里才根据"首访日期是否等于今天"计算了 `isNew`。

## 5. 地域集成：GeoHashAreaQueryFunction

文件：`etl/functions/GeoHashAreaQueryFunction.java`

1. `open()` 中建立 HBase 连接，拿到表 `dim_geo_area`。
2. 每条数据用 geohash 作 rowkey `Get`，读 `f:q`，值是 `省,市,区`，按逗号切成 3 段才算成功。
3. 失败时省市区填"未知"，并把 `lat,lng` 输出到侧输出流 `OutputTag("unknown_gps")`。

主作业里用同名同类型的 `OutputTag` 取出侧流。`OutputTag` 是按 id 匹配的，所以两处 new 出来的对象能对上。

## 6. 流量分析中间层

### 6.1 MallAppTrafficDwsEtl

读 `dwd-applog-detail`，用 fastjson 解析成 `EventBean` 后调用 `EventBeanUtils.restoreProperties`，按 `(guid, sessionid)` keyBy，交给 `TrafficAnalyseFunc`，结果转 JSON 写 `dws-traffic-analyse`。

`EventBeanUtils`（`utils/EventBeanUtils.java`）有两个方法：
- `parseProps(propsJson)`：把 JSON 对象字符串解析成 `Map<String,String>`。null、空白、不是 JSON 对象（比如数组、数字）或解析失败时返回空 Map，不抛异常。
- `restoreProperties(bean)`：`properties` 为 null 时用 `parseProps(propsJson)` 填上；`properties` 已有值时保持不变。

测试在 `src/test/java/cn/doitedu/rtdw/utils/EventBeanUtilsTest.java`，其中性质测试验证任意字符串 Map 先转 JSON 再 `parseProps` 能得到原 Map。

### 6.2 TrafficAnalyseFunc：会话切割与页面插值

文件：`etl/functions/TrafficAnalyseFunc.java`

三个 ValueState：当前页面打开时间 `pageLoadTime`、当前子会话开始时间 `splitSessionStartTime`、当前页面 `pageId`。

事件的 pageId 统一通过私有方法 `pageIdOf(eventBean)` 取，`properties` 为 null 时返回 null，不会空指针。

**为什么要切会话**：App 退到后台再唤醒（`wakeUp`），sessionId 可能不变，但中间可能隔了几个小时。直接用 `max(ts) - min(ts)` 算会话时长会严重偏大。所以每次 `wakeUp` 开启一个"子会话"，`splitSessionId = sessionId + "-" + 子会话开始时间`。

**为什么要插值**：页面停留时长 = 离开时间 - 打开时间。用户打开 B 页面时，A 页面才算结束。如果只用 A 页面自身的事件，算不出它什么时候结束。所以每来一个 `pageLoad` 事件，先用**上一个页面**的 pageId 和 pageLoadTime、**本事件**的时间，输出一条 `viture_event` 虚拟事件，这样 A 页面那组数据的 `max(ts)` 就是 B 页面的打开时间。

处理逻辑：

| 事件 | 操作 |
|---|---|
| `launch`，或状态为空 | 页面打开时间、子会话开始时间都设为本事件时间，记录当前页面 |
| `pageLoad` | 先输出一条虚拟事件（上一页、上一页打开时间、本事件时间）；再更新页面打开时间和当前页面 |
| `wakeUp` | 子会话开始时间和页面打开时间设为本事件时间 |
| 所有事件 | 最后都输出一条 `TrafficBean`，带上 splitSessionId 和当前 pageLoadTime |

下游只要 `group by splitSessionId, pageId, pageLoadTime` 再算 `max(ts) - min(ts)`，就是每次页面访问的停留时长（`SqlHolder.Page_STAT_AGG` 就是这个思路）。

**新老访客**：首访日期（注册时间优先，否则首次到访时间）大于等于今天就是新访客。

## 7. 三个流量报表

三个作业都用 Kafka 连接器读 `dws-traffic-analyse`，用 JDBC 连接器写 MySQL `rtmk`。JDBC sink 定义了主键，所以是 upsert 写入，同一主键的结果会被不断覆盖成最新值。

| 作业 | 统计口径 | 窗口 | 目标表（主键） |
|---|---|---|---|
| Report1 | 每天累计：pv、uv、会话数、最大/最小/平均会话时长 | 无窗口，按 dt 分组的无界聚合 | `rt_traffic_rpt1(dt)` |
| Report2 | 最近 10 分钟的 pv、uv、会话数，每 1 分钟更新 | `HOP(1 min 滑动, 10 min 窗口)` | `rt_traffic_rpt2(start_time,end_time)` |
| Report3 | 指定页面 page006/007/008 当天累计 pv、uv，每 10 分钟输出一次 | `CUMULATE(10 min 步长, 24 h 最大)` | `rt_traffic_rpt3(start_time,end_time,page_id)` |

细节：
- Report1 是两层聚合：内层按 `(dt, splitSessionId, guid)` 算每个会话的 pv 和时长，外层按 dt 汇总。无界聚合会产生回撤流，所以 sink 必须有主键。
- `count(if(eventId='pageLoad', 1, cast('' as int)))` 是计数技巧：不满足时返回 null，`count` 不计 null。
- Report2/3 在 DDL 里定义了事件时间 `rt AS to_timestamp_ltz(ts,3)` 和水位线 `rt - INTERVAL '0' SECONDS`，使用的是 Flink 1.13 起提供的窗口表值函数（Window TVF）。
- Report3 的类注释是从 Report2 复制过来的，描述不对，以代码为准。

`SqlHolder` 里还有 `TRAFFIC_AGG_USER_SESSION`、`TRAFFIC_DIM_ANA_01/02`（`grouping sets` 多维分析）、`Page_STAT_AGG`、`NEW_RETENTION_ANA` 等 SQL，代码里没有任何地方使用，是课堂上讲过的多维分析写法，可以当练习材料。

## 8. 订单实时分析

### 8.1 MallOrderItemCdcdDwsEtl：维度打宽

1. 两张 CDC 源表：`rtmk.oms_order_item`（主键 oid+pid，取单价、数量、创建时间）和 `rtmk.pms_product`（主键 pid，取品牌）。
2. `oms_order_item left join pms_product on pid`，这是两个 changelog 流的**常规 JOIN**，Flink 会把两边数据都存进状态，任意一边变化都会更新结果。
3. 结果写入 `upsert-kafka` 表 `dws-oms-order-wide`，主键 `(oid, pid)`。

### 8.2 MallOrderBrandTopnHour：每小时品牌 TopN

1. 用普通 `kafka` 连接器读 `dws-oms-order-wide`，`create_time` 做事件时间。
2. 过滤 `brand is not null`。
3. `TUMBLE(1 小时)` 窗口内按品牌 `sum(price * quantity)`。
4. `ROW_NUMBER() OVER(PARTITION BY window_start, window_end ORDER BY amt DESC)` 取前 N 名。注释写的是前 10，代码是 `rn <= 2`。
5. 写 MySQL `brand_order_topn_hour`。

写入端是 upsert-kafka，读取端却用普通 kafka 连接器，订单的更新会被当成新数据重复累加（见 08 文档）。

## 9. 广告曝光点击模式识别

文件：`etl/AdShowClickPatternRecognize.java`、测试 `src/test/java/CepTest.java`

需求：找出"曝光之后被点击"的广告，并拿到曝光时间和点击时间。用 Flink SQL 的 `MATCH_RECOGNIZE`（SQL 版的 CEP）：

```sql
MATCH_RECOGNIZE(
  PARTITION BY guid ORDER BY rt
  MEASURES A.ad_id AS ad_id, A.event_time AS show_time, B.event_time AS click_time
  ONE ROW PER MATCH
  AFTER MATCH SKIP TO NEXT ROW
  PATTERN(A C* B)
  DEFINE
    A AS A.event_id = 'adShow',
    B AS B.event_id = 'adClick' AND B.tracking_id = A.tracking_id,
    C AS NOT C.tracking_id = A.tracking_id
)
```

含义：A 是一次曝光；B 是 tracking_id 相同的点击；中间允许夹任意多个 tracking_id 不同的事件（C*）。`tracking_id` 把一次曝光和它对应的点击关联起来。`AFTER MATCH SKIP TO NEXT ROW` 让下一次匹配从 A 的下一行开始，避免漏掉重叠的曝光。

`MATCH_RECOGNIZE` 要求 `ORDER BY` 的第一个字段是时间属性，所以 DDL 里定义了 `rt` 和水位线。

`CepTest` 是更简单的版本：按 `(gid, adid)` 分区，匹配 `view` 后跟 `click`，中间不能有别的 view/click。

## 10. 学习要点

- `KeyedProcessFunction` + `MapState`/`ValueState` 做有状态计算，以及用状态做外部查询的缓存。
- 在 `open()` 里建外部连接，在 `close()` 里关闭。
- 侧输出流 `OutputTag` 的用法。
- DataStream 转 Table（`createTemporaryView` + `Schema.columnByExpression` 加计算列），一份数据写多个 sink。
- GUID 的设备-账号绑定权重模型。
- 把有状态逻辑中的纯计算（如 `updateBindWeights`、`parseProps`）抽成函数，用单元测试和性质测试验证。
- 会话切割和页面插值，这是流量分析里最难的部分。
- Window TVF：TUMBLE、HOP、CUMULATE；Top-N 写法；upsert 型 JDBC sink。
- CDC 双流常规 JOIN、upsert-kafka。
- `MATCH_RECOGNIZE` 模式匹配。
