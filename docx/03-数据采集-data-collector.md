# 03 数据采集：data-collector

这个模块解决"数据怎么进入数仓"的问题，分三部分：

| 包 | 内容 |
|---|---|
| `cn.doitedu.datacollect.flume` | Flume 自定义拦截器，用于日志采集 |
| `cn.dotiedu.datacollect.cdc` | Flink CDC 读取 MySQL 业务库（包名 `dotiedu` 是 `doitedu` 的拼写错误） |
| `cn.doitedu.datacollect.doris` | Flink 写 Doris 的连接器测试 |

依赖：Flink 1.14.4（Java/Streaming/Table Planner/Clients/JSON/CSV/Kafka/JDBC 连接器）、Flume 1.9.0（provided）、MySQL 驱动 8.0.27、lib 目录下的 mysql-cdc 和 doris 连接器 jar。

## 1. Flume 拦截器

### 1.1 拦截器是什么

Flume 的数据流是 `Source → Channel → Sink`。拦截器挂在 Source 上，每条数据（Event，由 headers 和 body 组成）进入 Channel 之前都会经过拦截器，可以修改、丢弃数据或给它加 header。

写一个拦截器要实现 `org.apache.flume.interceptor.Interceptor` 接口的 4 个方法：

| 方法 | 调用时机 |
|---|---|
| `initialize()` | 拦截器实例化后调用一次，适合建连接 |
| `intercept(Event)` | 逐条处理 |
| `intercept(List<Event>)` | 批量处理，这里的实现都是循环调用单条方法 |
| `close()` | 退出前清理资源 |

另外必须提供一个实现 `Interceptor.Builder` 的静态内部类。Flume 不会直接 new 拦截器，而是先通过配置文件里写的 Builder 类名反射出 Builder，调用 `configure(Context)` 把配置参数传进去，再调用 `build()` 得到拦截器实例。所以拦截器的参数都是在 Builder 里从 `Context` 读取的。

### 1.2 TimestampExtractInterceptor（时间戳抽取）

文件：`flume/TimestampExtractInterceptor.java`

做的事：
1. 给每个 Event 加 header `cs`，值是随机的 `0` 或 `1`（第 39 行）。下游可以用多路复用 Channel Selector 按 `cs` 把数据分到两个 Channel，实现负载均衡。
2. 把 body 当 JSON 解析，取出配置项 `time.field` 指定的字段（例如 `timeStamp`），写入 header `timestamp`（第 48~51 行）。
3. 解析失败时 `timestamp` 设为 `"0"`。

为什么要这么做：HDFS Sink 用 `%Y-%m-%d` 这类转义符按日期建目录时，默认读的就是 header 里的 `timestamp`。不加这个拦截器，Flume 会按"采集时刻"分目录，跨零点的日志会被分到第二天，导致"数据漂移"。把日志自身的事件时间放进 header，就能按事件时间分区。

`TestOrderTimestampExtractInterceptor.java` 是同样逻辑的副本，Builder 名字也一样，用于订单测试。

### 1.3 DesensitizationInterceptor（字段脱敏）

文件：`flume/DesensitizationInterceptor.java`

要脱敏的字段名通过配置项 `desensitive.field` 指定（第 85 行），拦截器把 JSON 中该字段的值替换成它的 MD5（第 41 行，`DigestUtils.md5Hex`）。字段名可配，所以同一个拦截器可以用于账号、手机号等不同字段。

注意：MD5 不加盐时，手机号这类取值空间小的数据可以被穷举还原，严格意义上只是"去标识化"。

## 2. Flink CDC

CDC（Change Data Capture）指捕获数据库的变更。Flink CDC 的 mysql-cdc 连接器伪装成 MySQL 从库读取 binlog，先做一次全量快照，然后持续读增量，把每条变更变成带 `RowKind`（INSERT / UPDATE_BEFORE / UPDATE_AFTER / DELETE）的数据。

### 2.1 FlinkCdcTest

文件：`cdc/FlinkCdcTest.java`

1. 用 Flink SQL 建一张 `'connector' = 'mysql-cdc'` 的表，对应 `flinktest.flink_score`。
2. 用 `metadata from 'table_name'` / `'database_name'` 取出变更来源的库名表名（第 30~31 行），多表同步时可以区分来源。
3. 用 `row_number() over(partition by gender order by score desc)` 实时求每种性别成绩前 2 名（第 48~61 行）。

要理解的点：源表一直在变，Flink 的 TopN 会不断撤回旧结果、发出新结果，`print()` 打印时能看到 `+I`、`-U`、`+U`、`-D` 等符号。

### 2.2 TestOrderSync2Kafka

文件：`cdc/TestOrderSync2Kafka.java`

把业务库 `flinktest.test_order` 订单表实时同步到 Kafka `test-order`：

- 源表：mysql-cdc 连接器，取了元数据 `table_name`。
- 目标表：`'connector' = 'upsert-kafka'`。upsert-kafka 要求定义主键，主键字段写入 Kafka 消息的 key，删除操作写成 value 为 null 的墓碑消息。
- `'key.fields-prefix'='x_'` + `'value.fields-include' = 'EXCEPT_KEY'`：表里用 `x_id`、`x_tbname` 两个带前缀的字段做 key，写入 Kafka 时前缀会被去掉，value 中不重复包含 key 字段。
- 插入时额外算了 `modify_time_long = unix_timestamp(cast(modify_time as string))*1000`，方便下游用毫秒时间戳。

## 3. Doris 连接器

### 3.1 DorisConnectorTest

文件：`doris/DorisConnectorTest.java`

从 `localhost:4444` 的 socket 读 `id,age,name` 格式的文本，转成 `Stu` 对象，注册成临时视图，再 `insert into` 一张 `'connector' = 'doris'` 的表（目标 `doit31.stu`）。

Doris 连接器的关键参数：

| 参数 | 含义 |
|---|---|
| `fenodes` | FE 的 HTTP 地址，连接器通过 Stream Load 写入 |
| `table.identifier` | `库.表` |
| `sink.label-prefix` | Stream Load 的 label 前缀。Doris 按 label 去重，配合 checkpoint 实现精确一次 |

所以这几个程序都开了 `enableCheckpointing(2000, EXACTLY_ONCE)`：Doris sink 在 checkpoint 时才提交数据，不开 checkpoint 数据不会写进去。

### 3.2 MysqlFlinkcdc2Doris

文件：`doris/MysqlFlinkcdc2Doris.java`

把 `flinktest.flink_score` 通过 CDC 同步到 Doris 的 `doit31.stu_score`。目标表在 Doris 中是 `unique key(id)` 模型，同主键的新数据覆盖旧数据，正好承接 CDC 的更新。

注意它没有调用 `env.execute()`。`executeSql("insert ...")` 会自己提交一个作业，纯 SQL 的程序不需要再调用 `env.execute()`。`DorisConnectorTest` 在 `executeSql(insert)` 之后又调用了 `env.execute()`，这一句会再提交一次 DataStream 侧的拓扑，不是必须的，可以自己试试去掉后的效果。

## 4. 学习要点

- Flume 拦截器的 Builder 模式，以及 `timestamp` header 和 HDFS Sink 按事件时间分区的关系。
- Flink CDC 的全量 + 增量机制、`RowKind`、元数据列。
- upsert-kafka 与普通 kafka 连接器的区别：前者理解 changelog（主键、墓碑），后者只追加。
- Doris 连接器依赖 checkpoint 提交，label 前缀用于去重。
