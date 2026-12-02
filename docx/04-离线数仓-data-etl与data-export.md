# 04 离线数仓与画像导出：data-etl / data-export

## 1. 模块概况

**data-etl**：Scala 2.12.12 + Spark 3.1.2（spark-sql、spark-hive），另有 GeoHash 1.4.0、hutool、httpclient、hbase-mapreduce 2.4.8、ES high-level client 7.17.5、Akka 2.6.19。Scala 源码放在 `src/main/java` 下，Akka 示例在 `src/main/scala`。

**data-export**：Scala 2.11.12 + Spark 2.3.0 + elasticsearch-hadoop 7.17.5，负责把 Hive 里的画像标签写到 ES。

所有 Spark 程序都 `enableHiveSupport()`，通过 `src/main/resources/hive-site.xml` 连接 `thrift://doitedu:9083`。大部分程序把日期写死成 `2022-07-16`。

文件分组：

| 包 / 目录 | 文件 | 主题 |
|---|---|---|
| `etl` | `GeoHashDimTableBuilder` | 地域维表 |
| `etl` | `MallApplogOds2DwdStep3` | DWD 明细（地域集成） |
| `utils` | `GaodeGpsUtil` | 未知 GPS 补全 |
| `etl` | `AppTrafficFactTableBuilder` + `utils/PageContributeUtil` | 流量事实表、页面贡献量 |
| `etl` | `MallAppUserActionBitMapBuilder` | 活跃 bitmap |
| `etl` | `MallUserRetentionRPT_A` | 留存报表 |
| `etl` | `MallEventAttribute` + `utils/EventAttrUtil` | 事件归因 |
| `profile` | `LoadUserIds`、`BulkloadDemo`、`UserProfileBulkLoadTest` | 用户表、HBase bulkload |
| `utils` | `EsJavaClient` | ES 查询示例 |
| data-export | `HiveTags2Es`、`EsSpark` | 画像导入 ES |
| 其他 | `MallShotStatistic`、`Test`、`TreeTest`、Akka、`RoaringBitmapTest` | 练习和演示 |

## 2. 地域维度：GeoHash

### 2.1 为什么用 GeoHash

日志里只有经纬度，分析时需要省市区。逐条调用地图 API 太慢也太贵。GeoHash 把经纬度编码成一个字符串，**相近的点有相同的前缀**，精度由长度决定。代码统一用 5 位（`Functions.scala`，`geoHashStringWithCharacterPrecision(lat, lng, 5)`），一个格子约 4.9km × 4.9km。

做法是：提前把"geohash → 省市区"算成一张维表，日志只要算出自己的 geohash，和维表做等值 JOIN 就能拿到地域。

### 2.2 GeoHashDimTableBuilder：构建维表

输入：MySQL `realtimedw.t_md_areas`，一张带 `ID`、`PARENTID`、`LEVEL`、`AREANAME`、`BD09_LAT`、`BD09_LNG` 的行政区划表。

SQL 逻辑（第 29~60 行）：
1. 取 `LEVEL=4` 且有坐标的记录作为 `lv4`，通过 `PARENTID` 依次自关联出 `lv3`（区县）、`lv2`（市）、`lv1`（省）。
2. 用 UDF `geo(lat, lng)` 把 lv4 的坐标转成 geohash。
3. 同一个 geohash 可能对应多个乡镇，用 `row_number() over(partition by geohash order by province)` 只保留一条。
4. `insert overwrite table dim.geohash_area`。

### 2.3 MallApplogOds2DwdStep3：DWD 层地域集成

1. `tmp.app_log_ods2dwd_step2`（前两步清洗的结果，仓库中没有）`left join dim.geohash_area`，关联条件 `geo(a.latitude,a.longitude)=b.geohash`。
2. 结果写入 `dwd.doitedu_mall_app_events partition(dt=...)`。日期可以通过 `args(0)` 传入。
3. **侧输出**：关联不上的（`province is null`）经纬度去重后写到 `hdfs://doitedu:8020/unknown-gps/${dt}`。

### 2.4 GaodeGpsUtil：补全未知 GPS

1. 从环境变量 `AMAP_KEY` 读取高德 Web 服务 API key（第 24 行）。没有设置或为空白时，在创建 HDFS 客户端和发出任何 HTTP 请求之前抛出 `IllegalStateException`。设置方法见 02 文档第 4 节。
2. 遍历 HDFS `/unknown-gps/2022-07-16/` 下的文件（跳过 `_SUCCESS`）。
3. 对每个 `lat,lng` 调用高德逆地理编码接口 `restapi.amap.com/v3/geocode/regeo`，注意高德要求参数顺序是 `经度,纬度`（第 61 行）。
4. `status == 1` 时解析出 `province`、`city`、`district`，以 `geohash,省,市,区` 的格式写到 `/unknown-gps-know/2022-07-16/res.txt`。

这个类以前把 key 直接写在请求 URL 里。源码已经不含 key，但旧 key 仍保留在 git 历史中，需要 key 的所有者到高德开放平台控制台作废，再重新申请。

这个结果可以追加进 `dim.geohash_area`，下次这些格子就能直接关联上。这是"维表 + 侧输出 + 异步补全"的闭环思路，实时数仓里也用了同样的模式（见 05 文档）。

## 3. 流量事实表与页面贡献量

文件：`AppTrafficFactTableBuilder.scala`、`utils/PageContributeUtil.scala`

### 3.1 输入

`dwd.doitedu_mall_app_events` 中 `event_id = 'PAGELOAD'` 的事件，取 `properties['pageId']`、`properties['referPage']`，再 `left join dws.doitedu_mall_app_aggr_session` 拿到会话结束时间 `session_endtime`。

### 3.2 计算（按 guid + session_id 分组，在 RDD 里逐组处理）

1. **pv**：组内按 page_id 计数。
2. **停留时长**：组内按时间排序，每个页面的停留时长 = 下一个页面的时间 - 本页时间；最后一个页面用 `session_endtime - 本页时间`。同一页面多次访问时累加。
3. **贡献量**：把这次会话的页面访问记录建成一棵树，再在树上算。

### 3.3 访问树与贡献量

每条访问记录是 `(页面, 来源页)`。第一条记录作为根，之后的每条记录挂到"来源页"节点下面。`findAndAppend` 先递归搜索子节点（`children.reverse`，即先搜最近挂上去的分支），都没找到才判断自己是不是来源页。这样同一个页面出现多次时，会挂到**最近一次**访问的那个节点上，符合用户真实的点击路径。

以 `PageContributeUtil.main` 的测试数据 `a,1|b,a|d,b|e,b|c,a|a,c|x,a` 为例，建出的树是：

```text
a
├── b
│   ├── d
│   └── e
└── c
    └── a
        └── x
```

- **直接贡献量**（`calcDirectContributePv`）：本页面直接带来的下一跳 pv，也就是子节点个数。a(根)=2，b=2，c=1，a(c下)=1，d/e/x=0。
- **总贡献量**（`calcWholeContributePv`）：本页面带来的整棵子树的 pv，等于子节点个数加上各子节点的总贡献量。a(根)=6，b=2，c=2，a(c下)=1。

同一 page_id 在一棵树里出现多次时，结果按 page_id 求和，所以页面 a 的总贡献量是 6+1=7，直接贡献量是 2+1=3。

### 3.4 输出

`ResultBean(dt, guid, session_id, page_id, pv_cnt, page_staytime, pv_contribute_d, pv_contribute_w)` 写入 `dws.doitedu_mall_app_traffic_aggr_usp`，按 dt 分区。

`TreeTest.scala` 是同一算法的早期练习版本。

## 4. 用户活跃 bitmap

文件：`MallAppUserActionBitMapBuilder.scala`

### 4.1 背景

数仓里原本用"活跃区间记录表" `dws.doitedu_mall_app_user_actrang` 记录用户活跃，每行是 `(guid, range_start_dt, range_end_dt)`，表示用户在这段日期内连续活跃，`9999-12-31` 表示至今仍活跃。区间表查"某天是否活跃"要扫描所有区间，这里改用 bitmap：**第 N 位为 1 表示用户在"基准日 + N 天"活跃**。

### 4.2 实现

1. UDF `gen_bitmap(start, end)`：用 `RoaringBitmap.bitmapOf(start to end)` 生成一个区间的 bitmap，序列化成字节数组。start/end 是 `datediff(日期, '2000-01-01')`，即基准日是 2000-01-01。
2. UDF `or_merge_bitmap(array<binary>)`：把同一用户所有区间的 bitmap 反序列化后做 OR 合并，再序列化。
3. SQL：先按 guid `collect_list(bm)` 合并，再 join 出首次登录日 `min(range_start_dt)`，写入 `dws.doitedu_mall_app_user_active_bm`。

RoaringBitmap 的优点是稀疏时压缩率高，`contains(x)` 判断某天是否活跃、`contains(a, b)` 判断一段时间是否连续活跃都很快。`src/test/java/RoaringBitmapTest.scala` 演示了这些用法，但它的基准日用的是 2010-01-01，和正式代码的 2000-01-01 不同，读的时候注意。

## 5. 留存分析

文件：`MallUserRetentionRPT_A.scala`

用内存里的测试数据模拟活跃区间表，统计 5~7 月新用户的次日、3 日、7 日留存：

1. 求每个用户的真实首登日 `min(range_start_dt)`，只保留首登日在 2022-05-01 ~ 2022-07-31 的用户。
2. 只保留起点不晚于 07-31 的区间，终点超过 07-31 的截断到 07-31。
3. 按用户 `collect_list` 成 `["start:end", ...]`。
4. UDF `retention_judge(区间列表, 目标日期)`：目标日期落在任一区间内就返回 1。对每个用户算 `首登日+1/+3/+7` 三个标记。
5. 关联 `dim.visitor_common_attr` 的拉链表（`'2022-07-16' between start_dt and end_dt` 取当时有效的版本）拿设备型号。
6. 按 `month(first_login_dt), device_type` 汇总留存数和留存率，`show` 打印。

学习点：区间表 + UDF 判断留存；拉链表的取数方式；截断跨统计范围的区间。

## 6. 事件归因

文件：`MallEventAttribute.scala`、`utils/EventAttrUtil.scala`

**问题**：用户最终做了目标事件 e1（比如下单），之前的 e2/e3/e4（比如看广告、搜索）各贡献了多少？

### 6.1 切分行为序列

SQL 的关键是这一句（第 52 行）：

```sql
sum(flag) over(partition by guid order by event_time rows between unbounded preceding and current row) - flag as flag2
```

`flag` 在目标事件 e1 上为 1，其他为 0。累加和减去自身的 flag，效果是：**每个 e1 和它前面的那段事件拿到同一个 flag2**。例如事件序列 `e3 e2 e1 e4 e1`：

| 事件 | e3 | e2 | e1 | e4 | e1 |
|---|---|---|---|---|---|
| flag | 0 | 0 | 1 | 0 | 1 |
| 累加 | 0 | 0 | 1 | 1 | 2 |
| flag2 | 0 | 0 | 0 | 1 | 1 |

按 `guid, flag2` 分组，得到 `[e3,e2,e1]`、`[e4,e1]` 两段，每段以 e1 结尾。`having array_contains(..., 'e1')` 去掉末尾还没转化的那一段。

### 6.2 三种归因算法

在 `EventAttrUtil` 中，输入一段序列，最后一个元素是目标事件本身：

| 算法 | 规则 | `[e3,e2,e3,e2,e1]` 的结果 |
|---|---|---|
| 首次触点 | 第一个事件拿 100% | e3: 1.0 |
| 末次触点 | 目标事件前一个事件拿 100% | e2: 1.0 |
| 线性归因 | 目标事件之前的每个事件平分，同名事件权重相加 | e3: 0.5，e2: 0.5 |

结果只 `show` 打印，没有落表。注意 `collect_list` 在 Spark 里不保证顺序，严格来说分组后要按时间重新排序。

## 7. 用户画像相关

### 7.1 LoadUserIds

从 HDFS `/userid/` 读 JSON，取 `account`，随机生成一个 2022-08 的注册时间，`row_number()` 生成自增 id，追加写入 MySQL `rtmk.ums_member`。这张表就是实时数仓 GUID 生成时查询的会员表。

### 7.2 HBase BulkLoad（整个文件被注释掉了）

`BulkloadDemo.scala`、`UserProfileBulkLoadTest.scala` 演示了用 Spark 生成 HFile 再 bulkload 进 HBase 的标准做法：
1. 数据转成 `(ImmutableBytesWritable, KeyValue)`。
2. **必须按 rowkey、列族、列名排序**，HFile 要求有序。
3. `HFileOutputFormat2.configureIncrementalLoad` 配置 job，`saveAsNewAPIHadoopFile` 输出 HFile。
4. `BulkLoadHFiles.create(conf).bulkLoad(...)` 把文件移进 HBase。

`BulkloadDemo` 把 `dim.geohash_area` 导入 HBase 表 `dim_geo_area`（`f:q` = `省,市,区`），这正是实时数仓 `GeoHashAreaQueryFunction` 读的表。`UserProfileBulkLoadTest` 通过 `user_profile_tags_bulkload.properties` 配置要导入的 Hive 表和字段，把画像标签导入 `doitedu_user_profile_tags`。

### 7.3 画像导入 ES（data-export）

`HiveTags2Es.scala`：读 `test.user_profile_test where dt='2022-08-17'`，每行转成 `Map(guid, tg01, tg02, tg03, tg04)`，`saveToEs("doeusers/", Map("es.mapping.id" -> "guid"))`。用 guid 做文档 id，重复导入是覆盖而不是新增。

`EsSpark.scala` 是同样写法的内存数据示例，能看出标签的含义：tg01、tg02 是数值，tg03 是人群类型文本（如"白富美"），tg04 是兴趣关键词数组（如"汽车保养"），tg05 是性别。

ES 适合画像查询，因为它同时支持数值范围查询（`tg01 > 3`）和文本分词匹配（`tg04` 包含"汽车"）。`EsJavaClient.java` 演示了 term、match、range 和 bool 组合查询，营销管理平台的圈人逻辑就是在这个基础上写的。

## 8. 其他练习代码

| 文件 | 内容 |
|---|---|
| `MallShotStatistic.scala` | 读 `default.dol_test1` 按性别汇总写 `default.dol_test2`，日期从参数传入。名字里的 dol 应该是 DolphinScheduler 调度测试 |
| `Test.scala` | RDD 练习：每个 ip 每小时访问最多的前 100 个域名 |
| `scala/akka/demo1` | 本地两个 Actor 互发消息 |
| `scala/akka/demo2` | Akka Remote（artery）的客户端/服务端通信，用来理解 Spark/Flink 早期的 RPC 底层 |

## 9. 学习要点

- 用 GeoHash 维表代替逐条调接口，以及"关联不上 → 侧输出 → 异步补全 → 回灌维表"的闭环。
- RDD `groupBy` 后在组内做复杂计算（停留时长、树形贡献量）。
- 用 RoaringBitmap 存储"某天是否活跃"，以及 Spark UDF 处理二进制列。
- 窗口函数 `sum() over()` 切分行为序列的技巧。
- 拉链表的查询方式。
- HBase bulkload 的排序要求，ES 写入时指定 `es.mapping.id`。
