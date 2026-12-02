# 07 技术预研代码

营销系统动工之前，课程先用小程序验证了几项关键技术。这些代码分布在两个地方：
- `tech-test` 模块（2022-08-12 前后）
- `realtime-marketing-engine` 的 `cn.doitedu.rtmk.tech_test` 包（2022-08-16 前后）

它们不参与正式流程，但每个都只演示一件事，适合在读 06 文档之前先跑一遍。

## 1. Groovy 动态编译与调用

**为什么要用 Groovy**：Java 是编译型语言，想在运行中加载一段新逻辑，要么自己调用编译器，要么提前编译好 class。Groovy 和 Java 语法几乎一样，`GroovyClassLoader.parseClass(源码字符串)` 能在运行时直接把源码编译成 `Class`。只要这个类实现了一个 Java 接口，就能强转成接口直接调用，没有反射开销。

| 文件 | 演示内容 |
|---|---|
| `tech-test/.../groovy/HelloWorld.groovy`、`Person.groovy`，`GroovyHello.java` | Java 直接调用编译期就存在的 Groovy 类 |
| `tech-test/.../GroovyTest.java` | 源码字符串 → `parseClass` → `GroovyObject.invokeMethod("方法名", 参数)` 反射式调用 |
| `tech-test/.../GroovyUtil.java` | 从文件或字符串加载 GroovyObject 的工具方法 |
| `tech-test/.../dynamic/DynamicCallTest.java` | 对比实验：从 MySQL 读类名，`Class.forName` 只能加载 classpath 上已有的类，不能加载新代码 |
| `engine/tech_test/groovytest/java/DynamicCallGroovy.java` | 从 MySQL 表 `t_dynamic_code` 读 Groovy 源码，编译后 `invokeMethod` 调用 |
| `engine/tech_test/groovytest/java/DynamicCallGroovy2.java` | 同上，但强转成 Java 接口 `Person` 直接调用，这就是营销引擎最终采用的方式 |
| `engine/tech_test/groovytest/groovy/`、`CallGroovy.java` | Groovy 类之间互相调用，Java 调用 Groovy |

## 2. 用 Groovy 写条件"状态机"

文件：`tech-test/.../groovy/ActionRuleCalc.groovy`、`IActionRuleCalc.java`、`ActionSeqCalcTest.java`、`ActionSeqCalcFlinkTest.java`

这是营销引擎行为序列条件的雏形：
- 规则参数：`{"ruleId":"r01","conditionId":"c01","eventSeq":["A","E","C"],"minCount":3,"maxCount":3}`。
- Redis 中 `ruleId:userId` 的 hash，field 是 conditionId，value 是 `{"seq":"AE","cnt":1,"cflag":0}`，`seq` 是已经完成的前缀，`cnt` 是完整序列的次数，`cflag=1` 表示已满足。
- 用一个 HashMap 模拟 Flink MapState，缓存"已满足"的结果，避免满足后还反复查 Redis。
- `ActionSeqCalcTest` 把一段事件流重复 1 万次，测一下性能；`ActionSeqCalcFlinkTest` 在 Flink `ProcessFunction` 里加载这个 Groovy 类处理 socket 输入。

注意 `seq` 用字符串长度当步骤号，所以这个版本只支持单字符事件名。正式版改成了在 Redis 里存数字步骤号。

## 3. bitmap 的序列化与注入

| 文件 | 演示内容 |
|---|---|
| `tech-test/.../HugeBitmapTest.java` | 1 亿个连续 id 的 RoaringBitmap 序列化后只有约 12MB（注释里的实测值 12513208 字节），并写进 MySQL `bm_test` 表 |
| `tech-test/.../utils/KafkaBitmapSerializer.java`、`ProduceBitmapUtil.java` | 自定义 Kafka 序列化器，把 bitmap 发到 Topic `bm-test` |
| `tech-test/.../utils/BitmapSchema.java`、`Utils.java` | Flink 侧的反序列化 Schema，从 `bm-test` 读回 bitmap |
| `tech-test/.../ProfileInjectTest.java` | 把 Kafka 里的 bitmap 广播出去，和 socket 事件流 connect，判断用户是否在人群中 |
| `engine/tech_test/bitmap_inject/_01_RulePublisher.java` | 模拟规则发布：人群 id 数组 → bitmap → 字节 → 插入 MySQL `rtmk_rule_def(rule_id, profile_users_bitmap)` |
| `_02_BitmapFromMySqlBytes.java` | 从 MySQL 读回字节，`deserialize(ByteBuffer.wrap(bytes))` 还原，验证 contains |
| `_03_FlinkCdcBitmapAndCall.java` | 用 Flink CDC 监听 `rtmk_rule_def`，拿到新规则就反序列化 bitmap |
| `_04_FlinkInjectRuleBimtapProcessEvents.java` | CDC 规则流广播 + 事件流 keyBy 后 connect，INSERT/UPDATE 放进广播状态，DELETE 删除 |

`_01` 到 `_04` 连起来，就是营销引擎"规则通过 CDC 注入、bitmap 随规则下发"的完整原型。从 Kafka 传 bitmap（`ProfileInjectTest`）到从 MySQL + CDC 传（`_04`）的变化，是因为规则还要带参数和代码，放数据库更方便管理，CDC 又能自动感知增删改。

## 4. Enjoy 模板引擎

| 文件 | 演示内容 |
|---|---|
| `engine/tech_test/enjoy_test/EnjoyHello.java` | `#for` 循环生成多行代码；用模板拼 Doris 查询 SQL |
| `manager/src/test/.../EnjoyHelloWorld.java` | Enjoy 基本语法：`#(变量)`、`#if/#else`、`#for` 和 `for.count`；最后一个示例就是次数条件 SQL 模板 |
| `engine/tech_test/enjoy_test/ConditionCalcTest.java`、`ConditionCalculator.groovy` | 用模板生成条件运算机。`ConditionCalculator.groovy` 是一份"渲染后应该长什么样"的手写样例：3 个条件分别算出 res0/res1/res2，再按表达式组合 |

`ConditionCalcTest` 读的是 `param_jsons/simpleCondition.json` 和 `groovy_templates/ConditionCalculator.template`，这两个文件不在仓库里，无法直接运行。

## 5. 其他

| 文件 | 内容 |
|---|---|
| `engine/tech_test/whole_test/publisher/SimpleRulePulishMoni.java` + `pojo/*` | 用注释列出规则发布的 4 个步骤（接收参数 → ES 圈人 → 找 Groovy 模型 → Doris 查历史写 Redis），代码只填了参数对象，是 06 文档里管理平台的设计草图 |
| `tech-test/.../JudgeStringIsNumeric.java` | 验证判断数字的正则 `\d+(.\d+)?`，管理平台圈人时用它决定是否转成数值比较。注意 `.` 没有转义，会匹配任意字符，比如 `13a5` 也会通过 |
| `rule_model_resources/.../template_test/*` | 渲染并加载模型 1、2 的运算机模板，用造好的事件调用测试。模板路径写死为 `D:\IdeaProjects\doe-data\...`，而且引用的是 `.template` 后缀，现在的模板文件是 `.enjoy`，需要改路径才能运行 |
| `rule_model_resources/src/test/.../EventCountConditionCalculatorTest.groovy` | 次数条件运算机的早期 Groovy 测试 |
