# Cornucopia Storage SDK 0.2.0

独立的 Java 21 嵌入式列存库，供 Java、Kotlin 或其他 JVM 程序读写 CST1。只有一个运行时依赖 `com.github.luben:zstd-jni:1.5.7-3`。本工程不依赖 APP、Platform、Spring、DuckDB 或 Parquet，没有业务类型、补数据、交易规则或路径管理。

## 构建

```powershell
.\gradlew.bat build runtimeBundle
```

测试用 JUnit。运行需要 `build/runtime` 下的 SDK 与 zstd-jni 两个 JAR。源码包在 `build/libs`。也可以用 `publishToMavenLocal` 在本机安装 `io.cornucopia:cornucopia-storage-sdk:0.2.0`。项目之间没有源码依赖。首次构建需能下载 Gradle 和 Maven 依赖。

## 生成本地拓展数据集

安装 JDK 21，下载并解压本项目。在项目根目录打开 PowerShell，把第二条命令末尾的路径换成「量化数据 → 本地拓展」顶部复制的目录。

```powershell
.\gradlew.bat runtimeBundle
java -cp "build/runtime/*" examples/LocalDataset.java "D:\data\extensions"
```

[LocalDataset.java](examples/LocalDataset.java) 会生成 `extensions/demo_flow/trade_date=2026-12-25/data.cst`，已有文件不会被覆盖。点击「刷新目录」即可预览。示例使用模拟数据。

换成自己的数据时，每个交易日写一个文件。用证券代码作键，按数据可见时间升序调用 `append`，最后调用 `commit()`。排序列必须是 `ts`（`TIMESTAMP_NS`）。按策略时钟原样编码，例如 09:30:03 直接按 09:30:03 写入，不做时区换算。

在证券策略回调里，按数据集文件夹名、证券代码和字段名取数。

```kotlin
val code = "USHA600000"
val rows = context.market.getLocalData("demo_flow", listOf(code), listOf("net_cents"))
val cents = rows[code]?.lastOrNull()?.get("net_cents") as? Long
```

默认精确匹配策略当前时点。2026-12-25 09:30:03 返回 1200 分，09:30:06 返回 -350 分，未匹配时 `cents` 为 `null`。传入 `start` 和 `end`（`LocalDateTime`）可查闭区间，最晚读到当前时点。

## 最小例子

```java
import io.cornucopia.storage.ColumnReader;
import io.cornucopia.storage.ColumnWriter;
import io.cornucopia.storage.Schema;
import io.cornucopia.storage.StorageStats;
import io.cornucopia.storage.Vector;
import java.nio.file.Path;
import java.util.List;

class Example {
    public static void main(String[] args) throws Exception {
        var file = Path.of(args[0]); // 新路径
        var schema = new Schema(List.of(
            new Schema.Field("offset", Schema.Type.INT64, false, 0),
            new Schema.Field("value", Schema.Type.FLOAT64, false, 1)
        ), 0, 512);
        try (var writer = ColumnWriter.create(file, schema, 6)) {
            writer.append("a", new Vector(new long[]{10, 20, 20, 40}),
                          Vector.doubles(1.25, 2.25, 2.50, 4.00));
            writer.commit();
        }
        try (var reader = new ColumnReader(file, 8L << 20)) {
            int value = reader.schema().column("value");
            var hits = reader.lookupMany(new String[]{"a", "b"}, 25,
                ColumnReader.Match.FLOOR, ColumnReader.Tie.LAST, value);
            System.out.println(hits[0].values()[0]); // 2.5
            System.out.println(hits[1]);             // null
            reader.range("a", 20, 40, (base, from, to, columns) -> {
                for (int i = from; i < to; i++) {
                    System.out.println((base+i) + " " + Double.longBitsToDouble(columns[0].words()[i]));
                }
                return true;
            }, value);
            reader.verify();
        }
    }
}
```

## 接口约定

| 入口 | 约定 |
|---|---|
| `Schema(fields, orderColumn, pageRows)` | 1 至 512 列，列名唯一，列号从 0 开始。分组从 0 连续编号，至多 256 组。同组一起解压。每页 1 至 65,536 行。排序列取整数或纳秒时间，-1 关闭排序索引。 |
| `ColumnWriter.create / openAppend` | 新建拒绝覆盖。追加沿用文件内的 Schema，压缩级别 1 至 19。单写者，调用方串行使用。 |
| `append(key, columns...)` | 一次给齐所有列，同一键可分批追加，批次允许空行。排序列必须非空且跨批、跨提交单调不降，允许重复值。每个批次单独分页，宜合批写入。 |
| `flush / commit / close` | flush 只刷数据，commit 显式提交并返回已提交字节边界。close 放弃未提交尾部。写入异常后关闭并重新打开确认提交边界。 |
| `ColumnReader(path, cacheBytes)` | 每个读者只看打开时可见的已提交段，可以多线程共享。要看后续提交需重开。0 关闭缓存。请等所有调用结束后再 close。 |
| `keys / stats / schema / committedBytes` | 枚举键、行页数、最小最大索引值、字段定义、提交边界。索引范围为空时返回 null。 |
| `seek(key, target, match, tie)` | EXACT 精确，FLOOR 取不超过目标的最大值，CEILING 取不小于目标的最小值。相同值可取 FIRST 或 LAST。返回键内行号，未命中返回 -1。 |
| `readAt / lookupMany` | 读取指定行或按键数组批量定位，输出列顺序等于投影顺序。批查保留输入顺序和重复键，缺失位置返回 null。 |
| `readPage / range` | 页号从 0 起。范围按排序值双端包含。回调的 base 是页首行号，向量仅消费 [from,to)，返回 false 提前停止。未给投影时取全部列。除 seek 和批查外，未知键抛出 NoSuchElementException。 |
| `metrics / verify` | 前者给出数据块解码次数、读取的压缩字节、命中数和估算缓存大小。后者全扫已提交数据，检查 CRC、类型、顺序与页边界。 |

`Vector` 是列批次。写入只在 append 调用期间借用输入数组。读出的数组归调用者所有，修改投影结果不影响缓存。空值用可选 `byte[] valid` 表示，0 为空、1 为有效，null 数组表示全有效。空格位的底层字节无业务含义。

| Type | 向量表示 |
|---|---|
| BOOLEAN / INT16 / INT32 / INT64 / TIMESTAMP_NS | long 数组。布尔只能是 0 或 1，时间只存有符号纳秒数，无时区转换。 |
| FLOAT64 | IEEE 754 原始 64 位，用 `Vector.doubles(...)` 生成。读取原始位可保留负零及 NaN 载荷。 |
| UTF8 | words 放字典下标，dictionary 放字符串。字典按页重排，下标不能跨页复用。 |
| DECIMAL128 | words 与 upper 分别为二进制补码低 64 位和高 64 位。精度 1 至 38，scale 在 0 到精度之间。 |

## 0.2.0 局部修改、补录和回收

所有修改均由一个写入器按顺序完成。同一次提交内后续调用能看见前面的修改。多次修改可以放在同一个 commit 中，减少刷盘次数和重开索引的开销。即使合并提交，每次修改产生的数据页仍会写入，尽量把相邻行合成一个范围操作。

| 入口 | 行为 |
|---|---|
| `writer.replaceKey(key, columns...)` | 新建或完整覆盖一个键。允许无序表，空批次保留空键。 |
| `writer.replaceRange(key, low, high, columns...)` | 替换闭区间内的所有旧行，返回移除行数。空缺可直接插入，返回 0。新数据须提供所有列，排序值须升序且落在区间内。 |
| `writer.deleteRange(key, low, high)` | 删除闭区间内的所有行，返回移除行数。未命中返回 0，删光保留空键。 |
| `writer.deleteKey(key)` | 删除键本身及全部数据。存在返回 true，不存在返回 false。 |
| `reader.storageStats()` | 读取当前已提交快照的文件长度、有效与失效数据字节、元数据字节、提交数、键数、页数和行数。 |
| `ColumnWriter.compact(path)` | 静态方法。在同目录临时文件中按键复制有效压缩块，核对 CRC 并重建索引，成功后原子替换并返回新统计。 |

范围操作要求键已存在且配置排序列，未知键抛 NoSuchElementException。上下界均包含，范围中的重复值全部被替换。修正同一排序值中的某一行时，由调用方传入该值下应保留的全部记录。单独 append 相同时间不会覆盖原记录。范围外的数据保持原有顺序。SDK 不推断缺失、业务主键和记录优先级。

下面接最小例子的文件，将两个相同排序值的行一起更新，同时补上 30 处的空缺。异常时不要继续提交本批，关闭写入器即可放弃未提交操作。

```java
try (var writer = ColumnWriter.openAppend(file, 6)) {
    writer.replaceRange("a", 20, 20, new Vector(new long[]{20, 20}), Vector.doubles(2.25, 2.75));
    writer.replaceRange("a", 30, 30, new Vector(new long[]{30}), Vector.doubles(3.00));
    writer.commit();
}
try (var reader = new ColumnReader(file, 0)) {
    System.out.println(reader.storageStats());
}
// 由调用方选择维护时机。先关闭写入器和读者。
StorageStats after = ColumnWriter.compact(file);
```

### 存储与兼容

- 0.2.0 可打开 0.1.0 的 CST1 文件。新写入的页替换与整键删除在提交索引里使用负操作码，旧版会拒绝这些操作。先升级所有读写者再修改文件。整理后仅保留普通追加记录。外部指纹、长度及行数清单由调用方重新核对和发布，SDK 不写清单。
- 每次编辑在文件尾追加新数据和索引变更。范围查找只定位本键受影响的页，按需解压首尾的残留行。整键替换不需要读取旧页。旧帧不会原地覆盖。读者打开时回放各次索引变更，得到当前页表。查询不会再逐条追溯历史。大量小提交会增加打开时间，建议复用读者。
- `committedBytes = liveDataBytes + obsoleteDataBytes + metadataBytes`。统计为已提交快照的逻辑字节，元数据含文件头、所有提交指针和压缩索引。失效比例只统计失效数据本身，历史索引也可通过整理回收。实际回收字节以整理前后长度差为准。整理不合并仍然有效的小页，不重新压缩有效数据。
- 整理需额外空间容纳一份有效数据和新索引，建议预留当前文件大小再留余量。不自动触发，调用方结合失效比例、提交数和重新打开的耗时选择时机。Windows 请先关闭全部读写者，维护时暂停新读写。存在写锁、校验损坏、无法原子替换或目标被占用时操作报错，不回退到非原子替换。
- 同目录的 `文件名.compacting` 是整理期间的保留路径，存在时 SDK 拒绝打开新的原文件写入器。异常中断如留下临时文件，先确认无整理任务且原件可验证，再将残留文件移出该路径。不要直接将临时文件当成已提交版本。维护时只使用文件的唯一真实路径，不使用硬链接别名或其他程序改写文件。删除是逻辑删除，不能作为安全擦除使用。

## 文件与故障边界

- 一个 CST1 文件包含版本、列定义和每次提交的数据与索引。以键查页表，按页最大值二分定位，再在页内二分。按需解压列组，缓存按解码后估算字节进行 LRU 淘汰。预算不包括索引、运行时、返回数组或临时解压工作区。全列读页绕过点查缓存。
- 整数采用差分、ZigZag 和字节分平面。浮点只在整页逐位可还原时采用定点变换，其他页面保留原始位。字典、有效位和数值一起分组压缩。Zstd 无收益时直接存未压缩块。
- 文件头、提交指针、索引和数据块各带 CRC32C。单个未压缩列组块及每次提交的未压缩索引分别不超过 64 MiB。元数据采用大端序，字符串使用 Java writeUTF 的 modified UTF-8，单个字段名、键或字典值编码后至多 65,535 字节。
- 每段先预留 24 字节全零指针，写完数据与索引并刷盘，再发布指针并刷盘。读者停在全零指针。重开追加会截掉未提交尾部。非零指针截断或校验错误会报错。全零损坏或整段消失可能与未提交相同，完整性要求高时请在外部记录已提交长度和文件指纹，再打开核对。
- 限本地可信输入。尚无跨文件事务、在线改 Schema、自动整理、通用 SQL、跨版本升级承诺或断电耐久性认证。错误时由调用方处理。SDK 不判定业务数据是否齐全，不自动补值或回退。
