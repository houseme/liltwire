# liltwire-tables 游戏配置表

[English](README.md) · [工作区](../../README.zh-CN.md) · [源码](src/lib.rs) · [CLI](../../tools/liltwire-cli/README.zh-CN.md)

在构建阶段把策划表编译为带校验的二进制文件，加载时一次建好索引，在游戏模拟的两个 tick 之间发布新版本。道具定义、怪物属性等以读取为主的数据都可以使用这套接口。

## 选择构建方式

| 使用方 | 特性 | 可用功能 |
| --- | --- | --- |
| 游戏服务器 | 默认不启用可选特性 | 创建表、读写二进制工作簿、建立键索引、暂存版本、计算文件指纹 |
| 离线构建工具 | `formats` | 额外支持导入 CSV 和工作簿、导出 CSV 与 XLSX。CLI 已开启此特性 |
| 生成的游戏 | 通过 `liltwire_app::tables` | 直接从应用 crate 使用运行时类型 |

[清单](Cargo.toml) 从工作区继承 Rust 版本和依赖。文件操作、表格解析、压缩和建索引都使用同步 API，建议在服务启动前或阻塞工作线程中执行。默认库的运行时依赖不含电子表格解析器。

## 转换和查询示例

在仓库根目录的同一个 POSIX shell 中执行下列命令。输出路径必须是新文件，使用临时目录可以避免重名。安装 CLI 后可以把 `cargo +stable run --locked -p liltwire-cli --` 换成 `liltwire`。

```sh
out=$(mktemp -d)
cargo +stable run --locked -p liltwire-cli -- table pack crates/liltwire-tables/examples/items.csv "$out/items.bin" --compression auto
cargo +stable run --locked -p liltwire-cli -- table inspect "$out/items.bin"
cargo +stable run --locked -p liltwire-cli -- table get "$out/items.bin" items id 001 health
cargo +stable run --locked -p liltwire-tables --no-default-features --example lookup -- "$out/items.bin"
cargo +stable run --locked -p liltwire-cli -- table export "$out/items.bin" "$out/items.xlsx"
cargo +stable run --locked -p liltwire-cli -- table export "$out/items.bin" "$out/items.csv" --sheet items
```

[items.csv](examples/items.csv) 会生成名为 `items` 的工作表，含 3 行数据、4 列。`get` 命令输出 `50`。[查询示例](examples/lookup.rs) 会打印编号为 `001` 和 `003` 的道具，分别回复 50 和 300 点生命值。多张工作表可编入同一份二进制文件。若已有包含 `Monsters` 工作表的 Excel 97–2003 文件，可以使用以下命令。

```sh
liltwire table pack monsters.xls monsters.bin --compression auto
liltwire table get monsters.bin Monsters id 1001 hp
```

## 加载数据并建立索引

将上一步生成的 `items.bin` 路径传给以下函数。在生成的游戏中，将导入路径中的 `liltwire_tables` 改成 `liltwire_app::tables`。

```rust
use liltwire_tables::{Cell, Workbook};
use std::{io, path::Path};

fn check_items(path: &Path) -> io::Result<()> {
    let book = Workbook::load(path)?;
    let items = book.sheet("items").ok_or(io::ErrorKind::NotFound)?;
    let by_id = items.index_by("id")?;
    drop(book);

    assert_eq!(by_id.get("001", "health"), Some(&Cell::Text("50".into())));
    assert_eq!(by_id.row_number("1"), None);
    Ok(())
}
```

- `Workbook::load` 返回前关闭文件，`Workbook::decode` 可直接处理内存中的二进制数据。两者都会重建工作表名和列名索引。业务所需的行索引由应用显式构建。
- `Table` 按行存储单元格。`get` 和 `row_number` 的数据行号从零开始，不含表头。空单元格返回 `Some(&Cell::Empty)`，找不到工作表、键、列或行时查询返回 `None`。
- `Table::index_by` 创建的 `RowIndex` 只共享目标表的数据。文本键保留原始拼写、前导零和首尾空白，纯空白键无效。整数和绝对值小于 2^53 的整数型浮点数统一转为十进制字符串。该数值限制只适用于浮点数。整数 `1`、浮点数 `1.0` 和文本 `"1"` 会发生键冲突，文本 `"001"` 则是另一个键。重复键会使建索引失败。需要保留前导零的编号应在原始表格中显式存为文本。

## 在 tick 边界发布新版本

1. 房间所有者持有 `Catalog<Workbook>`、`Catalog<RowIndex>` 或包含多份索引的自定义数据结构。如果多份数据需要同时切换，就把它们封装在同一个版本中。
2. 后台工作线程通过 `catalog.stager()` 获取提交句柄。完成候选数据校验和索引构建后调用 `stage(revision, Arc::new(candidate))`。所有提交句柄共享一个待发布槽位。如果收到 `WouldBlock` 后还需要重试，应预先保留候选数据的引用。
3. 在 tick 边界调用 `catalog.apply()`。`Ok(true)` 表示新值已发布，`Ok(false)` 表示没有待发布数据。候选版本号小于或等于当前版本号时返回 `InvalidData`，清空待发布槽位，保留当前数据。
4. 在整个 tick 中使用 `catalog.current()` 一次返回的版本号和快照。新版本发布后，旧快照在读者释放前继续有效。估算内存时需包含仍被引用的历史版本和候选数据。

## 文件格式与限制

| 数据路径 | 转换规则 |
| --- | --- |
| XLS、XLSX、XLSM、XLSB、ODS 导入 | 读取非空数据工作表，包括隐藏的数据表。每个有效区域的第一行必须是非空且唯一的文本列名。公式只读取文件中的缓存结果，不执行宏或重算公式。错误单元格会使导入失败 |
| UTF-8 CSV 导入 | 文件名去掉扩展名作为表名，第一条记录作为表头。非空字段保留文本内容，包括引号中的内容、换行和前导零。空字段成为空单元格。每条记录的字段数必须一致 |
| XLSX 导出 | 写出所有表的值。超过 15 位的整数按文本保留。不保留原始样式、公式、宏或工作表可见性 |
| CSV 导出 | 一次导出一张表，多表时通过 `--sheet` 选择。CSV 引号规则会保护分隔符，但保留形似公式的文本。若数据来源不可信，应先检查内容再用电子表格应用打开 |

[格式导入器](src/formats.rs) 面向可信构建输入。每份原文件、解压后的工作簿和编码后的表体均受 64 MiB 上限约束，二进制外层另占 20 字节。工作簿最多 128 张表，每表最多 4,096 列、1,048,575 行数据，总计最多 2,000,000 个单元格，含表头。单个表名、列名或文本值的 UTF-8 长度最多 1 MiB。第三方工作簿解析器可能在范围检查前分配内存，这些上限无法限制进程峰值内存。

纯整数索引使用规范十进制键，如 `1`。`001`、`+1` 和 `-0` 不会匹配整数键。需保留前导零时请选择文本类型。XLSX 和 XLSB 的流式读取器会先检查行列边界，再填充空缺。各流式工作表共享 64 MiB 文本预算。XLS 和 ODS 使用区域读取器。

### 二进制兼容性

- [二进制写入器](src/binary.rs) 把 `LWT1` 表体放入 [`LWC1` 编码封装](../liltwire/src/codec.rs)。每张表依次保存表名、列数、数据行数、有序列名，然后逐行保存带类型的单元格。计数和字符串字节长度采用小端 `u32`，数值采用小端 `i64` 或 `f64`，文本使用 UTF-8。空值、文本、整数、浮点数、布尔、日期时间和时长分别带有类型标记。Jiff 民用日期时间不含时区。电子表格中的数值型日期和时长按毫秒精度转换。
- `--compression auto` 为默认值，表体达到 256 字节才尝试 LZMA2，压缩后更小时才使用压缩结果。`none` 保留校验并直接保存原数据。`lzma2` 强制压缩，原文符合大小限制时压缩结果仍可能超限。
- 外层 16 字节头部存放魔数、压缩标志、三个保留字节、原始长度和原文 CRC32C。4 字节尾部存放头部与编码载荷的 CRC32C。解码器先验证长度和外层校验，再使用固定 256 KiB 字典解压，验证实际长度、原文校验并拒绝尾随数据。CRC 用于检测意外损坏，来源身份需单独验证。
- `pack` 输出整个二进制文件的 BLAKE3 十六进制指纹。达到 1 MiB 的文件可用 Rayon 并行计算。文件内的数据顺序不依赖 hashbrown 内存索引的桶布局。发布时写入新路径，再通过可信的发布清单选择所需版本。
- 网络协议仅在应用双方明确约定后使用该编码。避免把秘密与外部可控数据一起压缩。[TCP 示例](../liltwire/examples/checked_frame.rs) 可通过 `cargo run -p liltwire --no-default-features --features tcp,codec --example checked_frame` 运行。

## 测量本机性能

[table_perf](examples/table_perf.rs) 示例校验 10 万行数据的二进制往返，输出七组样本的耗时中位数，单位为纳秒。`lookup_100k` 每次计时包含 10 万次查找。请分别对比整数与文本索引构建、原始与压缩数据解码。

```sh
cargo +stable run --locked --release -p liltwire-tables --example table_perf
```

[worksheet_perf](examples/worksheet_perf.rs) 提供两种样本。密集表有 10 万行重复文本，检查时包含序列化并输出 BLAKE3 指纹。稀疏表的使用范围超出单元格上限，必须拒绝导入。生成与导入分别启动进程，两个版本复用同一套输入。以下命令用 macOS 的最大驻留集衡量内存，Linux 可改用 `/usr/bin/time -v`。

```sh
cargo +stable build --locked --release -p liltwire-tables --features formats --example worksheet_perf
runner=target/release/examples/worksheet_perf
inputs=$(mktemp -d)
for shape in dense sparse; do
    "$runner" generate "$shape" "$inputs/$shape.xlsx"
    /usr/bin/time -l "$runner" check "$shape" "$inputs/$shape.xlsx"
done
```

## 验证

```sh
cargo +stable test --locked -p liltwire-tables --no-default-features
cargo +stable test --locked -p liltwire-tables --all-features
cargo +stable test --locked -p liltwire-cli --test table
cargo +stable test --locked -p liltwire --no-default-features --features codec,simd --lib --test codec
cargo +stable test --locked -p liltwire --no-default-features --features simd-wide --lib legacy_transform
```

[运行时测试](tests/runtime.rs) 覆盖二进制校验、键冲突和版本切换。[格式测试](tests/formats.rs) 使用 Rust 构造真实 BIFF8 工作簿，验证 CSV 和 XLSX 往返、长整数编号保真以及流式转换的行序及并行指纹一致性。
