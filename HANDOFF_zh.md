# 代码交付说明

本目录是论文代码的独立交付目录，未压缩，未上传。英文主入口为
[README.md](README.md)，构建与复现步骤在 [REPRODUCING.md](docs/REPRODUCING.md)。

## 已整理的内容

- 论文实测对应的冻结版 TrajStore 0.5.3 Rust 实现，保留 DAG 和 flat。
- 实际使用的 PostgreSQL、DuckDB、Parquet、Zstd、CAS 和 RStore-style 适配器。
- 8 条合成记录、原生示例、跨方法完整输出正确性检查。
- 主实验及敏感性分析的执行协议、参数和新建隔离输出目录的入口。
- 完整测量指标、结果导出脚本、LaTeX/TikZ/PGFPlots 制图源码。
- 源码来源、SHA-256 清单、依赖版本及第三方声明。

## 口径

以已完成的 1000 档主实验及敏感性分析为依据。主实验保留完整 109 条请求、
18 个任务族，不应用此前尚未完成的 instance 删减。私有查询参数和轨迹原文
未放入交付目录。复现原私有数据的性能，需要另外提供获准使用的原始准备数据
和冻结 workload/oracle；小型合成正确性检查可以独立运行。

主方案固定持久格式、trigram、64 MiB lookup 缓存和 auto 计划，只以读取缓存
预算 B 作为主要调参项。B 不是总内存上限，也不会自动改变磁盘空间。

原项目、原论文及原实验结果未修改。本文档目录中的测试是交付验证，没有
重新运行 1000 档性能实验。具体已完成和未重复的检查见
[validation/README.md](validation/README.md)。

公开发布前仍需由作者确定第一方代码的许可证及署名信息；本次未擅自指定，
见 [LICENSE_STATUS.md](LICENSE_STATUS.md)。
