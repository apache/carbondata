# 三 Agent 协作示例

在仓库根目录安装并运行：

```bash
python3 -m pip install -e 'Agent_module[carbondata]'
PYTHONPATH=. python3 Agent_module/examples/three_agents.py --sdk-jar /absolute/path/carbondata-sdk.jar
```

需要 Java 和组装后的 SDK JAR，构建见 `docs/sdk-guide.md`。使用官方
CarbonWriter/CarbonReader；不提供用 JSON 冒充 CarbonData 的降级模式。

这是无需模型密钥的确定性角色协作示例，三个角色通过读取已持久化上下文交接工作。
Agent1 制定整数加法需求、任务和验收用例；Agent2 首次实现故意产生缺陷；
Agent3 测试后写入反馈；Agent2 读取反馈修复，Agent3 再验证。
可将三个角色的 run 方法替换为实际模型调用，保留存储接口。

每次运行生成独立 UUID 项目目录，其中 `calculator.py` 为最终成果。
`contexts/agent1`、`agent2`、`agent3` 分别保存各角色上下文，每条事件为一个
不可变 CarbonData 段，包含真实 `.carbondata` 和 `.carbonindex` 文件。
每个 Agent 都严格只有三列：

| 字段 | 类型 | 用途 |
|---|---|---|
| id | STRING | 唯一事件 ID |
| context | VARCHAR | JSON 上下文，含顺序、输入输出、关联事件 ID 等 |
| remark | VARCHAR | 阶段说明与反馈 |

每次写入关闭成功后才发布目录；下游从 CarbonReader 回读，而非仅传递内存对象。
终端输出三个 Agent 的完整记录，预计分别为 1、2、2 条。
小段写入适合教学，不代表生产环境的批量写入、并发调度或海量检索方案。
本示例独立于已有 AWR 快照格式，不改变现有模块行为。
