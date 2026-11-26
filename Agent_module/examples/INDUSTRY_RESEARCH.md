# 产学研查询项目

三个确定性 Agent 各司其职：Agent1 规划需求和验收标准；Agent2 交付
`research_query.py`，实时采集高校官方合作目录并执行查询；Agent3 验收。
角色目前由 Python 规则驱动，未调用大模型。查询范围是两个配置的高校公开目录，
不是全网搜索；官网列出的合作机构不等于目前开放的合作机会。

从仓库根目录运行（Python 3.10+、Java、pyjnius 和 assembled SDK JAR）：

```bash
PYTHONPATH=. python3 Agent_module/examples/industry_research.py \
  --sdk-jar /absolute/path/carbondata-sdk.jar --query '人工智能'
```

仅验证联网查询和协作逻辑，可明确选择内存测试模式：

```bash
PYTHONPATH=. python3 Agent_module/examples/industry_research.py --memory-test
```

输出 UUID 目录含查询模块、`catalog.json` 原始条目、`results.json` 查询结果、
`report.json` 验收和三角色历史。CarbonData 模式另外生成 `contexts/agent1`、
`agent2`、`agent3`，沿用 `three_agents.py` 的真实 SDK 存储，各有
`id/context/remark` 三列。上下文记录规划、开发源码、采集结果、测试与关联事件 ID。
JSON 是交付报告，不能替代 CarbonData 存储；报告的 storage 字段明确区分两种模式。

关键词按空白分词，AND 匹配，去重并默认返回最多 10 条。支持修改 SOURCES
扩展官方目录；当前抓取器针对含“联合研究”的校企机构名称，不解析完整项目公告。
网络失败显式记录；全部源失败直接报错。实时查询无结果时，验收中的
“实际查询有结果”会失败，但查询接口本身正确返回空列表。
