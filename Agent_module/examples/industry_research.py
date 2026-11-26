"""产学研查询项目：规划、开发、验收三个确定性 Agent。"""
from __future__ import annotations
import argparse
import importlib.util
import json
from pathlib import Path
import sys
from uuid import uuid4
from urllib.request import Request, build_opener, ProxyHandler
from html.parser import HTMLParser
from datetime import datetime, timezone

sys.path.insert(0, str(Path(__file__).parent))
from three_agents import ContextStore, CarbonSDK

SOURCES = [
    'https://www.tsinghua.edu.cn/kxyj/kyjg/lhgjjg.htm',
    'https://www.sigs.tsinghua.edu.cn/7831/list.htm',
]


class TextParser(HTMLParser):
    def __init__(self):
        super().__init__(); self.lines = []; self.hidden = 0
    def handle_starttag(self, tag, attrs):
        if tag in ('script', 'style'): self.hidden += 1
    def handle_endtag(self, tag):
        if tag in ('script', 'style'): self.hidden = max(0, self.hidden - 1)
    def handle_data(self, text):
        text = ' '.join(text.split())
        if text and not self.hidden: self.lines.append(text)


def fetch_catalog():
    records, errors = [], []
    for url in SOURCES:
        try:
            request = Request(url, headers={'User-Agent': 'CarbonData-Education-Example/1.0'})
            with build_opener(ProxyHandler({})).open(request, timeout=30) as response:
                html = response.read(4_000_000).decode('utf-8')
            parser = TextParser(); parser.feed(html)
            for line in parser.lines:
                if '联合研究' in line and ('－' in line or '-' in line or '—' in line):
                    records.append(dict(title=line, source=url,
                                        fetched_at=datetime.now(timezone.utc).isoformat()))
        except Exception as exc:
            errors.append(dict(source=url, error=str(exc)))
    if not records:
        raise RuntimeError(f'未采集到官方合作信息：{errors}')
    return records, errors


# Agent2 delivers a standalone, reusable query module; no exec of user code.
QUERY_SOURCE = '''"""查询官方公开产学研合作条目；所有关键词均需命中。"""
def search(records, query, limit=10):
    if not isinstance(query, str) or not query.strip():
        raise ValueError('请输入非空关键词')
    if not isinstance(limit, int) or isinstance(limit, bool) or limit < 1:
        raise ValueError('limit 必须是正整数')
    tokens = query.casefold().split()
    found, seen = [], set()
    for record in records:
        key = record['title'].strip()
        if key in seen or not all(t in key.casefold() for t in tokens):
            continue
        seen.add(key)
        found.append(dict(record))
        if len(found) == limit:
            break
    return found
'''


class PlannerAgent:
    def run(self, store, query):
        return store.append('agent1', dict(sequence=1, query=query,
            requirement='开发可溯源的公开产学研合作信息关键词查询工具',
            scope='清华大学及深圳国际研究生院官方联合共建机构目录',
            tasks=['采集官方公开目录', '交付可复用关键词查询模块', '执行边界与来源验收'],
            acceptance=['多关键词 AND 匹配', '标题去重', '保留原文及来源和采集时间',
                        '空关键词报错', '无命中返回空列表', '结果数量限制']), '需求分析与规划')


class DeveloperAgent:
    def run(self, store, output):
        plan = store.read('agent1')[-1]
        records, errors = fetch_catalog()
        module = output / 'research_query.py'
        module.write_text(QUERY_SOURCE, encoding='utf-8')
        (output / 'catalog.json').write_text(json.dumps(records, ensure_ascii=False, indent=2), encoding='utf-8')
        spec = importlib.util.spec_from_file_location('delivered_research_query', module)
        implementation = importlib.util.module_from_spec(spec); spec.loader.exec_module(implementation)
        results = implementation.search(records, plan['context']['query'])
        (output / 'results.json').write_text(json.dumps(results, ensure_ascii=False, indent=2), encoding='utf-8')
        store.append('agent2', dict(sequence=2, parent_ids=[plan['id']],
            artifacts=['research_query.py', 'catalog.json', 'results.json'], source=QUERY_SOURCE,
            catalog=records, results=results, fetch_errors=errors), '开发并执行产学研查询；来源失败显式记录')
        return implementation


class TesterAgent:
    def run(self, store, implementation):
        plan, development = store.read('agent1')[-1], store.read('agent2')[-1]
        search = implementation.search
        fixture = [dict(title='人工智能 联合研究中心', source=SOURCES[0], fetched_at='test')] * 2
        checks = {}
        checks['去重'] = len(search(fixture, '人工智能')) == 1
        checks['多关键词AND'] = len(search(fixture, '人工智能 研究中心')) == 1
        checks['无匹配'] = search(fixture, '不存在的领域') == []
        checks['数量限制'] = len(search(fixture + [dict(fixture[0], title='人工智能 实验室')], '人工智能', 1)) == 1
        try: search(fixture, '  ')
        except ValueError: checks['空查询'] = True
        else: checks['空查询'] = False
        records = development['context']['catalog']
        results = development['context']['results']
        checks['查询结果可重现'] = search(records, plan['context']['query']) == results
        checks['官方来源溯源'] = all(r['source'] in SOURCES and r['fetched_at'] for r in records)
        checks['实际查询有结果'] = bool(results)
        passed = all(checks.values())
        store.append('agent3', dict(sequence=3, parent_ids=[plan['id'], development['id']],
            checks=checks, passed=passed, scope='验证查询行为与来源字段；不代表合作项目当前仍在运营'), '测试通过' if passed else '测试失败')
        return passed


class MemoryTestStore:
    """显式内存测试替身，不写出或冒充 CarbonData。"""
    def __init__(self): self.rows = {a: [] for a in ('agent1', 'agent2', 'agent3')}
    def append(self, agent, context, remark):
        event = dict(id=uuid4().hex, context=context, remark=remark)
        self.rows[agent].append(event); return event['id']
    def read(self, agent): return self.rows[agent]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--query', default='人工智能')
    parser.add_argument('--sdk-jar')
    parser.add_argument('--memory-test', action='store_true', help='仅验证工作流，不保存 CarbonData')
    parser.add_argument('--output', type=Path, default=Path('industry-research-output'))
    args = parser.parse_args()
    if not args.query.strip(): parser.error('query 不能为空')
    if not args.memory_test and not args.sdk_jar: parser.error('指定 --sdk-jar；仅测试工作流可用 --memory-test')
    output = args.output.resolve() / uuid4().hex
    store = MemoryTestStore() if args.memory_test else ContextStore(output / 'contexts', CarbonSDK(args.sdk_jar))
    output.mkdir(parents=True)
    PlannerAgent().run(store, args.query)
    implementation = DeveloperAgent().run(store, output)
    passed = TesterAgent().run(store, implementation)
    report = dict(storage='memory-test' if args.memory_test else 'apache-carbondata', passed=passed,
                  history={a: store.read(a) for a in ('agent1', 'agent2', 'agent3')})
    (output / 'report.json').write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding='utf-8')
    print(json.dumps(dict(output=str(output), passed=passed, storage=report['storage'],
                         results=store.read('agent2')[-1]['context']['results']), ensure_ascii=False, indent=2))
    if not passed: raise SystemExit(1)


if __name__ == '__main__': main()
