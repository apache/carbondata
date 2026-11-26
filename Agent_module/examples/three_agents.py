"""Deterministic three-role collaboration; real CarbonData SDK persistence."""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import shutil
import tempfile
from uuid import uuid4

from Agent_module.ai_carbon.carbondata import CarbonSDK


class ContextStore:
    """One immutable CarbonData segment per event, three physical columns."""

    def __init__(self, root, sdk):
        self.root = Path(root)
        self.sdk = sdk

    def append(self, agent, context, remark):
        if agent not in ('agent1', 'agent2', 'agent3'):
            raise ValueError('unknown agent')
        parent = self.root / agent
        parent.mkdir(parents=True, exist_ok=True)
        event_id = uuid4().hex
        staging = Path(tempfile.mkdtemp(prefix='.pending-', dir=parent))
        try:
            writer = (self.sdk.writer_class.builder()
                      .outputPath(str(staging / 'data'))
                      .withCsvInput('[{"id":"string"},{"context":"string"},{"remark":"string"}]')
                      .withTableProperty('long_string_columns', 'context,remark')
                      .writtenBy('three-agents-example').build())
            try:
                writer.write(self.sdk.array([event_id, json.dumps(context, ensure_ascii=False), remark]))
            finally:
                writer.close()
            if not list((staging / 'data').rglob('*.carbondata')):
                raise RuntimeError('SDK produced no CarbonData files')
            staging.rename(parent / event_id)
        finally:
            if staging.exists():
                shutil.rmtree(staging)
        return event_id

    def read(self, agent):
        records = []
        for segment in sorted((self.root / agent).glob('*/data')):
            if segment.parent.name.startswith('.'):
                continue
            reader = (self.sdk.reader_class.builder().withFolder(str(segment))
                      .projection(['id', 'context', 'remark']).build())
            try:
                while reader.hasNext():
                    row = reader.readNextRow()
                    records.append(dict(id=str(row[0]), context=json.loads(str(row[1])), remark=str(row[2])))
            finally:
                reader.close()
        return sorted(records, key=lambda r: r['context']['sequence'])


class PlannerAgent:
    def run(self, store):
        plan = dict(sequence=1, requirement='实现整数加法，支持负数和零',
                    cases=[[2, 3, 5], [-2, 1, -1], [0, 0, 0]],
                    tasks=['实现 add(a,b)', '执行验收用例', '失败则修复后重测'])
        return store.append('agent1', plan, '需求分析、项目规划与验收标准')


class DeveloperAgent:
    def run(self, store, output, attempt):
        plan = store.read('agent1')[-1]
        feedback = store.read('agent3') if attempt > 1 else []
        # Intentionally demonstrate a first-round defect and feedback-driven repair.
        source = 'def add(a, b):\n    return a ' + ('-' if attempt == 1 else '+') + ' b\n'
        artifact = output / 'calculator.py'
        artifact.write_text(source, encoding='utf-8')
        return store.append('agent2', dict(sequence=attempt * 2, attempt=attempt,
                            parent_ids=[plan['id']] + [r['id'] for r in feedback],
                            artifact='calculator.py', source=source), '开发实现' if attempt == 1 else '根据测试反馈修复')


class TesterAgent:
    def run(self, store, output, attempt):
        plan = store.read('agent1')[-1]
        implementation = store.read('agent2')[-1]
        namespace = {}
        # Execute only the fixed source generated above, never model/user code.
        exec(compile((output / 'calculator.py').read_text(), 'calculator.py', 'exec'), namespace)
        results = [dict(a=a, b=b, expected=expected, actual=namespace['add'](a,b))
                   for a,b,expected in plan['context']['cases']]
        passed = all(r['actual'] == r['expected'] for r in results)
        store.append('agent3', dict(sequence=attempt * 2 + 1, attempt=attempt,
                     parent_ids=[plan['id'], implementation['id']], passed=passed,
                     results=results), '验收通过' if passed else '验收失败：加法被实现为减法，请修复')
        return passed


def collaborate(store, output):
    output = Path(output)
    output.mkdir(parents=True, exist_ok=True)
    PlannerAgent().run(store)
    for attempt in (1, 2):
        DeveloperAgent().run(store, output, attempt)
        if TesterAgent().run(store, output, attempt):
            return {agent: store.read(agent) for agent in ('agent1', 'agent2', 'agent3')}
    raise RuntimeError('项目未通过验收')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--sdk-jar', default=os.environ.get('CARBONDATA_SDK_JAR'))
    parser.add_argument('--output', type=Path, default=Path('three-agent-output'))
    args = parser.parse_args()
    if not args.sdk_jar:
        parser.error('请指定 --sdk-jar 或 CARBONDATA_SDK_JAR')
    sdk = CarbonSDK(args.sdk_jar)
    run = args.output.resolve() / uuid4().hex
    history = collaborate(ContextStore(run / 'contexts', sdk), run)
    print(json.dumps(dict(project=str(run), history=history), ensure_ascii=False, indent=2))


if __name__ == '__main__':
    main()
