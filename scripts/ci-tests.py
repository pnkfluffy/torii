#!/usr/bin/env python3
"""Run Torii test modules in isolated parts and write one result row per module.

The result file is OUT/result.json. Each row has the test file (spec), the verdict
(result), the failing test IDs (tests), and the sum of first-run test wall times
(seconds). An infra row marks a module skipped at import or a module with
unrecorded tests after a part lost its result.
A module that fails runs once more; it is flaky when the second run passes.
The exit code ignores the second run, so a first-run failure still fails.
Exit 75 means the run had no failing test but lost results to a part or module
failure (timeout, crash, missing result, import-time skip). Any failing test
exits 1, and so does a coverage failure that no part or module failure explains.
Part warnings list PIDs terminated during cleanup. They do not affect the verdict.
"""

import argparse
from collections import Counter
import importlib.util
from itertools import chain
import json
import os
from pathlib import Path
import re
import subprocess
import sys


TOOL = Path(__file__).with_name('test-shards.py')
TIMINGS = Path(__file__).with_name('test-shard-timings.json')
CORE_IMAGE_MODULE = 'tests.test_setup_terminal'
CODEX_CONTRACT_FLAGS = {
    'TORII_CODEX_MCP_CONTRACT': 'tests.test_codex_mcp_contract',
    'TORII_CODEX_CONTRACT': 'tests.test_codex_parent_contract',
}
DARWIN_MODULES = {CORE_IMAGE_MODULE, *CODEX_CONTRACT_FLAGS.values()}


def load_tool():
    spec = importlib.util.spec_from_file_location('test_shards', TOOL)
    tool = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(tool)
    return tool


SHARDS = load_tool()


def parse_shard(value):
    match = re.fullmatch(r'([1-9][0-9]*)/([1-9][0-9]*)', value)
    if not match or int(match[1]) > int(match[2]):
        raise argparse.ArgumentTypeError('shard must be i/n with 1 <= i <= n')
    return int(match[1]), int(match[2])


def default_parts(requested=None):
    configured = os.environ.get('TORII_TEST_PARTS', '')
    if requested is None and configured.isdecimal() and int(configured) > 0:
        requested = int(configured)
    grant = os.environ.get('HEAVY_CPUS', '')
    if grant.isdecimal() and int(grant) > 0:
        return int(grant) if requested is None else min(requested, int(grant))
    return min(8, os.cpu_count() or 1) if requested is None else requested


def module_name(value):
    return value[:-3].replace('/', '.') if value.endswith('.py') else value


def spec_name(module):
    return module.replace('.', '/') + '.py'


def owner(name, modules):
    head, _, rest = name.partition(' (')
    inner = rest.rstrip(')')
    for candidate in (SHARDS.module_of(head), inner, inner.rsplit('.', 1)[0]):
        if candidate in modules:
            return candidate
        found = [module for module in modules if module.endswith('.' + candidate)]
        if len(found) == 1:
            return found[0]
    return None


def shard_modules(modules, count, timings):
    """Balance modules with the native checks on the first gate shard."""
    buckets = [[] for _ in range(count)]
    loads = [0.0] * count
    for module in sorted(modules, key=lambda name: (-max(timings.get(name, 1.0), 0.001), name)):
        target = 0 if module in DARWIN_MODULES else min(
            range(count), key=lambda index: (loads[index], len(buckets[index]), index))
        buckets[target].append(module)
        loads[target] += max(timings.get(module, 1.0), 0.001)
    return [sorted(bucket) for bucket in buckets]


def run_parts(root, suite, folder, parts, modules, split, shard):
    folder.mkdir(parents=True, exist_ok=True)
    selection = ['--modules', *modules] if modules else []
    common = ['--root', str(root), '--parts', str(parts), '--results', str(folder / 'ids')]
    completed = subprocess.run([sys.executable, str(TOOL), 'parallel', *common, '--suite', suite,
                                '--status-file', str(folder / 'parts.json'),
                                *(['--shard', shard] if shard else []),
                                *(['--split-modules'] if split else []), *selection], cwd=root, check=False)
    checked = subprocess.run([sys.executable, str(TOOL), 'check', *common, *selection], cwd=root, check=False)
    try:
        statuses = json.loads((folder / 'parts.json').read_text())
    except (OSError, ValueError):
        statuses = []
    records = {}
    for path in sorted((folder / 'ids').glob('part-*.json')):
        try:
            record = json.loads(path.read_text())
            records[record['part']] = {'ids': list(record['ids']), 'failed': list(record.get('failed', [])),
                                       'seconds': dict(record.get('seconds', {}))}
        except (OSError, ValueError, KeyError, TypeError):
            continue
    return completed.returncode, checked.returncode, statuses, records


def failures_by_module(records, modules):
    found, unowned = {}, []
    for record in records.values():
        for name in record['failed']:
            module = owner(name, modules)
            if module is None:
                unowned.append(name)
            else:
                found.setdefault(module, set()).add(name)
    return found, unowned


def recorded_by_module(records):
    found = {}
    for record in records.values():
        for name in record['ids']:
            found.setdefault(SHARDS.module_of(name), set()).add(name)
    return found


def build_rows(planned, expected, first, second, parts, skipped, timed_out):
    first_failed, _ = failures_by_module(first, set(planned))
    second_failed, _ = failures_by_module(second, set(first_failed))
    first_ran, second_ran = recorded_by_module(first), recorded_by_module(second)
    seconds = Counter()
    for part in first.values():
        for name, elapsed in part['seconds'].items():
            seconds[SHARDS.module_of(name)] += elapsed
    rows = []
    for module in planned:
        failed = first_failed.get(module)
        tests = []
        if module in timed_out:
            result, tests = 'infra', sorted(failed or ())
        elif failed:
            again = second_failed.get(module, set())
            if not again and expected[module] <= second_ran.get(module, set()):
                result, tests = 'flaky', sorted(failed)
            else:
                result, tests = 'failed', sorted(failed | again)
        elif module in skipped:
            result = 'infra'
        elif not expected[module] or not expected[module] <= first_ran.get(module, set()):
            result = 'infra' if expected[module] and len(first) < parts else 'missing'
        else:
            result = 'passed'
        rows.append({'spec': spec_name(module), 'result': result, 'tests': tests, 'seconds': seconds[module]})
    return rows


def part_problems(statuses, records):
    reasons = []
    for status in statuses:
        part, code = status['part'], status['exit_code']
        if status.get('timed_out'):
            continue
        if code == 124:
            reasons.append('part %d timed out' % part)
        elif code and not records.get(part, {}).get('failed'):
            reasons.append('part %d exited %d without a failing test' % (part, code))
        elif part not in records:
            reasons.append('part %d exited without a result' % part)
    return reasons


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--out', type=Path, required=True)
    parser.add_argument('--files', nargs='*', default=[])
    parser.add_argument('--shard', type=parse_shard)
    parser.add_argument('--parts', type=int, default=None)
    parser.add_argument('--suite', choices=('test', 'public'), default='test')
    parser.add_argument('--root', type=Path, default=Path(__file__).resolve().parents[1])
    args = parser.parse_args(argv)
    parts = default_parts(args.parts)
    if parts < 1:
        parser.error('--parts must be positive')
    root, out = args.root.resolve(), args.out.resolve()
    named = [module_name(name) for value in args.files for name in value.split()]
    ids = SHARDS.test_ids(SHARDS.discover(root, named))
    discovered = sorted({SHARDS.module_of(name) for name in ids})
    planned = sorted(set(named)) if named else discovered
    if args.shard:
        timings = SHARDS.read_timings(TIMINGS, args.suite)
        planned = shard_modules(planned, args.shard[1], timings)[args.shard[0] - 1]
    expected = {module: set() for module in planned}
    for name in ids:
        module = SHARDS.module_of(name)
        if module in expected:
            expected[module].add(name)
    shard = '%d/%d' % args.shard if args.shard else None
    record = {'suite': args.suite, 'shard': shard, 'files': args.files,
              'discovered_modules': discovered, 'discovered_tests': len(ids), 'modules': planned}
    out.mkdir(parents=True, exist_ok=True)
    selected = planned if named or args.shard else []
    split = bool(selected)
    if planned:
        run_exit, coverage_exit, statuses, first = run_parts(root, args.suite, out, parts, selected, split, shard)
    else:
        run_exit, coverage_exit, statuses, first = 0, 0, [], {}
    failed, unowned = failures_by_module(first, set(planned))
    timed_out = {module for status in statuses for module in status.get('timed_out', [])}
    second = {}
    again = sorted(failed.keys() - timed_out)
    if again:
        second = run_parts(root, args.suite, out / 'rerun', min(parts, len(again)), again, True, shard)[3]
    observed = chain(ids, *(part['ids'] for part in first.values()))
    skipped = {SHARDS.module_of(name) for name in observed if name.startswith(SHARDS.MODULE_SKIP_PREFIX)}
    skipped.intersection_update(planned)
    rows = build_rows(planned, expected, first, second, parts, skipped, timed_out)
    broken_parts = part_problems(statuses, first)
    reasons = broken_parts + ['failure outside the planned modules: ' + name for name in sorted(unowned)]
    if coverage_exit:
        reasons.append('exact-ID coverage check failed')
    reasons.extend('module timed out: ' + module for module in sorted(timed_out))
    reasons.extend('module skipped during import: ' + spec_name(module) for module in sorted(skipped))
    record.update(parts=statuses, coverage_exit_code=coverage_exit,
                  test_count=sum(len(part['ids']) for part in first.values()),
                  rows=rows, infrastructure=reasons)
    (out / 'result.json').write_text(json.dumps(record, indent=2) + '\n')
    for status in statuses:
        print('Part %d/%d exit %d' % (status['part'], parts, status['exit_code']), flush=True)
        for warning in status.get('warnings', []):
            print('Warning: part %d stopped leftover test PIDs %s' %
                  (status['part'], ', '.join(map(str, warning['terminated_pids']))), flush=True)
    counts = {}
    for row in rows:
        counts[row['result']] = counts.get(row['result'], 0) + 1
    print('Rows: ' + (', '.join('%d %s' % (count, name) for name, count in sorted(counts.items())) or 'none'),
          flush=True)
    if failed or unowned:
        return 1
    if run_exit == coverage_exit == 0 and not counts.get('infra'):
        return 0
    return 75 if counts.get('infra') or broken_parts else 1


if __name__ == '__main__':
    sys.exit(main())
