"""GitHub PR queries and the ownership rules for merge waits."""

import json
import re


def _branch_task_id(head_ref):
    if not isinstance(head_ref, str):
        return None
    match = (re.search(r'(?:^|/)torii/(?:task|ci)-([0-9]+)(?:[-/]|$)', head_ref)
             or re.search(r'(?:^|/)task-([0-9]+)(?:[-/]|$)', head_ref))
    return int(match[1]) if match else None


def other_claimant(store, task, url):
    return store.db.execute('''SELECT id FROM tasks WHERE id != ? AND pr_claimed = 1 AND LOWER(pr) = LOWER(?)
        ORDER BY id LIMIT 1''', (task, url)).fetchone()


def owns_merge(store, task, url, proof):
    """A declared URL or a job branch can establish ownership. A dependency wait cannot."""
    declared = task['pr'] if task['pr_claimed'] else None
    if declared and declared.casefold() != url.casefold():
        return False
    branch_task = _branch_task_id(proof.get('headRefName')) if proof.get('isCrossRepository') is False else None
    if branch_task is not None:
        return branch_task == task['id']
    return bool(declared and not other_claimant(store, task['id'], url))


def query(repository, numbers):
    owner, name = repository.split('/')
    fields = ('number url state title headRefName isCrossRepository mergedAt mergeCommit { oid } autoMergeRequest { enabledAt } '
              'commits(last:1) { nodes { commit { oid statusCheckRollup { state '
              'contexts(first:100) { nodes { __typename ... on CheckRun { name status conclusion } '
              '... on StatusContext { context state } } } } } } }')
    pulls = ' '.join('pr%d:pullRequest(number:%d) { %s }' % (number, number, fields) for number in numbers)
    return 'query { repository(owner:%s,name:%s) { %s } }' % (json.dumps(owner), json.dumps(name), pulls)
