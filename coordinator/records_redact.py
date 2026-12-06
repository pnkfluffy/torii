"""Remove secrets from job records and check outbound content."""

import json
import re
import math
from collections import Counter

PATTERNS = (
    ('private_key', re.compile(r'-----BEGIN [A-Z ]*PRIVATE KEY-----[\s\S]*?(?:-----END [A-Z ]*PRIVATE KEY-----|\Z)')),
    ('sk', re.compile(r'\bsk-[A-Za-z0-9_-]{16,}')),
    ('github', re.compile(r'\b(?:ghp_|gho_|ghs_|github_pat_)[A-Za-z0-9_]{16,}')),
    ('slack', re.compile(r'\bxox[abp]-[A-Za-z0-9-]{16,}')),
    ('aws', re.compile(r'\bAKIA[0-9A-Z]{16}\b')),
    ('google', re.compile(r'\bAIza[A-Za-z0-9_-]{20,}')),
    ('gitlab', re.compile(r'\bglpat-[A-Za-z0-9_-]{16,}')),
    ('tailscale', re.compile(r'\btskey-[A-Za-z0-9_-]{16,}')),
    ('npm', re.compile(r'\bnpm_[A-Za-z0-9_-]{16,}')),
    ('jwt', re.compile(r'\beyJ[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}')),
    ('bearer', re.compile(r'(?i)\bbearer[ \t]+[A-Za-z0-9_./+\-=]{20,}')),
    ('telegram', re.compile(r'(?<!\d)\d{5,}:[A-Za-z0-9_-]{30,}')),
)
ASSIGNMENT = re.compile(r'''(?i)\b([\w-]{0,64}(?:token|secret|password|passwd|api[_-]?key|credential)[\w-]{0,64}["']?[ \t]*[:=][ \t]*["']?)([^\s"'<>,;]+)''')
RULE_NAME_ASSIGNMENT = re.compile(r'\b[A-Za-z_][A-Za-z0-9_-]*[ \t]*[:=][ \t]*[A-Z][A-Z0-9_]{1,63}(?:=[A-Z][A-Z0-9_]{1,63})?(?:,[A-Z][A-Z0-9_]{1,63}(?:=[A-Z][A-Z0-9_]{1,63})?)*(?=$|[\s`"\'<>;]|[)\].,:;!?]+(?:$|[\s`"\'<>]))')


def entropy(value):
    counts = Counter(value)
    return -sum((n / len(value)) * math.log2(n / len(value)) for n in counts.values())


def opaque(value):
    if len(value) < 20 or value.startswith('[redacted]'):
        return False
    return entropy(value) >= 3 or (any(c.islower() for c in value) and any(c.isupper() for c in value)
                            and any(c.isdigit() for c in value))


def opaque_bearer(value):
    return opaque(value) and (not value.isalpha() or not (value.islower() or value.isupper()) or entropy(value) >= 4)


OUTBOUND_OVERRIDES = {
    'sk': re.compile(r'\bsk-[A-Za-z0-9_-]{20,}'),
    'github': re.compile(r'\b(?:gh[pousr]_[A-Za-z0-9_]{36,}|github_pat_[A-Za-z0-9_]{16,})'),
    'npm': re.compile(r'\bnpm_[A-Za-z0-9]{36,}'),
}
OUTBOUND_PATTERNS = tuple((label, OUTBOUND_OVERRIDES.get(label, pattern)) for label, pattern in PATTERNS)


def redact(text, counts=None, replacement='[redacted]', assignments=True, outbound=False):
    found = Counter()
    for label, pattern in OUTBOUND_PATTERNS if outbound else PATTERNS:
        def replace(match):
            if label == 'bearer' and not opaque_bearer(match.group(0).split()[-1]):
                return match.group(0)
            found[label] += 1
            return replacement
        text = pattern.sub(replace, text)
    def assignment(match):
        value = match.group(2)
        if not opaque(value):
            return match.group(0)
        found['assignment'] += 1
        return match.group(1) + replacement
    if assignments:
        text = ASSIGNMENT.sub(assignment, text)
    if counts is not None:
        counts.update(found)
    return text, sum(found.values())


def redact_data(value):
    if isinstance(value, str):
        return redact(value)[0]
    if isinstance(value, list):
        return [redact_data(item) for item in value]
    if isinstance(value, dict):
        return {key: redact_data(item) for key, item in value.items()}
    return value


def scan_content(text, filename):
    if filename.startswith('rules/'):
        return bool(redact(RULE_NAME_ASSIGNMENT.sub('', text))[1]
                    or redact(text, assignments=False)[1])
    return bool(redact(text)[1])


def gitleaks_blocked(report, content):
    findings = json.loads(report)
    if not isinstance(findings, list) or not findings:
        raise RuntimeError('Gitleaks returned no findings for a failed scan')
    for finding in findings:
        lines = content(finding).splitlines()
        line_number = finding.get('StartLine', 0)
        if finding.get('RuleID') == 'generic-api-key' and 0 < line_number <= len(lines):
            line = lines[line_number - 1]
            start = max(0, finding.get('StartColumn', 1) - 2)
            end = finding.get('EndColumn', len(line))
            match = line[start:end]
            if re.search(r'(?i)\bkey[^:=\r\n]{0,40}[:=]', match) and not redact(match)[1]:
                continue
            if line.startswith('refs: ') and not redact(line)[1]:
                continue
        return finding.get('File', 'unknown file')
    return None
