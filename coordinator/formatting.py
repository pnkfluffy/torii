"""Convert Telegram entities and coordinator Markdown at the transport boundary."""

import functools
import html
import re


FENCE = re.compile(r'^[ \t]*(`{3,}|~{3,})(?:[ \t]*([A-Za-z0-9_+.-]+))?[ \t]*$')
HEADING = re.compile(r'^#{1,6}[ \t]+(.+?)\s*#*\s*$')
TABLE_RULE = re.compile(r'^\s*\|?\s*:?-{3,}:?\s*(?:\|\s*:?-{3,}:?\s*)+\|?\s*$')
LINK = re.compile(r'\[([^\]\n]+)\]\(((?:\\.|[^)\n])+)\)')
INLINE_START = re.compile(r'`+|\[')
HTML_LINK = re.compile(r'<a href="([^"]*)">(.*?)</a>', re.DOTALL)
PLAIN_INLINE = re.compile(r'[^\\`[*_~|]+')
DETAILS = re.compile(r'\s*<details>\s*(?:<summary>(.*?)</summary>\s*)?')
SUMMARY = re.compile(r'\s*<summary>(.*?)</summary>\s*')
DETAILS_END = re.compile(r'\s*</details>\s*')
EXPANDABLE = re.compile(r'\s*<blockquote expandable>\s*')
QUOTE_END = re.compile(r'\s*</blockquote>\s*')
QUOTE_TAGS = re.compile(r'</?blockquote(?: expandable)?>')
DEPTH = 4
ORDERED = re.compile(r'(\d{1,9})[.)][ \t]+(.*)')
MARKERS = (('**', 'bold'), ('__', 'bold'), ('~~', 'strikethrough'), ('||', 'spoiler'), ('*', 'italic'), ('_', 'italic'))
TAGS = {'bold': 'b', 'italic': 'i', 'strikethrough': 's', 'spoiler': 'tg-spoiler'}


def html_to_text(rendered, link_urls=True):
    """Extract text from the HTML emitted by markdown_to_html."""
    if link_urls:
        rendered = HTML_LINK.sub(lambda match: match[2] + ' (' + match[1] + ')', rendered)
    return html.unescape(re.sub(r'<[^>]*>', '', rendered))


def html_link_entities(rendered):
    """Keep link destinations when expanding them would exceed text capacity."""
    entities = []
    for match in HTML_LINK.finditer(rendered):
        prefix = html_to_text(rendered[:match.start()], link_urls=False)
        label = html_to_text(match[2], link_urls=False)
        entities.append({'type': 'text_link', 'offset': len(prefix.encode('utf-16-le')) // 2,
                         'length': len(label.encode('utf-16-le')) // 2, 'url': html.unescape(match[1])})
    return entities


def inline_spans(text, stop):
    """Find complete links and inline code whose opening is before stop."""
    index = 0
    while index < stop:
        match = INLINE_START.search(text, index, stop)
        if not match:
            break
        index = match.end()
        prefix = text[:match.start()]
        if (len(prefix) - len(prefix.rstrip('\\'))) % 2:
            continue
        if match[0] == '[':
            link = LINK.match(text, match.start())
            if link:
                index = link.end()
                yield match.start(), index
        else:
            line_end = text.find('\n', index)
            close = text.find(match[0], index, len(text) if line_end < 0 else line_end)
            if close >= 0:
                index = close + len(match[0])
                yield match.start(), index


def _utf16_index(text):
    indexes = [0]
    for position, char in enumerate(text):
        indexes.extend([position + 1] * (2 if ord(char) > 0xffff else 1))
    return indexes


def entities_to_markdown(text, entities):
    """Render the supported Telegram entities using UTF-16 offsets."""
    if not entities:
        return text
    indexes = _utf16_index(text)
    nodes = []
    supported = {'bold', 'italic', 'underline', 'strikethrough', 'code', 'pre',
                 'text_link', 'blockquote', 'expandable_blockquote', 'spoiler'}
    for entity in entities:
        if not isinstance(entity, dict) or entity.get('type') not in supported:
            continue
        offset, length = entity.get('offset'), entity.get('length')
        if (type(offset) is not int or type(length) is not int or offset < 0 or length <= 0
                or offset + length >= len(indexes)):
            continue
        start, end = indexes[offset], indexes[offset + length]
        if start < end:
            nodes.append({'start': start, 'end': end, 'entity': entity, 'children': []})
    nodes.sort(key=lambda node: (node['start'], -node['end']))
    roots = []
    stack = []
    for node in nodes:
        while stack and node['start'] >= stack[-1]['end']:
            stack.pop()
        if stack and node['end'] > stack[-1]['end']:
            continue
        (stack[-1]['children'] if stack else roots).append(node)
        stack.append(node)

    def render(start, end, children):
        output = []
        cursor = start
        for node in children:
            output.append(text[cursor:node['start']])
            kind = node['entity']['type']
            if kind in ('code', 'pre'):
                content = text[node['start']:node['end']]
            else:
                content = render(node['start'], node['end'], node['children'])
            if kind == 'bold':
                content = '**' + content + '**'
            elif kind == 'italic':
                content = '*' + content + '*'
            elif kind == 'underline':
                content = '__' + content + '__'
            elif kind == 'strikethrough':
                content = '~~' + content + '~~'
            elif kind == 'code':
                ticks = '`' * (max([len(run) for run in re.findall(r'`+', content)] or [0]) + 1)
                content = ticks + content + ticks
            elif kind == 'pre':
                fence = '`' * max(3, max([len(run) for run in re.findall(r'`+', content)] or [0]) + 1)
                language = node['entity'].get('language', '')
                language = language if isinstance(language, str) and re.fullmatch(r'[A-Za-z0-9_+.-]+', language) else ''
                content = fence + language + '\n' + content + '\n' + fence
            elif kind == 'text_link':
                url = node['entity'].get('url', '')
                url = url.replace('\\', '\\\\').replace(')', '\\)') if isinstance(url, str) else ''
                content = '[' + content + '](' + url + ')' if url else content
            elif kind in ('blockquote', 'expandable_blockquote'):
                content = '\n'.join('> ' + line for line in content.split('\n'))
            elif kind == 'spoiler':
                content = '||' + content + '||'
            output.append(content)
            cursor = node['end']
        output.append(text[cursor:end])
        return ''.join(output)

    return render(0, len(text), roots)


def _closing(text, marker, start):
    position = start
    while True:
        position = text.find(marker, position)
        if position < 0:
            return -1
        if position > 0 and text[position - 1] == '\\':
            position += len(marker)
            continue
        if marker == '**' and text.startswith('***', position):
            position += 1
            continue
        if marker in ('_', '__') and position + len(marker) < len(text):
            if text[position + len(marker)].isalnum():
                position += len(marker)
                continue
        return position


def _add(nodes, text):
    if nodes and isinstance(nodes[-1], str):
        nodes[-1] += text
    else:
        nodes.append(text)


def inline_nodes(text):
    """Parse inline Markdown into plain strings, ('code', text), ('url', url, nodes) and (style, nodes)."""
    if not re.search(r'[\\`[*_~|]', text):
        return [text] if text else []
    nodes = []
    index = 0
    while index < len(text):
        plain = PLAIN_INLINE.match(text, index)
        if plain:
            _add(nodes, plain[0])
            index = plain.end()
            continue
        if text[index] == '\\' and index + 1 < len(text):
            _add(nodes, text[index + 1])
            index += 2
            continue
        if text[index] == '`':
            width = len(text[index:]) - len(text[index:].lstrip('`'))
            close = text.find('`' * width, index + width)
            if close >= 0:
                nodes.append(('code', text[index + width:close]))
                index = close + width
                continue
        if text[index] == '[':
            match = LINK.match(text, index)
            if match:
                nodes.append(('url', match[2].replace('\\)', ')'), inline_nodes(match[1])))
                index = match.end()
                continue
        for marker, style in MARKERS:
            if not text.startswith(marker, index):
                continue
            if marker in ('_', '__') and index and (text[index - 1].isalnum() or text[index - 1] == '_'):
                continue
            close = _closing(text, marker, index + len(marker))
            if close <= index + len(marker):
                continue
            nodes.append((style, inline_nodes(text[index + len(marker):close])))
            index = close + len(marker)
            break
        else:
            _add(nodes, text[index])
            index += 1
    return nodes


def _html_inline(nodes):
    output = []
    for node in nodes:
        if isinstance(node, str):
            output.append(html.escape(node, quote=False))
        elif node[0] == 'code':
            output.append('<code>' + html.escape(node[1]) + '</code>')
        elif node[0] == 'url':
            output.append('<a href="' + html.escape(node[1], quote=True) + '">' + _html_inline(node[2]) + '</a>')
        else:
            output.append('<' + TAGS[node[0]] + '>' + _html_inline(node[1]) + '</' + TAGS[node[0]] + '>')
    return ''.join(output)


def _inline(text):
    return _html_inline(inline_nodes(text))


def _closers(lines):
    """Each disclosure or expandable quote opening line mapped to its matching closing line, found in one
    pass outside fences, so an unclosed opener costs one lookup instead of a scan of the rest."""
    found, fence = {}, None
    pairs = ((DETAILS, DETAILS_END, []), (EXPANDABLE, QUOTE_END, []))
    for position, line in enumerate(lines):
        match = FENCE.fullmatch(line)
        if fence:
            if match and match.group(1)[0] == fence[0] and len(match.group(1)) >= len(fence):
                fence = None
            continue
        if match:
            fence = match.group(1)
            continue
        for opening, closing, stack in pairs if '<' in line else ():
            if opening.fullmatch(line):
                stack.append(position)
            elif closing.fullmatch(line) and stack:
                found[stack.pop()] = position
    return found


def blocks(markdown, depth=0):
    """Yield (kind, first line, end line, *content) for each Markdown block both renderers share.

    Disclosures and expandable quotes need their own tag lines, a summary and a matching close outside
    fences; past DEPTH levels or when unbalanced their tag lines stay literal text."""
    lines = markdown.split('\n')
    closers = None
    index = 0
    while index < len(lines):
        line = lines[index]
        fence = FENCE.fullmatch(line)
        if fence:
            marker, language = fence.groups()
            end = index + 1
            while end < len(lines):
                closing = FENCE.fullmatch(lines[end])
                if closing and closing.group(1)[0] == marker[0] and len(closing.group(1)) >= len(marker):
                    break
                end += 1
            yield 'pre', index, min(end + 1, len(lines)), language or '', '\n'.join(lines[index + 1:end])
            index = end + 1
            continue
        if index + 1 < len(lines) and '|' in line and TABLE_RULE.fullmatch(lines[index + 1]):
            end = index + 2
            while end < len(lines) and '|' in lines[end] and lines[end].strip():
                end += 1
            yield 'table', index, end, lines[index:end]
            index = end
            continue
        tagged = depth < DEPTH and '<' in line
        opened = DETAILS.fullmatch(line) if tagged else None
        if opened:
            summary, start = opened.group(1), index + 1
            named = SUMMARY.fullmatch(lines[start]) if summary is None and start < len(lines) else None
            if named:
                summary, start = named.group(1), start + 1
            end = -1
            if summary and summary.strip():
                closers = _closers(lines) if closers is None else closers
                end = closers.get(index, -1)
            if end >= 0:
                yield 'details', index, end + 1, summary.strip(), '\n'.join(lines[start:end])
                index = end + 1
                continue
        if tagged and EXPANDABLE.fullmatch(line):
            closers = _closers(lines) if closers is None else closers
            end = closers.get(index, -1)
            if end >= 0:
                yield 'expandable', index, end + 1, '\n'.join(lines[index + 1:end])
                index = end + 1
                continue
        if line.startswith('> '):
            end = index
            while end < len(lines) and lines[end].startswith('> '):
                end += 1
            yield 'quote', index, end, [quoted[2:] for quoted in lines[index:end]]
            index = end
            continue
        heading = HEADING.fullmatch(line)
        if heading:
            yield 'heading', index, index + 1, len(line) - len(line.lstrip('#')), heading.group(1)
        elif line.startswith(('- ', '* ')):
            yield 'bullet', index, index + 1, line[2:]
        else:
            yield 'line', index, index + 1, line
        index += 1


def _html(markdown, depth):
    output = []
    for kind, _, _, *content in blocks(markdown, depth):
        if kind == 'pre':
            language, code = content
            attribute = ' class="language-' + html.escape(language, quote=True) + '"' if language else ''
            output.append('<pre><code' + attribute + '>' + html.escape(code) + '</code></pre>')
        elif kind == 'table':
            output.append('<pre>' + html.escape('\n'.join(content[0])) + '</pre>')
        elif kind in ('details', 'expandable'):
            summary = '<b>' + _inline(content[0]) + '</b>\n' if kind == 'details' else ''
            output.append(summary + '<blockquote expandable>' + QUOTE_TAGS.sub('', _html(content[-1], depth + 1))
                          + '</blockquote>')
        elif kind == 'quote':
            output.append('<blockquote>' + '\n'.join(map(_inline, content[0])) + '</blockquote>')
        elif kind == 'heading':
            output.append('<b>' + _inline(content[1]) + '</b>')
        elif kind == 'bullet':
            output.append('• ' + _inline(content[0]))
        else:
            output.append(_inline(content[0]))
    return '\n'.join(output)


def markdown_to_html(markdown):
    """Render a small Markdown subset with balanced Telegram HTML tags."""
    return _html(markdown, 0)


@functools.lru_cache(maxsize=8)
def rendered_length(markdown):
    """Characters a reader sees once the Markdown is rendered, without link destinations. The splitter asks
    again for the rest it just measured, so recent answers are kept."""
    return len(html_to_text(markdown_to_html(markdown), link_urls=False))


def protected_spans(text, stop):
    """Sorted, merged character spans a split must not cut: inline links and code starting before stop,
    and every table, disclosure and expandable quote."""
    offsets = [0]
    for line in text.split('\n'):
        offsets.append(offsets[-1] + len(line) + 1)
    spans = list(inline_spans(text, stop))
    for kind, first, end, *_ in blocks(text):
        if offsets[first] >= stop:
            break
        if kind in ('table', 'details', 'expandable'):
            spans.append((offsets[first], offsets[end] - 1))
    spans.sort()
    merged = []
    for start, end in spans:
        if merged and start < merged[-1][1]:
            merged[-1] = (merged[-1][0], max(end, merged[-1][1]))
        else:
            merged.append((start, end))
    return merged
