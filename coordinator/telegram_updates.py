"""Validate the Telegram structures consumed by admission before any intake effects."""


def message_problem(message):
    if not isinstance(message, dict):
        return 'message-object'
    for field in ('from', 'chat'):
        if (field == 'from' and field not in message and isinstance(message.get('forum_topic_edited'), dict)
                and isinstance(message.get('sender_chat'), dict)):
            continue
        if not isinstance(message.get(field), dict):
            return 'message-' + field + '-object'
    for field in ('text', 'caption'):
        if field == 'caption' and message.get(field) is None:
            continue
        if field in message and not isinstance(message[field], str):
            return 'message-' + field + '-string'
    for field in ('reply_to_message', 'forum_topic_created', 'forum_topic_edited',
                  'document', 'audio', 'video', 'voice', 'video_note', 'animation',
                  'left_chat_member', 'chat_owner_left', 'chat_owner_changed'):
        if field in message and not isinstance(message[field], dict):
            return 'message-' + field + '-object'
    reply = message.get('reply_to_message', {})
    if 'message_id' in reply and type(reply['message_id']) is not int:
        return 'reply-message-id'
    for field in ('photo', 'entities', 'caption_entities', 'new_chat_members'):
        if field not in message:
            continue
        items = message[field]
        if not isinstance(items, list) or any(not isinstance(item, dict) for item in items):
            return 'message-' + field + '-objects'
        if field == 'photo' and any(type(item.get(size, 0)) is not int
                                    for item in items for size in ('width', 'height')):
            return 'message-photo-dimensions'
        if field == 'new_chat_members':
            if any(type(item.get('id')) is not int for item in items):
                return 'message-member-id'
            continue
        if field != 'photo' and any(not isinstance(item.get('type'), str) for item in items):
            return 'message-' + field + '-types'
    return None


def update_problem(update):
    if 'my_chat_member' in update:
        member = update['my_chat_member']
        if not isinstance(member, dict):
            return 'membership-object'
        for field in ('chat', 'from'):
            value = member.get(field)
            if not isinstance(value, dict) or type(value.get('id')) is not int:
                return 'membership-' + field
        if member['chat'].get('type') not in ('group', 'supergroup', 'private'):
            return 'membership-chat-type'
        for field in ('old_chat_member', 'new_chat_member'):
            value = member.get(field)
            if (not isinstance(value, dict) or not isinstance(value.get('status'), str)
                    or not isinstance(value.get('user'), dict) or type(value['user'].get('id')) is not int):
                return 'membership-' + field
        return None
    if 'callback_query' in update:
        query = update['callback_query']
        if not isinstance(query, dict) or not isinstance(query.get('from'), dict):
            return 'callback-object'
        message = query.get('message')
        if not isinstance(message, dict) or not isinstance(message.get('chat'), dict):
            return 'callback-message-object'
        return None
    if 'message' in update:
        return message_problem(update['message'])
    if 'message_reaction' in update:
        reaction = update['message_reaction']
        if not isinstance(reaction, dict) or not isinstance(reaction.get('chat'), dict):
            return 'reaction-object'
        for field in ('user', 'actor_chat'):
            if field in reaction and not isinstance(reaction[field], dict):
                return 'reaction-' + field + '-object'
        for field in ('old_reaction', 'new_reaction'):
            items = reaction.get(field)
            if not isinstance(items, list) or any(not isinstance(item, dict) for item in items):
                return 'reaction-' + field + '-objects'
        return None
    if 'poll_answer' in update:
        answer = update['poll_answer']
        if not isinstance(answer, dict) or not _poll_id(answer.get('poll_id')):
            return 'poll-answer-object'
        if any(field in answer and not isinstance(answer[field], dict) for field in ('user', 'voter_chat')):
            return 'poll-answer-voter-object'
        for field, kind in (('option_ids', int), ('option_persistent_ids', str)):
            items = answer.get(field, [])
            if not isinstance(items, list) or len(items) > 12 or any(type(item) is not kind for item in items):
                return 'poll-answer-' + field
        return None
    if 'poll' in update:
        poll = update['poll']
        if not isinstance(poll, dict) or not _poll_id(poll.get('id')) or type(poll.get('is_closed')) is not bool:
            return 'poll-object'
        return None
    return 'unknown-update-type'


def _poll_id(value):
    return type(value) is str and 1 <= len(value) <= 256


QUOTE_STYLES = frozenset({'bold', 'italic', 'underline', 'strikethrough', 'spoiler', 'subscript', 'superscript',
                          'date_time'})


def _flat_rich(value, depth=0):
    if depth > 16:
        return None
    if isinstance(value, str):
        return value
    if isinstance(value, list):
        parts = [_flat_rich(item, depth + 1) for item in value]
        return None if None in parts else ''.join(parts)
    if not isinstance(value, dict) or not isinstance(value.get('type'), str):
        return None
    kind = value['type']
    if kind in QUOTE_STYLES:
        return _flat_rich(value.get('text'), depth + 1)
    field = {'custom_emoji': 'alternative_text', 'mathematical_expression': 'expression'}.get(kind)
    return value[field] if field and isinstance(value.get(field), str) else None


def quote_text(message):
    """The owner's exact selection from Message.quote, or None when it is absent or malformed.

    Manual text stays verbatim. A quote from a rich message has empty text, so its rich parts are joined
    with line breaks. The result is context for the agent only, never a command."""
    quote = message.get('quote')
    if not isinstance(quote, dict) or not isinstance(quote.get('text'), str):
        return None
    position = quote.get('position')
    if type(position) is not int or position < 0 or quote.get('is_manual', True) is not True:
        return None
    text = quote['text']
    units = len(text.encode('utf-16-le', 'surrogatepass')) // 2
    entities = quote.get('entities', [])
    if not isinstance(entities, list) or any(
            not isinstance(entity, dict) or type(entity.get('offset')) is not int or type(entity.get('length')) is not int
            or entity['offset'] < 0 or entity['length'] <= 0 or entity['offset'] + entity['length'] > units
            for entity in entities):
        return None
    if not text and isinstance(quote.get('rich_texts'), list):
        parts = [_flat_rich(part) for part in quote['rich_texts']]
        text = '' if None in parts else '\n'.join(parts)
    if not text.strip() or len(text) > 1024 or text != text.encode('utf-8', 'ignore').decode('utf-8'):
        return None
    return text
