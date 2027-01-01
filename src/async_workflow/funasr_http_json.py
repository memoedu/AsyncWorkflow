"""Normalize the complete Fun-ASR HTTP document, with word-based timings."""

import re


def final_segments(value):
    """Derive bounded transcript spans from a single complete JSON response."""
    if not isinstance(value, dict) or value.get('code'):
        raise ValueError('Invalid Fun-ASR final response')
    output = value.get('output')
    if not isinstance(output, dict) or not isinstance(output.get('sentence'), dict):
        raise ValueError('Missing Fun-ASR final sentence')
    sentence = output['sentence']
    text = sentence.get('text')
    if (sentence.get('sentence_end') is not True or not isinstance(text, str) or not text.strip()
            or output.get('text') != text or type(sentence.get('sentence_id')) is not int
            or sentence['sentence_id'] < 0):
        raise ValueError('Incomplete Fun-ASR final text')
    start, end = sentence.get('begin_time'), sentence.get('end_time')
    words = sentence.get('words')
    if (type(start) is not int or type(end) is not int or not 0 <= start < end
            or not isinstance(words, list) or not words):
        raise ValueError('Missing Fun-ASR final word timestamps')

    # Match each timed word to the original text, retaining spaces and punctuation.
    positions = [match.start() for match in re.finditer(r'\S', text)]
    compact = ''.join(text[position] for position in positions)
    cursor = 0
    segments = []
    current = []
    segment_start = 0
    previous_end = start
    for word in words:
        if not isinstance(word, dict):
            raise ValueError('Invalid Fun-ASR word')
        begin, finish = word.get('begin_time'), word.get('end_time')
        token, punctuation = word.get('text'), word.get('punctuation')
        if (type(begin) is not int or type(finish) is not int
                or not start <= begin < finish <= end or begin < previous_end
                or word.get('fixed') is not True or not isinstance(token, str)
                or not token.strip() or not isinstance(punctuation, str)):
            raise ValueError('Invalid Fun-ASR final word timestamps or text')
        piece = re.sub(r'\s+', '', token + punctuation)
        if not compact.startswith(piece, cursor):
            raise ValueError('Fun-ASR word coverage mismatch')
        boundary = current and (begin - previous_end >= 900
                                or finish - current[0]['begin_time'] > 12000
                                or re.search(r'[。！？.!?；;]$', current[-1]['punctuation']))
        if boundary:
            segments.append({'text': text[positions[segment_start]:positions[cursor-1]+1],
                             'start_ms': current[0]['begin_time'], 'end_ms': previous_end,
                             'words': current})
            current = []
            segment_start = cursor
        current.append(word)
        cursor += len(piece)
        previous_end = finish
    if cursor != len(compact):
        raise ValueError('Fun-ASR word coverage mismatch')
    segments.append({'text': text[positions[segment_start]:positions[cursor-1]+1],
                     'start_ms': current[0]['begin_time'], 'end_ms': previous_end,
                     'words': current})
    return segments
