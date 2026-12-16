"""Read bounded log windows and handle partial UTF-8 characters."""

import hashlib
import os
import re
import stat
import time

WINDOW_BYTES = 65536
WINDOW_LINES = 200
ESCAPES = re.compile(r'\x1b(?:\[[0-?]*[ -/]*[@-~]|\][^\x07\x1b]*(?:\x07|\x1b\\|$)|[ -/]*[@-~])')
SGR = re.compile(r'\x1b\[(?:[0-9]{0,3};)*[0-9]{0,3}m')


def display_text(data):
    notices = []
    try:
        decoded = data.decode('utf-8')
    except UnicodeDecodeError:
        decoded = data.decode('utf-8', errors='replace')
        notices.append('Undecodable UTF-8 bytes shown as �.')
    controls = False

    def visible(value):
        nonlocal controls
        result = []
        for char in value:
            code = ord(char)
            if code < 32 and char not in '\n\t' or 127 <= code < 160:
                controls = True
                result.append(chr(0x2400 + code) if code < 32 else '␡' if code == 127 else '�')
            else:
                result.append(char)
        return ''.join(result)

    parts, position = [], 0
    for match in ESCAPES.finditer(decoded):
        parts.append(visible(decoded[position:match.start()]))
        sequence = match.group()
        if len(sequence) <= 128 and SGR.fullmatch(sequence):
            parts.append(sequence)
        else:
            controls = True
        position = match.end()
    parts.append(visible(decoded[position:]))
    if controls:
        notices.append('Terminal controls omitted or shown visibly.')
    return ''.join(parts), notices


def _detect_change(fd, metadata, previous):
    if previous is None:
        return ''
    if [metadata.st_dev, metadata.st_ino] != previous['identity']:
        return 'Log replaced'
    if metadata.st_size < previous['size']:
        return 'Log truncated'
    before = os.pread(fd, previous['end'] - previous['start'], previous['start'])
    if hashlib.sha256(before).hexdigest() != previous['digest']:
        return 'Log truncated or rewritten'
    return ''


def _read_window(fd, size, offset, direction):
    position = size if offset is None else min(max(0, offset), size)
    start = max(0, position - WINDOW_BYTES) if direction == 'backward' else position
    count = position - start if direction == 'backward' else WINDOW_BYTES
    # Four context bytes on each side locate UTF-8 boundaries and the
    # preceding newline without searching outside the bounded window.
    read_start = max(0, start - 4)
    buffer = os.pread(fd, count + start - read_start + 4, read_start)
    left, right = start - read_start, min(start - read_start + count, len(buffer))
    for _ in range(3):
        if left > 0 and left < len(buffer) and 0x80 <= buffer[left] < 0xc0:
            left -= 1
    for _ in range(3):
        if right < len(buffer) and 0x80 <= buffer[right] < 0xc0:
            right += 1
    start = read_start + left
    data = buffer[left:right]
    return start, data, buffer[left - 1] if left else None


def _limit_lines(start, data, preceding, direction):
    if direction == 'backward':
        lines = data.split(b'\n')
        selected = b'\n'.join(lines[-(WINDOW_LINES + int(data.endswith(b'\n'))):])
        if len(selected) < len(data):
            return start + len(data) - len(selected), selected, False, True
    else:
        lines = data.split(b'\n', WINDOW_LINES)
        if len(lines) > WINDOW_LINES:
            return start, data[:len(data) - len(lines[-1])], preceding != 10, True
    return start, data, preceding != 10, False


def read_log(path, *, direction='backward', offset=None, previous=None, following=False):
    if path is None:
        return {'error': 'No recorded submission for this stream.'}
    try:
        fd = os.open(path, os.O_RDONLY | os.O_NONBLOCK | os.O_CLOEXEC)
    except FileNotFoundError:
        return {'error': 'Log file not found.', 'error_kind': 'missing'}
    try:
        metadata = os.fstat(fd)
        if not stat.S_ISREG(metadata.st_mode):
            return {'error': 'Log path is not a regular file: ' + path}
        change = _detect_change(fd, metadata, previous)
        if change and not following:
            return {'error': change + '. Press u to reload the selected path.'}
        if direction == 'forward' and offset is not None and offset >= metadata.st_size:
            direction, offset = 'backward', None
        start, data, preceding = _read_window(fd, metadata.st_size, offset, direction)
        start, data, continued, line_limited = _limit_lines(start, data, preceding, direction)
        end = start + len(data)
        content, notices = display_text(data)
        if not line_limited and (start > 0 if direction == 'backward' else end < metadata.st_size):
            notices.insert(0, '64 KiB byte limit: showing a smaller portion.')
        return dict(content=content, notices=notices, finished=time.time(), change=change,
                    gap=bool(following and previous and not change and start > previous['end']),
                    # UTF-8 context can include bytes appended after fstat.
                    size=max(metadata.st_size, end), start=start, end=end,
                    continued_before=bool(data and start > 0 and continued),
                    continued_after=bool(data and end < metadata.st_size and not data.endswith(b'\n')),
                    identity=[metadata.st_dev, metadata.st_ino], digest=hashlib.sha256(data).hexdigest())
    finally:
        os.close(fd)
