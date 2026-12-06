"""Read provider output without waiting for inherited pipes after exit."""

from array import array
import asyncio
import fcntl
import logging
import os
import termios


async def drain_exited(stream):
    """Take buffered and available bytes without waiting for inherited writers."""
    data = bytearray(await stream.read(len(stream._buffer)))
    transport = stream._transport
    if transport is not None and not transport.is_closing():
        transport.pause_reading()
        try:
            fd = transport.get_extra_info('pipe').fileno()
            available = array('i', [0])
            fcntl.ioctl(fd, termios.FIONREAD, available)
            remaining = available[0]
            while remaining:
                chunk = os.read(fd, remaining)
                if not chunk:
                    break
                data.extend(chunk)
                remaining -= len(chunk)
        except OSError as error:
            logging.getLogger(__name__).warning('Could not drain provider output after exit: %s', error)
        finally:
            transport.resume_reading()
    final = asyncio.StreamReader(limit=stream._limit)
    final.feed_data(data)
    final.feed_eof()
    return final


def close_pipe(stream):
    if stream._transport is not None:
        stream._transport.close()


async def _read_before_exit(stream, exited):
    reading = asyncio.create_task(stream.readuntil())
    try:
        while not reading.done() and not exited():
            await asyncio.wait((reading,), timeout=.05)
        return reading.result() if reading.done() else None
    finally:
        if not reading.done():
            reading.cancel()
        await asyncio.gather(reading, return_exceptions=True)


async def lines(stream, exited=None):
    """Yield lines, dropping oversized lines and taking one last snapshot at exit."""
    discarding = False
    while True:
        if exited is not None and exited():
            stream = await drain_exited(stream)
            exited = None
        try:
            line = await stream.readuntil() if exited is None else await _read_before_exit(stream, exited)
        except asyncio.LimitOverrunError as error:
            await stream.readexactly(error.consumed)
            if not discarding:
                discarding = True
                yield b'[host dropped an over-limit line]\n'
            continue
        except asyncio.IncompleteReadError as error:
            line = error.partial
        if line is None:
            continue
        if not line:
            return
        if not discarding:
            yield line
        discarding = False
