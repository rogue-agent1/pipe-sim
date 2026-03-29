#!/usr/bin/env python3
"""pipe_sim - Unix pipe simulation with buffered I/O."""
import sys, collections, threading

class Pipe:
    def __init__(self, capacity=1024):
        self.capacity = capacity
        self.buffer = collections.deque()
        self.closed_write = False
        self.closed_read = False
        self.total_written = 0
        self.total_read = 0

    def write(self, data):
        if self.closed_write:
            raise IOError("Write end closed")
        current = sum(len(d) for d in self.buffer)
        if current + len(data) > self.capacity:
            avail = self.capacity - current
            if avail <= 0:
                return 0
            data = data[:avail]
        self.buffer.append(data)
        self.total_written += len(data)
        return len(data)

    def read(self, n=-1):
        if not self.buffer:
            return b"" if self.closed_write else None
        result = bytearray()
        while self.buffer and (n < 0 or len(result) < n):
            chunk = self.buffer.popleft()
            if n >= 0:
                need = n - len(result)
                if len(chunk) > need:
                    result.extend(chunk[:need])
                    self.buffer.appendleft(chunk[need:])
                else:
                    result.extend(chunk)
            else:
                result.extend(chunk)
        self.total_read += len(result)
        return bytes(result)

    def close_write(self):
        self.closed_write = True

    def close_read(self):
        self.closed_read = True

class Pipeline:
    def __init__(self):
        self.stages = []
        self.pipes = []

    def add_stage(self, fn):
        self.stages.append(fn)
        return self

    def run(self, input_data):
        data = input_data
        for fn in self.stages:
            data = fn(data)
        return data

def test():
    p = Pipe(capacity=64)
    n = p.write(b"Hello, World!")
    assert n == 13
    assert p.read(5) == b"Hello"
    assert p.read(2) == b", "
    assert p.read(-1) == b"World!"
    big = b"x" * 100
    n = p.write(big)
    assert n == 64
    p.close_write()
    data = p.read(-1)
    assert len(data) == 64
    assert p.read(-1) == b""
    pl = Pipeline()
    pl.add_stage(lambda d: d.upper())
    pl.add_stage(lambda d: d.replace(b"O", b"0"))
    result = pl.run(b"hello world")
    assert result == b"HELL0 W0RLD"
    print("All tests passed!")

if __name__ == "__main__":
    test() if "--test" in sys.argv else print("pipe_sim: Unix pipe simulator. Use --test")
