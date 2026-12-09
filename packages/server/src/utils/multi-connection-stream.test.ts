import { describe, it, expect } from 'vitest';
import { PassThrough, Readable } from 'stream';
import { type Response } from 'express';
import {
  MultiConnectionHostGuard,
  parseByteRange,
  streamWithDynamicMultiConnection,
  type MultiConnectionEvent,
} from './multi-connection-stream.js';

/** Build a deterministic buffer where every byte encodes its offset (mod 251). */
function makePatternBuffer(size: number): Buffer {
  const buf = Buffer.allocUnsafe(size);
  for (let i = 0; i < size; i++) {
    buf[i] = (i * 31 + 17) % 251;
  }
  return buf;
}

/** Create a Readable that emits `slice` in pieces with optional per-piece delay. */
function makeThrottledStream(
  slice: Buffer,
  pieceSize: number,
  delayMs: number,
  signal?: AbortSignal
): Readable {
  let offset = 0;
  let timer: ReturnType<typeof setTimeout> | null = null;
  const stream = new Readable({
    read() {
      if (timer || stream.destroyed) return;
      if (offset >= slice.length) {
        stream.push(null);
        return;
      }
      const emit = () => {
        timer = null;
        if (stream.destroyed) return;
        const end = Math.min(offset + pieceSize, slice.length);
        const chunk = slice.subarray(offset, end);
        offset = end;
        stream.push(chunk);
        if (offset >= slice.length) {
          stream.push(null);
        }
      };
      if (delayMs > 0) {
        timer = setTimeout(emit, delayMs);
      } else {
        emit();
      }
    },
    destroy(err, cb) {
      if (timer) {
        clearTimeout(timer);
        timer = null;
      }
      cb(err);
    },
  });
  signal?.addEventListener(
    'abort',
    () => {
      stream.destroy(new Error('aborted'));
    },
    { once: true }
  );
  return stream;
}

/** Wrap a PassThrough as a minimal Express Response for streaming tests. */
function makeMockRes(highWaterMark = 64 * 1024) {
  const pt = new PassThrough({ highWaterMark });
  return pt as unknown as Response & PassThrough;
}

async function collect(stream: Readable): Promise<Buffer> {
  const parts: Buffer[] = [];
  for await (const chunk of stream) {
    parts.push(Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk));
  }
  return Buffer.concat(parts);
}

describe('parseByteRange', () => {
  it('parses 206 Content-Range with numeric total', () => {
    expect(
      parseByteRange(206, { 'content-range': 'bytes 100-999/5000' })
    ).toEqual({ start: 100, end: 999, total: 5000 });
  });

  it('parses 206 Content-Range with wildcard total', () => {
    expect(parseByteRange(206, { 'content-range': 'bytes 0-999/*' })).toEqual({
      start: 0,
      end: 999,
      total: 1000,
    });
  });

  it('parses 200 with Accept-Ranges: bytes and Content-Length', () => {
    expect(
      parseByteRange(200, {
        'accept-ranges': 'bytes',
        'content-length': '1048576',
      })
    ).toEqual({ start: 0, end: 1048575, total: 1048576 });
  });

  it('rejects compressed responses and non-rangeable responses', () => {
    expect(
      parseByteRange(200, {
        'accept-ranges': 'bytes',
        'content-length': '1048576',
        'content-encoding': 'gzip',
      })
    ).toBeNull();

    expect(parseByteRange(200, { 'content-length': '1048576' })).toBeNull();
    expect(parseByteRange(404, {})).toBeNull();
  });
});

describe('streamWithDynamicMultiConnection', () => {
  it('upgrades under high demand, scales concurrency, and preserves byte-exact output', async () => {
    const totalSize = 3 * 1024 * 1024; // 3 MiB
    const source = makePatternBuffer(totalSize);
    const res = makeMockRes(1024 * 1024);
    const outputPromise = collect(res);

    let activeRanges = 0;
    let maxObservedRanges = 0;
    const events: MultiConnectionEvent[] = [];
    let accountedBytes = 0;

    // Each connection delivers 64 KiB every 8ms (~8 MiB/s per conn)
    const initialBody = makeThrottledStream(source, 64 * 1024, 8);

    const stats = await streamWithDynamicMultiConnection({
      initialBody,
      range: { start: 0, end: totalSize - 1, total: totalSize },
      res,
      chunkSize: 512 * 1024,
      maxConnections: 4,
      maxBufferBytes: 2 * 1024 * 1024,
      warmupBytes: 128 * 1024,
      warmupMs: 50,
      onBytes: (n) => {
        accountedBytes += n;
      },
      onEvent: (e) => events.push(e),
      fetchRange: async (start, end, signal) => {
        activeRanges++;
        if (activeRanges > maxObservedRanges) maxObservedRanges = activeRanges;
        const body = makeThrottledStream(
          source.subarray(start, end + 1),
          64 * 1024,
          8,
          signal
        );
        body.once('close', () => {
          activeRanges--;
        });
        return {
          statusCode: 206,
          headers: {
            'content-range': `bytes ${start}-${end}/${totalSize}`,
            'content-length': String(end - start + 1),
          },
          body,
        };
      },
    });

    const received = await outputPromise;
    expect(received.length).toBe(totalSize);
    expect(Buffer.compare(received, source)).toBe(0);
    expect(accountedBytes).toBe(totalSize);
    expect(stats.upgraded).toBe(true);
    expect(stats.peakConcurrency).toBeGreaterThanOrEqual(2);
    expect(maxObservedRanges).toBeGreaterThanOrEqual(2);
    expect(events.some((e) => e.type === 'upgrade')).toBe(true);
  });

  it('stays on single connection when client is backpressured', async () => {
    const totalSize = 1536 * 1024; // 1.5 MiB
    const source = makePatternBuffer(totalSize);
    // Tiny highWaterMark + slow consumer creates immediate backpressure
    const res = makeMockRes(16 * 1024);
    const receivedParts: Buffer[] = [];
    const outputPromise = new Promise<Buffer>((resolve, reject) => {
      res.on('data', (chunk: Buffer) => {
        receivedParts.push(chunk);
        res.pause();
        setTimeout(() => res.resume(), 10);
      });
      res.on('end', () => resolve(Buffer.concat(receivedParts)));
      res.on('error', reject);
    });

    let fetchRangeCalls = 0;
    const initialBody = makeThrottledStream(source, 64 * 1024, 0);

    const stats = await streamWithDynamicMultiConnection({
      initialBody,
      range: { start: 0, end: totalSize - 1, total: totalSize },
      res,
      chunkSize: 512 * 1024,
      maxConnections: 4,
      warmupBytes: 128 * 1024,
      warmupMs: 50,
      fetchRange: async () => {
        fetchRangeCalls++;
        throw new Error('should not be called when backpressured');
      },
    });

    const received = await outputPromise;
    expect(received.length).toBe(totalSize);
    expect(Buffer.compare(received, source)).toBe(0);
    expect(stats.upgraded).toBe(false);
    expect(stats.peakConcurrency).toBe(1);
    expect(fetchRangeCalls).toBe(0);
  });

  it('retries mid-chunk disconnects and backs off on HTTP 429 without corrupting bytes', async () => {
    const totalSize = 2 * 1024 * 1024; // 2 MiB
    const source = makePatternBuffer(totalSize);
    const res = makeMockRes(1024 * 1024);
    const outputPromise = collect(res);

    let callCount = 0;
    const events: MultiConnectionEvent[] = [];
    const initialBody = makeThrottledStream(source, 64 * 1024, 5);

    const stats = await streamWithDynamicMultiConnection({
      initialBody,
      range: { start: 0, end: totalSize - 1, total: totalSize },
      res,
      chunkSize: 512 * 1024,
      maxConnections: 4,
      maxBufferBytes: 2 * 1024 * 1024,
      warmupBytes: 128 * 1024,
      warmupMs: 40,
      onEvent: (e) => events.push(e),
      fetchRange: async (start, end, signal) => {
        callCount++;
        // First range request returns 429 (triggers backoff + retry)
        if (callCount === 1) {
          return {
            statusCode: 429,
            headers: {},
            body: Readable.from([]),
          };
        }
        // Second range request truncates halfway (triggers resume from offset!)
        if (callCount === 2) {
          const half = Math.floor((end - start + 1) / 2);
          return {
            statusCode: 206,
            headers: {},
            body: makeThrottledStream(
              source.subarray(start, start + half),
              32 * 1024,
              2,
              signal
            ),
          };
        }
        return {
          statusCode: 206,
          headers: {},
          body: makeThrottledStream(
            source.subarray(start, end + 1),
            64 * 1024,
            3,
            signal
          ),
        };
      },
    });

    const received = await outputPromise;
    expect(received.length).toBe(totalSize);
    expect(Buffer.compare(received, source)).toBe(0);
    expect(stats.upgraded).toBe(true);
    expect(events.some((e) => e.type === 'scale' && e.reason === 'backoff')).toBe(
      true
    );
    expect(events.some((e) => e.type === 'retry')).toBe(true);
  });

  it('aborts all upstream connections immediately when signal aborts', async () => {
    const totalSize = 4 * 1024 * 1024;
    const source = makePatternBuffer(totalSize);
    const res = makeMockRes(1024 * 1024);
    res.resume(); // drain sink

    const ac = new AbortController();
    let abortedUpstreams = 0;
    const initialBody = makeThrottledStream(source, 64 * 1024, 10);

    setTimeout(() => ac.abort(), 120);

    await expect(
      streamWithDynamicMultiConnection({
        initialBody,
        range: { start: 0, end: totalSize - 1, total: totalSize },
        res,
        signal: ac.signal,
        chunkSize: 512 * 1024,
        maxConnections: 4,
        warmupBytes: 128 * 1024,
        warmupMs: 30,
        fetchRange: async (start, end, signal) => {
          signal.addEventListener('abort', () => {
            abortedUpstreams++;
          });
          return {
            statusCode: 206,
            headers: {},
            body: makeThrottledStream(
              source.subarray(start, end + 1),
              32 * 1024,
              25,
              signal
            ),
          };
        },
      })
    ).rejects.toMatchObject({ code: 'ERR_STREAM_PREMATURE_CLOSE' });

    expect(initialBody.destroyed).toBe(true);
    expect(abortedUpstreams).toBeGreaterThanOrEqual(1);
  });

  it('stays single-connection when Connection #1 already exceeds maxSingleConnBps', async () => {
    const totalSize = 2 * 1024 * 1024;
    const source = makePatternBuffer(totalSize);
    const res = makeMockRes(1024 * 1024);
    const outputPromise = collect(res);

    let fetchRangeCalls = 0;
    // 64 KiB every 4ms = ~16 MiB/s (> 10 MiB/s ceiling)
    const initialBody = makeThrottledStream(source, 64 * 1024, 4);

    const stats = await streamWithDynamicMultiConnection({
      initialBody,
      range: { start: 0, end: totalSize - 1, total: totalSize },
      res,
      chunkSize: 512 * 1024,
      maxConnections: 4,
      warmupBytes: 128 * 1024,
      warmupMs: 40,
      maxSingleConnBps: 10 * 1024 * 1024,
      fetchRange: async () => {
        fetchRangeCalls++;
        throw new Error('should not upgrade when single connection is fast');
      },
    });

    const received = await outputPromise;
    expect(received.length).toBe(totalSize);
    expect(Buffer.compare(received, source)).toBe(0);
    expect(stats.upgraded).toBe(false);
    expect(fetchRangeCalls).toBe(0);
  });

  it('stays single-connection on short bursts that finish before warmupMs', async () => {
    const totalSize = 2 * 1024 * 1024;
    const source = makePatternBuffer(totalSize);
    const res = makeMockRes(1024 * 1024);
    const outputPromise = collect(res);

    let fetchRangeCalls = 0;
    const initialBody = makeThrottledStream(source, 64 * 1024, 0);

    const stats = await streamWithDynamicMultiConnection({
      initialBody,
      range: { start: 0, end: totalSize - 1, total: totalSize },
      res,
      chunkSize: 512 * 1024,
      maxConnections: 4,
      warmupBytes: 128 * 1024,
      warmupMs: 500,
      maxSingleConnBps: 0,
      fetchRange: async () => {
        fetchRangeCalls++;
        throw new Error('should not upgrade before warmupMs');
      },
    });

    const received = await outputPromise;
    expect(received.length).toBe(totalSize);
    expect(Buffer.compare(received, source)).toBe(0);
    expect(stats.upgraded).toBe(false);
    expect(fetchRangeCalls).toBe(0);
  });

  it('falls back seamlessly to Connection #1 when Phase 2 gets ECONNREFUSED during pre-start', async () => {
    const totalSize = 2 * 1024 * 1024;
    const source = makePatternBuffer(totalSize);
    const res = makeMockRes(1024 * 1024);
    const outputPromise = collect(res);

    const events: MultiConnectionEvent[] = [];
    const rejections: string[] = [];
    const initialBody = makeThrottledStream(source, 64 * 1024, 8);

    const stats = await streamWithDynamicMultiConnection({
      initialBody,
      range: { start: 0, end: totalSize - 1, total: totalSize },
      res,
      chunkSize: 512 * 1024,
      maxConnections: 4,
      warmupBytes: 128 * 1024,
      warmupMs: 40,
      onEvent: (e) => events.push(e),
      onUpstreamReject: (r) => rejections.push(r),
      fetchRange: async () => {
        const err = new Error('connect ECONNREFUSED 172.105.41.86:443') as NodeJS.ErrnoException;
        err.code = 'ECONNREFUSED';
        throw err;
      },
    });

    const received = await outputPromise;
    expect(received.length).toBe(totalSize);
    expect(Buffer.compare(received, source)).toBe(0);
    expect(stats.upgraded).toBe(false);
    expect(events.some((e) => e.type === 'fallback')).toBe(true);
    expect(rejections.length).toBeGreaterThanOrEqual(1);
  });
});

describe('MultiConnectionHostGuard', () => {
  it('enforces per-host cooldown and expires after cooldown window', () => {
    const guard = new MultiConnectionHostGuard(5000);
    expect(guard.isCooledDown('cdn.example.com', 1000)).toBe(false);
    guard.tripCooldown('cdn.example.com', 5000, 1000);
    expect(guard.isCooledDown('cdn.example.com', 3000)).toBe(true);
    expect(guard.isCooledDown('cdn.example.com', 6000)).toBe(false);
  });

  it('caps concurrent workers per host and releases cleanly', () => {
    const guard = new MultiConnectionHostGuard();
    expect(guard.tryAcquire('cdn.example.com', 2)).toBe(true);
    expect(guard.tryAcquire('cdn.example.com', 2)).toBe(true);
    expect(guard.tryAcquire('cdn.example.com', 2)).toBe(false);
    expect(guard.activeCount('cdn.example.com')).toBe(2);
    guard.release('cdn.example.com');
    expect(guard.activeCount('cdn.example.com')).toBe(1);
    expect(guard.tryAcquire('cdn.example.com', 2)).toBe(true);
  });
});
