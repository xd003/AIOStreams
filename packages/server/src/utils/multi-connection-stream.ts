import { type Readable } from 'stream';
import { type Response } from 'express';
import { type Dispatcher } from 'undici';

export interface ByteRangeInfo {
  /** Inclusive start byte offset of this response */
  start: number;
  /** Inclusive end byte offset of this response */
  end: number;
  /** Total resource size in bytes */
  total: number;
}

export interface RangeFetchResult {
  statusCode: number;
  headers: Record<string, string | string[] | undefined>;
  body: Readable;
}

export interface MultiConnectionStreamOptions {
  /** Initial upstream response body already opened for this request */
  initialBody: Readable;
  /** Parsed byte range of the initial response */
  range: ByteRangeInfo;
  /** Express response to stream bytes into */
  res: Response;
  /**
   * Fetch a specific inclusive byte range `[start, end]` from the resolved
   * upstream URL. Should handle redirects and pass `signal` to abort cleanly.
   */
  fetchRange: (
    start: number,
    end: number,
    signal: AbortSignal
  ) => Promise<RangeFetchResult>;
  /** Called for every chunk of bytes written to `res` (for session accounting) */
  onBytes?: (bytes: number) => void;
  /** External abort signal (e.g. from streamRegistry `onKill` or client close) */
  signal?: AbortSignal;
  /** Maximum parallel upstream connections (including head chunk). Default 6. */
  maxConnections?: number;
  /** Size of each parallel range chunk in bytes. Default 8 MiB. */
  chunkSize?: number;
  /** Maximum in-memory read-ahead buffer in bytes. Default 48 MiB. */
  maxBufferBytes?: number;
  /** Warmup bytes read from initial stream before considering upgrade. Default 512 KiB. */
  warmupBytes?: number;
  /** Warmup time (ms) before considering upgrade. Default 400ms. */
  warmupMs?: number;
  /** Optional debug callback for observability / tests */
  onEvent?: (event: MultiConnectionEvent) => void;
}

export type MultiConnectionEvent =
  | { type: 'upgrade'; handoffOffset: number; initialBps: number }
  | { type: 'scale'; concurrency: number; reason: 'up' | 'down' | 'backoff' }
  | {
      type: 'retry';
      chunkIndex: number;
      attempt: number;
      reason: string;
    };

export interface MultiConnectionStreamStats {
  upgraded: boolean;
  peakConcurrency: number;
  bytesWritten: number;
  chunksFetched: number;
}

function headerFirst(
  headers: Record<string, string | string[] | undefined>,
  name: string
): string | undefined {
  const val = headers[name] ?? headers[name.toLowerCase()];
  if (Array.isArray(val)) return val[0];
  return val;
}

/**
 * Inspect upstream status & headers to determine whether the response represents
 * a known, byte-rangeable byte span eligible for dynamic multi-connection fetching.
 */
export function parseByteRange(
  statusCode: number,
  headers: Dispatcher.ResponseData['headers']
): ByteRangeInfo | null {
  // Never range-chunk compressed transfer encodings: byte offsets won't match.
  const encoding = headerFirst(headers, 'content-encoding')?.trim().toLowerCase();
  if (encoding && encoding !== 'identity') {
    return null;
  }

  if (statusCode === 206) {
    const contentRange = headerFirst(headers, 'content-range');
    if (!contentRange) return null;
    const match = /^bytes\s+(\d+)-(\d+)\/(\d+|\*)\s*$/i.exec(
      contentRange.trim()
    );
    if (!match) return null;
    const start = Number(match[1]);
    const end = Number(match[2]);
    const total = match[3] === '*' ? end + 1 : Number(match[3]);
    if (
      !Number.isSafeInteger(start) ||
      !Number.isSafeInteger(end) ||
      !Number.isSafeInteger(total) ||
      start < 0 ||
      end < start
    ) {
      return null;
    }
    return { start, end, total };
  }

  if (statusCode === 200) {
    const acceptRanges = headerFirst(headers, 'accept-ranges')
      ?.trim()
      .toLowerCase();
    if (!acceptRanges || !acceptRanges.includes('bytes')) {
      return null;
    }
    const contentLength = headerFirst(headers, 'content-length');
    if (!contentLength) return null;
    const length = Number(contentLength.trim());
    if (!Number.isSafeInteger(length) || length <= 0) {
      return null;
    }
    return { start: 0, end: length - 1, total: length };
  }

  return null;
}

function makePrematureCloseError(): NodeJS.ErrnoException {
  const err = new Error('Premature close') as NodeJS.ErrnoException;
  err.code = 'ERR_STREAM_PREMATURE_CLOSE';
  return err;
}

function sleep(ms: number, signal: AbortSignal): Promise<void> {
  if (signal.aborted) return Promise.resolve();
  return new Promise((resolve) => {
    const onAbort = () => {
      clearTimeout(timer);
      resolve();
    };
    const timer = setTimeout(() => {
      signal.removeEventListener('abort', onAbort);
      resolve();
    }, ms);
    signal.addEventListener('abort', onAbort, { once: true });
  });
}

function waitForDrain(res: Response, signal: AbortSignal): Promise<void> {
  if (signal.aborted || res.destroyed || res.writableEnded) {
    return Promise.resolve();
  }
  return new Promise((resolve) => {
    const cleanup = () => {
      res.off('drain', onDrain);
      res.off('close', onClose);
      res.off('error', onClose);
      signal.removeEventListener('abort', onClose);
    };
    const onDrain = () => {
      cleanup();
      resolve();
    };
    const onClose = () => {
      cleanup();
      resolve();
    };
    res.once('drain', onDrain);
    res.once('close', onClose);
    res.once('error', onClose);
    signal.addEventListener('abort', onClose, { once: true });
  });
}

function endResponse(res: Response, signal: AbortSignal): Promise<void> {
  if (signal.aborted || res.destroyed) return Promise.resolve();
  if (res.writableFinished) return Promise.resolve();
  return new Promise((resolve, reject) => {
    const cleanup = () => {
      res.off('finish', onFinish);
      res.off('close', onClose);
      res.off('error', onError);
      signal.removeEventListener('abort', onClose);
    };
    const onFinish = () => {
      cleanup();
      resolve();
    };
    const onClose = () => {
      cleanup();
      if (res.writableFinished) {
        resolve();
      } else {
        reject(makePrematureCloseError());
      }
    };
    const onError = (err: Error) => {
      cleanup();
      reject(err);
    };
    res.once('finish', onFinish);
    res.once('close', onClose);
    res.once('error', onError);
    signal.addEventListener('abort', onClose, { once: true });
    if (!res.writableEnded) {
      res.end();
    }
  });
}

interface ChunkEntry {
  index: number;
  start: number;
  end: number;
  expectedLength: number;
  receivedBytes: number;
  emittedBytes: number;
  queue: Buffer[];
  done: boolean;
  retries: number;
  abortController: AbortController | null;
}

/**
 * Stream an upstream byte-range response to `res`, starting immediately on
 * `initialBody` (1 connection, zero added TTFB) and dynamically upgrading to
 * parallel byte-range chunk connections whenever the client is consuming faster
 * than a single connection can deliver.
 */
export async function streamWithDynamicMultiConnection(
  options: MultiConnectionStreamOptions
): Promise<MultiConnectionStreamStats> {
  const {
    initialBody,
    range,
    res,
    fetchRange,
    onBytes,
    signal: externalSignal,
    onEvent,
  } = options;

  const maxConnections = Math.max(1, Math.min(16, options.maxConnections ?? 6));
  const chunkSize = Math.max(256 * 1024, options.chunkSize ?? 8 * 1024 * 1024);
  const maxBufferBytes = Math.max(
    chunkSize * 2,
    options.maxBufferBytes ?? 48 * 1024 * 1024
  );
  const warmupBytes = Math.max(64 * 1024, options.warmupBytes ?? 512 * 1024);
  const warmupMs = Math.max(50, options.warmupMs ?? 400);
  const minRemainingForUpgrade = chunkSize * 2;
  const maxRetries = 3;

  const masterAbort = new AbortController();
  const masterSignal = masterAbort.signal;

  const abortAll = () => {
    if (!masterAbort.signal.aborted) {
      masterAbort.abort();
    }
    if (!initialBody.destroyed) {
      initialBody.destroy();
    }
  };

  const onExternalAbort = () => abortAll();
  if (externalSignal) {
    if (externalSignal.aborted) {
      abortAll();
      throw makePrematureCloseError();
    }
    externalSignal.addEventListener('abort', onExternalAbort, { once: true });
  }

  const onResClose = () => {
    if (!res.writableFinished) {
      abortAll();
    }
  };
  res.on('close', onResClose);

  const stats: MultiConnectionStreamStats = {
    upgraded: false,
    peakConcurrency: 1,
    bytesWritten: 0,
    chunksFetched: 0,
  };

  // Phase 2 controller state (created lazily only if we upgrade)
  let phase2: {
    startEmission: () => Promise<void>;
    abort: () => void;
  } | null = null;

  try {
    let cursor = range.start;
    const rangeEnd = range.end;
    const phase1Start = Date.now();
    let bytesFromInitial = 0;
    let lastBackpressureAt = 0;
    let handoffOffset: number | null = null;

    // -------------------------------------------------------------------------
    // Phase 1: Stream directly from the already-open initial upstream response.
    // -------------------------------------------------------------------------
    for await (const raw of initialBody) {
      if (masterSignal.aborted || res.destroyed) {
        throw makePrematureCloseError();
      }

      const buf = Buffer.isBuffer(raw) ? raw : Buffer.from(raw);
      if (buf.length === 0) continue;

      const maxTarget =
        handoffOffset !== null ? handoffOffset : rangeEnd + 1;
      const remainingToTarget = maxTarget - cursor;
      if (remainingToTarget <= 0) {
        break;
      }

      const toWrite =
        buf.length > remainingToTarget ? buf.subarray(0, remainingToTarget) : buf;

      const canContinue = res.write(toWrite);
      cursor += toWrite.length;
      bytesFromInitial += toWrite.length;
      stats.bytesWritten += toWrite.length;
      onBytes?.(toWrite.length);

      if (!canContinue) {
        lastBackpressureAt = Date.now();
        await waitForDrain(res, masterSignal);
        if (masterSignal.aborted || res.destroyed) {
          throw makePrematureCloseError();
        }
      }

      // If we've reached our planned handoff offset, stop Phase 1 cleanly.
      if (handoffOffset !== null && cursor >= handoffOffset) {
        break;
      }

      // Check whether to upgrade to dynamic multi-connection streaming.
      if (handoffOffset === null && maxConnections > 1) {
        const now = Date.now();
        const elapsedMs = now - phase1Start;
        const warmedUp =
          bytesFromInitial >= warmupBytes || elapsedMs >= warmupMs;
        const clientHungry = canContinue && now - lastBackpressureAt >= 200;
        const remainingBytes = rangeEnd - cursor + 1;

        if (warmedUp && clientHungry && remainingBytes >= minRemainingForUpgrade) {
          const elapsedSec = Math.max(0.05, elapsedMs / 1000);
          const initialBps = bytesFromInitial / elapsedSec;
          // Keep Connection #1 feeding the client for ~350ms while parallel
          // chunk connections perform handshake + first bytes, so there is
          // zero playback stall at the handoff boundary.
          const handoffAhead = Math.min(
            Math.max(256 * 1024, Math.round(initialBps * 0.35)),
            Math.min(2 * 1024 * 1024, chunkSize)
          );
          const planned = Math.min(cursor + handoffAhead, rangeEnd + 1);
          if (planned <= rangeEnd) {
            handoffOffset = planned;
            stats.upgraded = true;
            onEvent?.({
              type: 'upgrade',
              handoffOffset: planned,
              initialBps,
            });
            // Pre-start Phase 2 fetchers immediately so they download in
            // parallel with Connection #1's tail [cursor, handoffOffset).
            phase2 = createPhase2Runner({
              baseOffset: planned,
              rangeEnd,
              chunkSize,
              maxConnections,
              maxBufferBytes,
              maxRetries,
              res,
              fetchRange,
              onBytes: (n) => {
                stats.bytesWritten += n;
                onBytes?.(n);
              },
              onChunkComplete: () => {
                stats.chunksFetched++;
              },
              onConcurrencyChange: (c) => {
                if (c > stats.peakConcurrency) stats.peakConcurrency = c;
              },
              onEvent,
              masterSignal,
            });
          }
        }
      }
    }

    // Done with Connection #1.
    if (!initialBody.destroyed) {
      initialBody.destroy();
    }

    if (masterSignal.aborted || res.destroyed) {
      throw makePrematureCloseError();
    }

    // If we upgraded to Phase 2:
    if (phase2 && handoffOffset !== null) {
      // Edge case: if Connection #1 ended slightly before `handoffOffset`,
      // we can't leave a byte gap; fail cleanly rather than corrupting bytes.
      if (cursor < handoffOffset) {
        throw new Error(
          `Initial upstream ended at byte ${cursor} before handoff offset ${handoffOffset}`
        );
      }
      await phase2.startEmission();
    }

    if (masterSignal.aborted || res.destroyed) {
      throw makePrematureCloseError();
    }

    await endResponse(res, masterSignal);
    return stats;
  } catch (err) {
    phase2?.abort();
    abortAll();
    throw err;
  } finally {
    res.off('close', onResClose);
    if (externalSignal) {
      externalSignal.removeEventListener('abort', onExternalAbort);
    }
    if (!initialBody.destroyed) {
      initialBody.destroy();
    }
  }
}

interface Phase2Options {
  baseOffset: number;
  rangeEnd: number;
  chunkSize: number;
  maxConnections: number;
  maxBufferBytes: number;
  maxRetries: number;
  res: Response;
  fetchRange: MultiConnectionStreamOptions['fetchRange'];
  onBytes: (bytes: number) => void;
  onChunkComplete: () => void;
  onConcurrencyChange: (concurrency: number) => void;
  onEvent?: (event: MultiConnectionEvent) => void;
  masterSignal: AbortSignal;
}

function createPhase2Runner(opts: Phase2Options) {
  const {
    baseOffset,
    rangeEnd,
    chunkSize,
    maxConnections,
    maxBufferBytes,
    maxRetries,
    res,
    fetchRange,
    onBytes,
    onChunkComplete,
    onConcurrencyChange,
    onEvent,
    masterSignal,
  } = opts;

  const totalChunks = Math.ceil((rangeEnd - baseOffset + 1) / chunkSize);
  const maxActiveChunks = Math.max(2, Math.floor(maxBufferBytes / chunkSize));

  const chunks = new Map<number, ChunkEntry>();
  let nextEmitIndex = 0;
  let nextScheduleIndex = 0;
  let inFlight = 0;
  let effectiveMaxConnections = maxConnections;
  let targetConcurrency = Math.min(2, effectiveMaxConnections);
  onConcurrencyChange(targetConcurrency);

  let emitting = false;
  let waitingForDrain = false;
  let finished = false;
  let fatalError: Error | null = null;

  let starvedSince: number | null = null;
  let lastStarvedAt = 0;
  let lastBackpressureAt = 0;
  let lastScaleUpAt = Date.now();
  let lastScaleDownAt = Date.now();

  let resolveDone: (() => void) | null = null;
  let rejectDone: ((err: Error) => void) | null = null;
  let monitorTimer: ReturnType<typeof setInterval> | null = null;

  const cleanup = () => {
    if (monitorTimer) {
      clearInterval(monitorTimer);
      monitorTimer = null;
    }
    res.off('drain', onDrain);
    masterSignal.removeEventListener('abort', onAbort);
    for (const entry of chunks.values()) {
      entry.abortController?.abort();
      entry.queue.length = 0;
    }
    chunks.clear();
  };

  const fail = (err: Error) => {
    if (finished) return;
    finished = true;
    fatalError = err;
    cleanup();
    rejectDone?.(err);
  };

  const complete = () => {
    if (finished) return;
    finished = true;
    cleanup();
    resolveDone?.();
  };

  const onAbort = () => {
    fail(makePrematureCloseError());
  };
  masterSignal.addEventListener('abort', onAbort, { once: true });

  const bufferedAheadBytes = (): number => {
    let total = 0;
    for (const [idx, entry] of chunks) {
      if (idx > nextEmitIndex) {
        for (const b of entry.queue) total += b.length;
      }
    }
    return total;
  };

  const maybeAdjustConcurrency = () => {
    if (finished || !emitting || masterSignal.aborted) return;
    const now = Date.now();
    const ahead = bufferedAheadBytes();

    // Scale UP when client is not backpressured and either head chunk is
    // starved or lookahead buffer is thin (< 1 chunk ahead).
    if (
      targetConcurrency < effectiveMaxConnections &&
      !waitingForDrain &&
      nextScheduleIndex < totalChunks &&
      now - lastScaleUpAt >= 350
    ) {
      const headStarved = starvedSince !== null && now - starvedSince >= 80;
      const thinLookahead = ahead < chunkSize;
      if (headStarved || thinLookahead) {
        targetConcurrency = Math.min(
          effectiveMaxConnections,
          targetConcurrency + 1
        );
        lastScaleUpAt = now;
        onConcurrencyChange(targetConcurrency);
        onEvent?.({
          type: 'scale',
          concurrency: targetConcurrency,
          reason: 'up',
        });
        scheduleMore();
        return;
      }
    }

    // Scale DOWN when client is sustained-backpressured or read-ahead buffer
    // is comfortably full (>= 75% of budget) with no recent starvation.
    if (targetConcurrency > 1 && now - lastScaleDownAt >= 2000) {
      const sustainedBackpressure =
        waitingForDrain && now - lastBackpressureAt >= 2000;
      const bufferFull =
        ahead >= maxBufferBytes * 0.75 && now - lastStarvedAt >= 2500;
      if (sustainedBackpressure || bufferFull) {
        targetConcurrency = Math.max(1, targetConcurrency - 1);
        lastScaleDownAt = now;
        onEvent?.({
          type: 'scale',
          concurrency: targetConcurrency,
          reason: 'down',
        });
      }
    }
  };

  const onDrain = () => {
    waitingForDrain = false;
    pumpEmit();
    scheduleMore();
  };

  const pumpEmit = () => {
    if (!emitting || finished || waitingForDrain || masterSignal.aborted) {
      return;
    }

    while (!finished && !waitingForDrain && nextEmitIndex < totalChunks) {
      const entry = chunks.get(nextEmitIndex);
      if (!entry) {
        starvedSince ??= Date.now();
        lastStarvedAt = Date.now();
        scheduleMore();
        break;
      }

      while (entry.queue.length > 0) {
        const buf = entry.queue.shift()!;
        entry.emittedBytes += buf.length;
        onBytes(buf.length);
        starvedSince = null;

        if (!res.write(buf)) {
          waitingForDrain = true;
          lastBackpressureAt = Date.now();
          res.once('drain', onDrain);
          return;
        }
      }

      if (entry.done) {
        if (entry.emittedBytes !== entry.expectedLength) {
          fail(
            new Error(
              `Chunk ${entry.index} byte mismatch: emitted ${entry.emittedBytes}, expected ${entry.expectedLength}`
            )
          );
          return;
        }
        chunks.delete(nextEmitIndex);
        nextEmitIndex++;
        onChunkComplete();
        scheduleMore();
      } else {
        // Client is ready for more data, but head chunk has nothing queued yet.
        starvedSince ??= Date.now();
        lastStarvedAt = Date.now();
        maybeAdjustConcurrency();
        break;
      }
    }

    if (nextEmitIndex >= totalChunks) {
      complete();
    }
  };

  const fetchChunk = async (entry: ChunkEntry) => {
    inFlight++;
    try {
      while (!finished && !masterSignal.aborted) {
        const reqStart = entry.start + entry.receivedBytes;
        const reqEnd = entry.end;
        if (reqStart > reqEnd) {
          entry.done = true;
          break;
        }

        const ac = new AbortController();
        entry.abortController = ac;
        const onMasterAbort = () => ac.abort();
        masterSignal.addEventListener('abort', onMasterAbort, { once: true });

        let body: Readable | null = null;
        try {
          const resp = await fetchRange(reqStart, reqEnd, ac.signal);
          body = resp.body;

          if (resp.statusCode === 429 || resp.statusCode === 503) {
            body.destroy();
            // Back off concurrency so rate-limiting hosters aren't hammered.
            if (effectiveMaxConnections > 1) {
              effectiveMaxConnections = Math.max(1, targetConcurrency - 1);
              targetConcurrency = Math.min(
                targetConcurrency,
                effectiveMaxConnections
              );
              onEvent?.({
                type: 'scale',
                concurrency: targetConcurrency,
                reason: 'backoff',
              });
            }
            throw new Error(`Upstream HTTP ${resp.statusCode}`);
          }

          if (resp.statusCode !== 206) {
            body.destroy();
            const nonRetryable =
              resp.statusCode >= 400 && resp.statusCode < 500;
            const err = new Error(
              `Expected HTTP 206 for range ${reqStart}-${reqEnd}, got ${resp.statusCode}`
            );
            if (nonRetryable) {
              entry.retries = maxRetries; // do not retry 4xx
            }
            throw err;
          }

          for await (const raw of body) {
            if (finished || masterSignal.aborted) {
              body.destroy();
              return;
            }
            const buf = Buffer.isBuffer(raw) ? raw : Buffer.from(raw);
            if (buf.length === 0) continue;

            const remaining = entry.expectedLength - entry.receivedBytes;
            if (remaining <= 0) {
              body.destroy();
              break;
            }
            const slice =
              buf.length > remaining ? buf.subarray(0, remaining) : buf;
            entry.queue.push(slice);
            entry.receivedBytes += slice.length;

            if (entry.index === nextEmitIndex && emitting) {
              pumpEmit();
            }
          }

          if (entry.receivedBytes >= entry.expectedLength) {
            entry.done = true;
            break;
          }

          throw new Error(
            `Upstream ended early on chunk ${entry.index} (${entry.receivedBytes}/${entry.expectedLength} bytes)`
          );
        } catch (err) {
          if (body && !body.destroyed) body.destroy();
          if (finished || masterSignal.aborted) return;

          entry.retries++;
          const msg = err instanceof Error ? err.message : String(err);
          if (entry.retries > maxRetries) {
            fail(err instanceof Error ? err : new Error(msg));
            return;
          }
          onEvent?.({
            type: 'retry',
            chunkIndex: entry.index,
            attempt: entry.retries,
            reason: msg,
          });
          const backoffMs = Math.min(2000, 200 * 2 ** (entry.retries - 1));
          await sleep(backoffMs, masterSignal);
        } finally {
          masterSignal.removeEventListener('abort', onMasterAbort);
          entry.abortController = null;
        }
      }
    } finally {
      inFlight--;
      if (!finished && !masterSignal.aborted) {
        if (entry.index === nextEmitIndex && emitting) {
          pumpEmit();
        }
        scheduleMore();
      }
    }
  };

  const scheduleMore = () => {
    if (finished || masterSignal.aborted) return;
    while (
      inFlight < targetConcurrency &&
      nextScheduleIndex < totalChunks &&
      nextScheduleIndex - nextEmitIndex < maxActiveChunks
    ) {
      const idx = nextScheduleIndex++;
      const start = baseOffset + idx * chunkSize;
      const end = Math.min(start + chunkSize - 1, rangeEnd);
      const entry: ChunkEntry = {
        index: idx,
        start,
        end,
        expectedLength: end - start + 1,
        receivedBytes: 0,
        emittedBytes: 0,
        queue: [],
        done: false,
        retries: 0,
        abortController: null,
      };
      chunks.set(idx, entry);
      void fetchChunk(entry);
    }
  };

  // Start prefetching immediately while Phase 1 finishes its tail.
  scheduleMore();

  return {
    startEmission: () => {
      if (fatalError) return Promise.reject(fatalError);
      if (finished) return Promise.resolve();
      return new Promise<void>((resolve, reject) => {
        resolveDone = resolve;
        rejectDone = reject;
        emitting = true;
        monitorTimer = setInterval(maybeAdjustConcurrency, 250);
        pumpEmit();
        scheduleMore();
      });
    },
    abort: () => {
      cleanup();
    },
  };
}
