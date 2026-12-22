import { describe, expect, it, beforeEach, vi } from 'vitest';

const managedLimits = new Map<string, number>();

vi.mock('../logging/logger.js', () => {
  const noop = () => {};
  const logger = {
    info: noop,
    warn: noop,
    error: noop,
    debug: noop,
    trace: noop,
    fatal: noop,
    child: () => logger,
  };
  return { createLogger: () => logger };
});

vi.mock('../utils/index.js', () => ({
  appConfig: {
    streams: {
      connectionLimits: {},
      bandwidth: { periodMode: 'rolling', limits: {} },
      sessionIdleTimeout: 90,
      historyRetentionDays: 30,
    },
  },
  getManagedConnectionLimit: (username: string) => managedLimits.get(username),
}));

vi.mock('../db/repositories/stream-sessions.js', () => ({
  StreamSessionRepository: {},
}));

vi.mock('./instance-id.js', () => ({
  instanceId: () => 'test-instance',
}));

vi.mock('../config/schema/streams.js', () => ({
  GLOBAL_LIMIT_KEY: '**',
  PER_USER_LIMIT_KEY: '*',
}));

vi.mock('./client-ip.js', () => ({
  recordedClientIp: (ip?: string) => ip,
}));

import { StreamRegistry } from './registry.js';

describe('StreamRegistry concurrent stream limits', () => {
  beforeEach(() => {
    managedLimits.clear();
    managedLimits.set('alice', 1);
  });

  it('enforces per-user connection limits and frees slots immediately on close', () => {
    const reg = new StreamRegistry();
    const t0 = 1_000_000;

    const first = reg.open(
      {
        transport: 'proxy',
        username: 'alice',
        clientIp: '1.1.1.1',
        targetKey: 'proxy:a',
      },
      t0
    );
    expect(first.ok).toBe(true);
    expect(reg.activeCount('alice')).toBe(1);

    // Second device/target is refused while first is active.
    const second = reg.open(
      {
        transport: 'proxy',
        username: 'alice',
        clientIp: '2.2.2.2',
        targetKey: 'proxy:b',
      },
      t0 + 100
    );
    expect(second.ok).toBe(false);
    if (!second.ok) {
      expect(second.verdict.reason).toBe('connection_user');
    }

    // Overlapping seek on the same active session is still allowed.
    const seek = reg.open(
      {
        transport: 'proxy',
        username: 'alice',
        clientIp: '1.1.1.1',
        targetKey: 'proxy:a',
      },
      t0 + 200
    );
    expect(seek.ok).toBe(true);
    if (seek.ok) seek.handle.close();

    // Closing the first device's read releases the slot immediately.
    if (first.ok) first.handle.close();
    expect(reg.activeCount('alice')).toBe(0);

    // Second device can now stream.
    const secondRetry = reg.open(
      {
        transport: 'proxy',
        username: 'alice',
        clientIp: '2.2.2.2',
        targetKey: 'proxy:b',
      },
      t0 + 300
    );
    expect(secondRetry.ok).toBe(true);
    expect(reg.activeCount('alice')).toBe(1);

    // First device trying to resume (even within 1s) while second holds the slot is refused.
    const firstResume = reg.open(
      {
        transport: 'proxy',
        username: 'alice',
        clientIp: '1.1.1.1',
        targetKey: 'proxy:a',
      },
      t0 + 400
    );
    expect(firstResume.ok).toBe(false);
    if (!firstResume.ok) {
      expect(firstResume.verdict.reason).toBe('connection_user');
    }

    // Once second device stops, first device can stream again.
    if (secondRetry.ok) secondRetry.handle.close();
    expect(reg.activeCount('alice')).toBe(0);

    const firstAgain = reg.open(
      {
        transport: 'proxy',
        username: 'alice',
        clientIp: '1.1.1.1',
        targetKey: 'proxy:a',
      },
      t0 + 500
    );
    expect(firstAgain.ok).toBe(true);
  });
});
