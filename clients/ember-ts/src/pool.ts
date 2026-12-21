import { EmberClient } from './client';
import type { PoolOptions } from './types';

/**
 * Manages a fixed-size pool of independent `EmberClient` gRPC channels and
 * distributes requests across them in round-robin order.
 *
 * Using multiple gRPC channels helps avoid HTTP/2 single-connection stream
 * contention under high concurrency.
 */
export class EmberPool {
  private readonly clients: EmberClient[];
  private next = 0;
  private closed = false;

  /**
   * @param address - `host:port` of the ember server. defaults to `localhost:6380`.
   * @param options - pool size (default `4`) plus auth and TLS options.
   */
  constructor(address = 'localhost:6380', options: PoolOptions = {}) {
    const { size = 4, ...clientOpts } = options;
    if (!Number.isInteger(size) || size < 1) {
      throw new RangeError(`pool size must be a positive integer, got ${size}`);
    }

    const clients: EmberClient[] = [];
    const mergedOpts = {
      ...clientOpts,
      channelOptions: {
        'grpc.use_local_subchannel_pool': 1,
        ...clientOpts.channelOptions,
      },
    };
    try {
      for (let i = 0; i < size; i++) {
        clients.push(new EmberClient(address, mergedOpts));
      }
    } catch (err) {
      for (const c of clients) {
        try {
          c.close();
        } catch {
          // ignore cleanup error while propagating the original failure
        }
      }
      throw err;
    }
    this.clients = clients;
  }

  /** Number of underlying `EmberClient` channels in the pool. */
  get size(): number {
    return this.clients.length;
  }

  /** Returns the next `EmberClient` in round-robin order. */
  client(): EmberClient {
    if (this.closed) {
      throw new Error('EmberPool is closed');
    }
    const selected = this.clients[this.next];
    this.next = (this.next + 1) % this.clients.length;
    return selected;
  }

  /** Closes all underlying gRPC channels. Safe to call multiple times. */
  close(): void {
    if (this.closed) return;
    this.closed = true;
    let firstErr: unknown;
    for (const c of this.clients) {
      try {
        c.close();
      } catch (err) {
        if (firstErr === undefined) firstErr = err;
      }
    }
    if (firstErr !== undefined) {
      throw firstErr;
    }
  }
}
