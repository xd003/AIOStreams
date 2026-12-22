import { NextFunction, Request, Response, Router } from 'express';
import {
  APIError,
  constants,
  createLogger,
  decodeProxyToken,
  ProxyDataSchema,
  resolveHeaderOverride,
  appConfig,
  getTimeTakenSincePoint,
  makeUrlLogSafe,
  rewriteRequestUrl,
  resolveDispatcher,
  getRedirectHop,
  takeBasicAuthFromUrl,
  MAX_REDIRECTS,
  REQUEST_BODY_HEADERS,
  validateCredentials,
  getAuthPassword,
  hasPermission,
  Permission,
  downloadManager,
  NzbTooLargeError,
  BuiltinProxy,
  streamRegistry,
  proxyTargetKey,
  PLAYBACK_PATH_PREFIX,
  withPlayPath,
  onProxiedPlay,
} from '@aiostreams/core';
import { z } from 'zod';
import { request, Dispatcher } from 'undici';
import { pipeline } from 'stream/promises';
import { Transform } from 'stream';
import { requireAdmin } from '../../middlewares/auth.js';
import { corsMiddleware } from '../../middlewares/cors.js';
import { StaticFiles } from '../../utils/static-errors.js';
import {
  MultiConnectionHostGuard,
  parseByteRange,
  streamWithDynamicMultiConnection,
} from '../../utils/multi-connection-stream.js';

const logger = createLogger('server');
const router: Router = Router();
const multiConnHostGuard = new MultiConnectionHostGuard();

/**
 * Bound how long a proxied GET stream may go without writing any bytes to the
 * client. A player that pauses or vanishes behind a reverse proxy (e.g.
 * Traefik holding an abandoned HTTP/2 or HTTP/3 stream) would otherwise keep
 * its response open and hold its concurrent-stream slot until STUCK_READ_MS.
 */
const PROXY_WRITE_STALL_MS = 2 * 60_000;
const UPSTREAM_HEADERS_TIMEOUT_MS = 30_000;

function sanitiseHeaderValue(value: string): string {
  return value.replace(/[^\t\x20-\x7e]/g, '');
}

const HOP_BY_HOP = [
  'connection',
  'upgrade',
  'keep-alive',
  'proxy-authenticate',
  'proxy-authorization',
  'te',
  'trailers',
  'transfer-encoding',
  'proxy-connection',
];

// A helper to iterate over the headers object
function sanitiseHeaders(
  headers: Record<string, string | string[] | number | undefined>
): Record<string, string | string[]> {
  const sanitised: Record<string, string | string[]> = {};

  for (const [key, value] of Object.entries(headers)) {
    if (value === undefined || HOP_BY_HOP.includes(key.toLowerCase())) {
      continue;
    }

    if (Array.isArray(value)) {
      sanitised[key] = value.map((v) => sanitiseHeaderValue(v));
    } else if (typeof value === 'number') {
      sanitised[key] = String(value);
    } else {
      sanitised[key] = sanitiseHeaderValue(value);
    }
  }

  return sanitised;
}

/**
 * Byte offset a client's `Range` header asks for. Suffix ranges (`bytes=-N`)
 * have no known start, so they read as 0.
 */
function rangeStart(header: string | undefined): number {
  const match = /^bytes=(\d+)-/.exec((header ?? '').trim());
  return match ? Number(match[1]) : 0;
}

/**
 * Total size of the resource from a `Content-Range: bytes a-b/total` header.
 * `Content-Length` is the length of the returned range on a 206, so using it
 * would shrink the reported file size on every seek.
 */
function totalFromContentRange(header: string | string[] | undefined): number {
  const value = Array.isArray(header) ? header[0] : header;
  const match = /\/(\d+)\s*$/.exec(value ?? '');
  return match ? Number(match[1]) : 0;
}

function copyHeaders(headers: Record<string, string | string[] | undefined>) {
  const exclude = new Set([
    // Host headers
    'host',
    'x-forwarded-host',
    'x-forwarded-port',
    'x-forwarded-proto',
    'forwarded',
    // IP headers
    'x-client-ip',
    'x-forwarded-for',
    'cf-connecting-ip',
    'do-connecting-ip',
    'fastly-client-ip',
    'true-client-ip',
    'x-real-ip',
    'x-cluster-client-ip',
    'x-forwarded',
    'forwarded-for',
    'x-appengine-user-ip',
    'cf-pseudo-ipv4',
    // Credentials
    'cookie',
    'referer',

    ...HOP_BY_HOP,
  ]);
  return Object.fromEntries(
    Object.entries(headers).filter(([key]) => !exclude.has(key))
  );
}

export default router;

const ProxyAuthSchema = z.object({
  username: z.string(),
  password: z.string(),
});

type ProxyAuth = z.infer<typeof ProxyAuthSchema>;
type ProxyData = z.infer<typeof ProxyDataSchema>;

/**
 * Decode the `{mode}.{auth}.{data}` path segment, then authenticate and
 * authorise the caller. Throws {@link APIError} (mapped to the right status by
 * the route's catch) on any malformed / unauthenticated / unauthorised request.
 */
function decodeAndAuthorizeRequest(
  encryptedAuthAndData: string,
  requestId: string
): { auth: ProxyAuth; data: ProxyData; encrypted: boolean } {
  const decoded = decodeProxyToken(encryptedAuthAndData);
  if (!decoded) {
    logger.error(`[${requestId}] Decryption failed`);
    throw new APIError(
      constants.ErrorCode.ENCRYPTION_ERROR,
      undefined,
      'Could not decrypt data or auth'
    );
  }

  const data = ProxyDataSchema.parse(JSON.parse(decoded.rawData));
  const auth = ProxyAuthSchema.parse(JSON.parse(decoded.rawAuth));

  if (!validateCredentials(auth.username, auth.password)) {
    logger.warn(`[${requestId}] Authentication failed`, {
      username: auth.username,
    });
    throw new APIError(
      constants.ErrorCode.UNAUTHORIZED,
      undefined,
      'Invalid auth'
    );
  }

  if (!hasPermission(auth.username, Permission.Proxy)) {
    logger.warn(`[${requestId}] Proxy access denied`, {
      username: auth.username,
    });
    throw new APIError(
      constants.ErrorCode.FORBIDDEN,
      undefined,
      'Proxy access not permitted for this user'
    );
  }

  return { auth, data, encrypted: decoded.encrypted };
}

/**
 * Build the outbound header set for an upstream request to `urlObj`: client
 * headers + the caller's `requestHeaders`, then per-host / `[context]` override
 * headers, then any URL userinfo folded into a Basic auth header (and stripped
 * from `urlObj`). Header names are lowercased. Mutates `urlObj`.
 */
function buildOutboundHeaders(
  clientHeaders: Record<string, string | string[] | undefined>,
  requestHeaders: Record<string, string> | undefined,
  urlObj: URL,
  context?: 'nzb_grabs'
): Record<string, string | string[] | undefined> {
  const headers = Object.fromEntries(
    Object.entries({ ...clientHeaders, ...requestHeaders }).map(
      ([key, value]) => [key.toLowerCase(), value]
    )
  );
  for (const [name, value] of Object.entries(
    resolveHeaderOverride(urlObj, context)?.headers ?? {}
  )) {
    headers[name.toLowerCase()] = value;
  }
  const basicAuth = takeBasicAuthFromUrl(urlObj);
  if (basicAuth) {
    headers['authorization'] = basicAuth;
  }
  return headers;
}

/**
 * Serve a NZB grab (`type: 'nzb'`) from the NZB cache. Throws
 * {@link APIError} on failure.
 */
async function serveCachedNzb(
  method: string,
  res: Response,
  data: ProxyData,
  requestId: string,
  username: string
): Promise<void> {
  let nzb: Buffer;
  try {
    nzb = await downloadManager.cachedNzb(data.url);
  } catch (error) {
    if (error instanceof NzbTooLargeError) {
      throw new APIError(constants.ErrorCode.BAD_REQUEST, 413, error.message);
    }
    logger.error(`[${requestId}] Failed to grab NZB`, {
      username,
      url: makeUrlLogSafe(data.url),
      error: error instanceof Error ? error.message : String(error),
    });
    throw new APIError(
      constants.ErrorCode.INTERNAL_SERVER_ERROR,
      502,
      'Failed to grab NZB'
    );
  }

  res.status(200);
  res.set('Content-Type', 'application/x-nzb');
  res.set('Content-Length', String(nzb.length));
  if (data.filename) {
    res.set(
      'Content-Disposition',
      `attachment; filename="${encodeURIComponent(data.filename)}"`
    );
  }
  // Let any caller-supplied response headers win, matching the streaming path.
  if (data.responseHeaders) {
    res.set(data.responseHeaders);
  }
  logger.debug(`[${requestId}] Served NZB from cache`, {
    username,
    bytes: nzb.length,
    url: makeUrlLogSafe(data.url),
  });
  if (method === 'HEAD') {
    res.end();
  } else {
    res.end(nzb);
  }
}

router.use(corsMiddleware);

// POST /generate — produce a proxified URL. Admin-only (dashboard session).
// Credentials are injected server-side for the session user — the proxy
// password never reaches the browser.
const GenerateSchema = ProxyDataSchema.extend({
  encrypt: z.boolean().optional().default(true),
});

router.post(
  '/generate',
  requireAdmin,
  async (req: Request, res: Response, next: NextFunction) => {
    try {
      const body = GenerateSchema.parse(req.body ?? {});
      const username = (req as { user?: { username?: string } }).user?.username;
      const password = username ? getAuthPassword(username) : undefined;
      if (!username || !password) {
        throw new APIError(
          constants.ErrorCode.UNAUTHORIZED,
          undefined,
          'No credentials for the current session user'
        );
      }
      const proxy = new BuiltinProxy({
        id: constants.BUILTIN_SERVICE,
        enabled: true,
        url: appConfig.bootstrap.baseUrl,
        credentials: `${username}:${password}`,
      } as any);
      const urls = await proxy.generateUrls(
        [
          {
            url: body.url,
            filename: body.filename,
            type: body.type ?? 'stream',
            headers: {
              request: body.requestHeaders,
              response: body.responseHeaders,
            },
          },
        ],
        body.encrypt
      );
      if (!urls || 'error' in (urls as object)) {
        throw new APIError(
          constants.ErrorCode.INTERNAL_SERVER_ERROR,
          undefined,
          (urls as { error: string })?.error ?? 'Failed to generate URL'
        );
      }
      res.json({ proxified_url: (urls as string[])[0] });
    } catch (error) {
      next(error);
    }
  }
);

interface ProxyParams {
  encryptedAuthAndData: string;
  filename?: string; // optional
}

router.all(
  '/:encryptedAuthAndData{/:filename}',
  async (req: Request<ProxyParams>, res: Response, next: NextFunction) => {
    const startTime = Date.now();
    const requestId = Math.random().toString(36).substring(7);
    let upstreamResponse: Dispatcher.ResponseData | undefined;
    let auth: { username: string; password: string } | undefined;
    let data: z.infer<typeof ProxyDataSchema> | undefined;
    let clientIp: string | undefined;
    let session: ReturnType<typeof streamRegistry.open> | undefined;
    const streamAbort = new AbortController();
    let stallTimer: ReturnType<typeof setTimeout> | undefined;
    let stalled = false;

    const onClientClose = () => {
      if (!res.writableFinished) {
        streamAbort.abort();
      }
    };
    res.on('close', onClientClose);

    const clearStallTimer = () => {
      if (stallTimer !== undefined) {
        clearTimeout(stallTimer);
        stallTimer = undefined;
      }
    };
    const armStallTimer = () => {
      clearStallTimer();
      stallTimer = setTimeout(() => {
        stalled = true;
        logger.debug(`[${requestId}] Proxy stream stalled; closing`, {
          username: auth?.username,
          stallMs: PROXY_WRITE_STALL_MS,
        });
        streamAbort.abort();
        if (upstreamResponse && !upstreamResponse.body.destroyed) {
          upstreamResponse.body.destroy();
        }
        if (!res.destroyed) {
          res.destroy();
        }
      }, PROXY_WRITE_STALL_MS);
      stallTimer.unref?.();
    };

    try {
      const {
        auth: decodedAuth,
        data: decodedData,
        encrypted,
      } = decodeAndAuthorizeRequest(req.params.encryptedAuthAndData, requestId);
      auth = decodedAuth;
      data = decodedData;
      const filename = req.params.filename as string | undefined;

      if (
        data.type === 'nzb' &&
        (req.method === 'GET' || req.method === 'HEAD')
      ) {
        await serveCachedNzb(req.method, res, data, requestId, auth.username);
        return;
      }

      // Track the connection
      clientIp = req.requestIp || req.ip || req.socket.remoteAddress;

      // prepare and execute upstream request
      const clientHeaders = copyHeaders(req.headers);

      const isBodyRequest =
        req.method === 'POST' || req.method === 'PUT' || req.method === 'PATCH';
      const isGetRequest = req.method === 'GET';

      if (isGetRequest) {
        // Without probes, a viewer that vanishes without a FIN leaves the
        // response hanging on a socket nothing will ever close.
        req.socket.setKeepAlive(true, 60_000);
        // Seeks join the session already open for this (user, ip, target)
        // and skip admission.
        session = streamRegistry.open({
          transport: 'proxy',
          username: auth.username,
          clientIp,
          targetKey: proxyTargetKey(data.url),
          filename,
          displayUrl: makeUrlLogSafe(data.url),
          // Where this read starts, so a seek advances the progress bar
          // instead of restarting it.
          start: rangeStart(req.headers.range),
        });
        if (!session.ok) {
          logger.warn(`[${requestId}] Proxy stream refused`, {
            username: auth.username,
            clientIp,
            reason: session.verdict.reason,
          });
          res
            .status(302)
            .redirect(`/static/${StaticFiles.CONTENT_PROXY_LIMIT_REACHED}`);
          return;
        }
        // A full-buffered player never notices a clean FIN.
        session.handle.onKill(() => {
          streamAbort.abort();
          upstreamResponse?.body?.destroy();
          if (!req.socket.destroyed) req.socket.resetAndDestroy();
        });
      }

      const upstreamStartTime = Date.now();
      // Our playback route learns which client path this proxy URL served.
      let currentUrl =
        req.query[constants.PLAY_PATH_MARKER] === 'jellyfin' &&
        data.url.includes(PLAYBACK_PATH_PREFIX)
          ? withPlayPath(data.url, 'jellyfin')
          : data.url;

      let redirectCount = 0;
      let method = req.method as Dispatcher.HttpMethod;
      // Set once a redirect rewrites the method to GET: the client body was
      // consumed on the first hop and must not be resent or described.
      let bodyDropped = false;

      while (true) {
        const grabContext = data.type === 'nzb' ? 'nzb_grabs' : undefined;
        const urlObj = rewriteRequestUrl(new URL(currentUrl));
        const { dispatcher, useProxy, proxyIndex } = resolveDispatcher(
          urlObj,
          grabContext
        );
        const headers = buildOutboundHeaders(
          clientHeaders,
          data.requestHeaders,
          urlObj,
          grabContext
        );
        if (bodyDropped) {
          for (const header of REQUEST_BODY_HEADERS) {
            delete headers[header];
          }
        }
        currentUrl = urlObj.toString();
        logger.debug(
          {
            requestId,
            username: auth.username,
            url: makeUrlLogSafe(currentUrl),
            method,
            tunneled: dispatcher ? `true (proxy index ${proxyIndex})` : 'false',
            ...(appConfig.logging.logSensitiveInfo
              ? {
                  headers,
                  dispatcher: useProxy
                    ? appConfig.http.addonProxy[proxyIndex]
                    : undefined,
                }
              : {}),
          },
          'Making upstream request'
        );

        upstreamResponse = await request(currentUrl, {
          method: method,
          headers: headers,
          dispatcher: dispatcher,
          body: isBodyRequest && !bodyDropped ? req : undefined,
          signal: streamAbort.signal,
          bodyTimeout: 0,
          headersTimeout: UPSTREAM_HEADERS_TIMEOUT_MS,
        });

        const hop = getRedirectHop(
          upstreamResponse.statusCode,
          upstreamResponse.headers['location'],
          currentUrl,
          method
        );
        if (!hop || redirectCount >= MAX_REDIRECTS) {
          break;
        }
        redirectCount++;
        // Release the pooled connection held by the intermediate response.
        await upstreamResponse.body.dump().catch(() => {});
        currentUrl = hop.location;
        method = hop.method as Dispatcher.HttpMethod;
        if (hop.methodChanged) {
          bodyDropped = true;
        }
      }

      if (!upstreamResponse) {
        logger.error(`[${requestId}] Upstream response not found`);
        if (!res.headersSent) {
          next(
            new APIError(
              constants.ErrorCode.INTERNAL_SERVER_ERROR,
              undefined,
              'Upstream response not found'
            )
          );
        }
        return;
      }
      const upstreamDuration = getTimeTakenSincePoint(upstreamStartTime);

      // forward upstream response to client
      res.set(sanitiseHeaders(upstreamResponse.headers));
      if (data.responseHeaders) {
        res.set(data.responseHeaders);
      }
      res.status(upstreamResponse.statusCode);

      logger.debug(`[${requestId}] Serving upstream response`, {
        username: auth.username,
        statusCode: upstreamResponse.statusCode,
        upstreamDuration,
        contentType: upstreamResponse.headers['content-type'],
        contentLength: upstreamResponse.headers['content-length'],
        contentRange: upstreamResponse.headers['content-range'],
        targetUrl: currentUrl,
      });

      // Only a token we encrypted can name the release it plays.
      if (
        encrypted &&
        data.mediaInfo &&
        req.method === 'GET' &&
        upstreamResponse.statusCode < 300 &&
        rangeStart(req.headers.range) === 0 &&
        !data.url.includes(PLAYBACK_PATH_PREFIX)
      ) {
        onProxiedPlay({
          path:
            req.query[constants.PLAY_PATH_MARKER] === 'jellyfin'
              ? 'jellyfin'
              : 'stremio',
          url: currentUrl,
          from: data.url,
          headers: data.requestHeaders,
          mediaInfo: data.mediaInfo,
          filename: data.filename,
        });
      }

      if (session?.ok) {
        // Content-Range carries the whole file; Content-Length only this range.
        const declared = Number(upstreamResponse.headers['content-length']);
        const total =
          totalFromContentRange(upstreamResponse.headers['content-range']) ||
          (Number.isFinite(declared) ? declared : 0);
        session.handle.setInfo({ size: total || undefined });
      }

      if (req.method === 'HEAD') {
        res.end();
      } else {
        // Check if streams are still writable before piping
        if (upstreamResponse.body.destroyed || res.destroyed) {
          logger.debug(
            `[${requestId}] Stream already destroyed, skipping pipe`,
            {
              upstreamDestroyed: upstreamResponse.body.destroyed,
              resDestroyed: res.destroyed,
            }
          );
        } else {
          const streamCfg = appConfig.proxy.stream;
          const byteRange =
            isGetRequest &&
            streamCfg.multiConnectionEnabled &&
            streamCfg.maxConnections > 1
              ? parseByteRange(
                  upstreamResponse.statusCode,
                  upstreamResponse.headers
                )
              : null;
          const remainingBytes = byteRange
            ? byteRange.end - byteRange.start + 1
            : 0;

          const resolvedHost = (() => {
            try {
              return new URL(currentUrl).hostname.toLowerCase();
            } catch {
              return '';
            }
          })();
          const hostAllowedForMultiConn =
            !resolvedHost || !multiConnHostGuard.isCooledDown(resolvedHost);

          if (
            byteRange &&
            remainingBytes >= streamCfg.chunkSize * 2 &&
            hostAllowedForMultiConn
          ) {
            const resolvedUrl = currentUrl;
            const grabContext = data.type === 'nzb' ? 'nzb_grabs' : undefined;
            const rangeBaseHeaders = { ...clientHeaders };
            delete rangeBaseHeaders['range'];
            delete rangeBaseHeaders['if-range'];
            delete rangeBaseHeaders['if-none-match'];
            delete rangeBaseHeaders['if-modified-since'];

            const fetchRange = async (
              start: number,
              end: number,
              signal: AbortSignal
            ) => {
              let target = resolvedUrl;
              let hops = 0;
              while (true) {
                const urlObj = rewriteRequestUrl(new URL(target));
                const { dispatcher } = resolveDispatcher(urlObj, grabContext);
                const headers = buildOutboundHeaders(
                  rangeBaseHeaders,
                  data!.requestHeaders,
                  urlObj,
                  grabContext
                );
                headers['range'] = `bytes=${start}-${end}`;
                target = urlObj.toString();

                const resp = await request(target, {
                  method: 'GET',
                  headers,
                  dispatcher,
                  signal,
                  bodyTimeout: 30_000,
                  headersTimeout: 30_000,
                });

                const hop = getRedirectHop(
                  resp.statusCode,
                  resp.headers['location'],
                  target,
                  'GET'
                );
                if (!hop || hops >= MAX_REDIRECTS) {
                  return resp;
                }
                hops++;
                await resp.body.dump().catch(() => {});
                target = hop.location;
              }
            };

            const maxHostWorkers = Math.max(streamCfg.maxConnections, 6);
            const handle = session?.ok ? session.handle : undefined;
            if (isGetRequest) armStallTimer();
            const stats = await streamWithDynamicMultiConnection({
              initialBody: upstreamResponse.body,
              range: byteRange,
              res,
              fetchRange,
              onBytes: (n) => {
                if (isGetRequest) armStallTimer();
                handle?.addBytes(n);
              },
              signal: streamAbort.signal,
              maxConnections: streamCfg.maxConnections,
              chunkSize: streamCfg.chunkSize,
              maxBufferBytes: streamCfg.maxBufferBytes,
              acquireSlot: resolvedHost
                ? () =>
                    multiConnHostGuard.tryAcquire(resolvedHost, maxHostWorkers)
                : undefined,
              releaseSlot: resolvedHost
                ? () => multiConnHostGuard.release(resolvedHost)
                : undefined,
              onUpstreamReject: resolvedHost
                ? (reason) => {
                    multiConnHostGuard.tripCooldown(resolvedHost);
                    logger.warn(
                      `[${requestId}] Cooling down multi-connection streaming for host ${resolvedHost}`,
                      { reason }
                    );
                  }
                : undefined,
              onEvent: (event) => {
                logger.debug(
                  `[${requestId}] Multi-connection proxy event`,
                  event
                );
              },
            });

            if (stats.upgraded) {
              logger.debug(`[${requestId}] Multi-connection stream finished`, {
                username: auth.username,
                peakConcurrency: stats.peakConcurrency,
                chunksFetched: stats.chunksFetched,
                bytesWritten: stats.bytesWritten,
              });
            }
          } else if (session?.ok) {
            const handle = session.handle;
            armStallTimer();
            const counter = new Transform({
              transform(chunk, _enc, cb) {
                armStallTimer();
                handle.addBytes(chunk.length);
                cb(null, chunk);
              },
            });
            await pipeline(upstreamResponse.body, counter, res, {
              signal: streamAbort.signal,
            });
          } else {
            await pipeline(upstreamResponse.body, res, {
              signal: streamAbort.signal,
            });
          }
        }
      }

      logger.debug(`[${requestId}] Proxy connection closed`, {
        username: auth.username,
      });
    } catch (error) {
      if (error instanceof APIError) {
        if (!res.headersSent) {
          next(error);
        }
        return;
      }

      const totalDuration = Date.now() - startTime;

      if (upstreamResponse && !upstreamResponse.body.destroyed) {
        upstreamResponse.body.on('error', (err) => {
          logger.warn(
            `[${requestId}] Failed to destroy upstream response body`,
            {
              error: err instanceof Error ? err.message : String(err),
            }
          );
        });
        upstreamResponse.body.destroy();
      }

      const errorCode = (error as NodeJS.ErrnoException)?.code;
      const isClientDisconnect =
        stalled ||
        streamAbort.signal.aborted ||
        errorCode === 'ABORT_ERR' ||
        errorCode === 'ERR_STREAM_PREMATURE_CLOSE' ||
        errorCode === 'ERR_STREAM_UNABLE_TO_PIPE' ||
        errorCode === 'ECONNRESET' ||
        errorCode === 'EPIPE' ||
        errorCode === 'ERR_STREAM_DESTROYED' ||
        (error as Error)?.message?.includes('aborted') ||
        (error as Error)?.message?.includes('destroyed');

      if (!isClientDisconnect) {
        logger.error(`[${requestId}] Proxy request failed`, {
          error: error instanceof Error ? error.message : String(error),
          errorCode,
          durationMs: totalDuration,
          contentLength: upstreamResponse?.headers['content-length'],
          upstreamStatusCode: upstreamResponse?.statusCode,
        });
        if (!res.headersSent) {
          next(
            new APIError(
              constants.ErrorCode.INTERNAL_SERVER_ERROR,
              undefined,
              'Proxy request failed'
            )
          );
        } else if (!res.destroyed) {
          // Headers/partial body were already flushed; destroy the response so
          // the reverse proxy and player don't hang indefinitely waiting for EOF.
          res.destroy();
        }
      } else {
        logger.debug(`[${requestId}] Client disconnected`, {
          errorCode,
          durationMs: totalDuration,
        });
        if (res.headersSent && !res.destroyed && !res.writableEnded) {
          res.destroy();
        }
      }
    } finally {
      clearStallTimer();
      res.off('close', onClientClose);
      // Ends this request only; the session idles out on its own.
      if (session?.ok) session.handle.close();
    }
  }
);
