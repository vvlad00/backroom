"use strict";

const DB_NAME = "bekrum-range-prototype";
const DB_VERSION = 2;
const BLOCK_SIZE = 1024 * 1024;
const SW_BUILD = "range-stream-3";
const PREFETCH_AHEAD = 4;
const MAX_PREFETCH_CONCURRENCY = 2;
const MAX_FETCH_ATTEMPTS = 3;
const RETRY_DELAYS_MS = [200, 600, 1500];

const inflight = new Map();       // `${mediaId}:${index}` -> entry
const mediaCacheIndex = new Map(); // mediaId -> { loaded: bool, size, blockSize, blocks: Map<number, number> }
const mediaEpochs = new Map();     // mediaId -> number
const prefetchQueues = new Map();  // mediaId -> { media, anchor, queue: number[], active: Set<number>, lastError: string|null, origin: string|null }
const activePrefetchControllers = new Map(); // `${mediaId}:${index}` -> true if started as pure prefetch
let dbPromise = null;

self.addEventListener("install", event => event.waitUntil(self.skipWaiting()));
self.addEventListener("activate", event => event.waitUntil(self.clients.claim()));
self.addEventListener("message", event => {
  const data = event.data;
  if (!data || typeof data !== "object") return;
  if (data.type === "ROOM_RANGE_PING" && event.ports?.[0]) {
    event.ports[0].postMessage({ type: "ROOM_RANGE_PONG", build: SW_BUILD });
    return;
  }
  if (data.type === "ROOM_RANGE_PURGE" && typeof data.mediaId === "string") {
    event.waitUntil(purgeMedia(data.mediaId));
    return;
  }
  if (data.type === "ROOM_RANGE_STATUS" && typeof data.mediaId === "string" && event.ports?.[0]) {
    const port = event.ports[0];
    event.waitUntil(
      getMediaStatus(data.mediaId)
        .then(status => port.postMessage({ ok: true, status }))
        .catch(error => port.postMessage({ ok: false, error: error.message || String(error) }))
    );
    return;
  }
  if (data.type === "ROOM_RANGE_PREFETCH" && typeof data.mediaId === "string") {
    const startIndex = Math.max(0, Math.floor(Number(data.startIndex) || 0));
    const count = Math.max(1, Math.min(8, Math.floor(Number(data.count) || PREFETCH_AHEAD)));
    const sourceOrigin = event.source?.url ? safeOrigin(event.source.url) : null;
    event.waitUntil(handlePrefetchMessage(data.mediaId, startIndex, count, sourceOrigin));
  }
});

self.addEventListener("fetch", event => {
  const url = new URL(event.request.url);
  if (url.pathname.includes("/room-media/")) event.respondWith(serveMedia(event.request, url));
});

function safeOrigin(rawUrl) {
  try { return new URL(rawUrl).origin; } catch { return null; }
}

function getEpoch(mediaId) {
  return mediaEpochs.get(mediaId) || 0;
}

function sleep(ms) {
  return new Promise(resolve => setTimeout(resolve, ms));
}

function isAbortError(error) {
  return error?.name === "AbortError";
}

function isNonRetryableError(error) {
  return error?.name === "QuotaExceededError" || error?.name === "AuthError" || error?.name === "NotFoundError";
}

function getDb() {
  if (dbPromise) return dbPromise;
  dbPromise = new Promise((resolve, reject) => {
    const req = indexedDB.open(DB_NAME, DB_VERSION);
    req.onupgradeneeded = () => {
      const db = req.result;
      if (!db.objectStoreNames.contains("media")) db.createObjectStore("media", { keyPath: "id" });
      if (!db.objectStoreNames.contains("blocks")) db.createObjectStore("blocks", { keyPath: ["mediaId", "index"] });
    };
    req.onsuccess = () => {
      const db = req.result;
      if (typeof db.addEventListener === "function") {
        db.addEventListener("close", () => { dbPromise = null; });
        db.addEventListener("versionchange", () => { try { db.close(); } catch {} dbPromise = null; });
      }
      resolve(db);
    };
    req.onerror = () => {
      dbPromise = null;
      reject(req.error || new Error("IndexedDB open failed"));
    };
  });
  return dbPromise;
}

async function dbGet(store, key) {
  const db = await getDb();
  return new Promise((resolve, reject) => {
    const tx = db.transaction(store, "readonly");
    const req = tx.objectStore(store).get(key);
    req.onsuccess = () => resolve(req.result || null);
    req.onerror = () => reject(req.error || new Error("IndexedDB read failed"));
  });
}

async function dbGetAll(store) {
  const db = await getDb();
  return new Promise((resolve, reject) => {
    const tx = db.transaction(store, "readonly");
    const req = tx.objectStore(store).getAll();
    req.onsuccess = () => resolve(req.result || []);
    req.onerror = () => reject(req.error || new Error("IndexedDB list failed"));
  });
}

async function dbPut(store, value) {
  const db = await getDb();
  await new Promise((resolve, reject) => {
    const tx = db.transaction(store, "readwrite");
    tx.objectStore(store).put(value);
    tx.oncomplete = resolve;
    tx.onerror = () => reject(tx.error || new Error("IndexedDB write failed"));
    tx.onabort = () => reject(tx.error || new Error("IndexedDB transaction aborted"));
  });
}

async function ensureCacheIndex(media) {
  let entry = mediaCacheIndex.get(media.id);
  if (entry && entry.loaded && entry.size === media.size) return entry;
  const blockSize = media.blockSize || BLOCK_SIZE;
  const records = await dbGetAll("blocks");
  const blocks = new Map();
  for (const item of records) {
    if (item && item.mediaId === media.id && item.ready && Number.isSafeInteger(item.index) && Number.isSafeInteger(item.size)) {
      blocks.set(item.index, item.size);
    }
  }
  entry = { loaded: true, size: media.size, blockSize, blocks };
  mediaCacheIndex.set(media.id, entry);
  return entry;
}

function buildCachedRanges(entry) {
  const indices = [...entry.blocks.keys()].sort((a, b) => a - b);
  const ranges = [];
  for (const index of indices) {
    const blockBytes = entry.blocks.get(index) || 0;
    if (blockBytes <= 0) continue;
    const start = index * entry.blockSize;
    const end = Math.min(entry.size - 1, start + blockBytes - 1);
    if (ranges.length && start <= ranges[ranges.length - 1][1] + 1) {
      ranges[ranges.length - 1][1] = Math.max(ranges[ranges.length - 1][1], end);
    } else {
      ranges.push([start, end]);
    }
  }
  return ranges;
}

async function computeStatus(media) {
  const entry = await ensureCacheIndex(media);
  const totalBlocks = media.size > 0 ? Math.ceil(media.size / entry.blockSize) : 0;
  let cachedBytes = 0;
  for (const bytes of entry.blocks.values()) cachedBytes += bytes;
  let contiguousBlocksFromStart = 0;
  let contiguousBytesFromStart = 0;
  while (contiguousBlocksFromStart < totalBlocks && entry.blocks.has(contiguousBlocksFromStart)) {
    contiguousBytesFromStart += entry.blocks.get(contiguousBlocksFromStart) || 0;
    contiguousBlocksFromStart++;
  }
  let activeDownloads = 0;
  for (const key of inflight.keys()) {
    if (key.startsWith(`${media.id}:`)) activeDownloads++;
  }
  const pq = prefetchQueues.get(media.id);
  return {
    mediaId: media.id,
    size: media.size,
    blockSize: entry.blockSize,
    totalBlocks,
    cachedBlocks: entry.blocks.size,
    cachedBytes,
    contiguousBlocksFromStart,
    contiguousBytesFromStart,
    ranges: buildCachedRanges(entry),
    activeDownloads,
    queueLength: pq ? pq.queue.length : 0,
    lastError: pq ? pq.lastError : null
  };
}

async function getMediaStatus(mediaId) {
  const media = await dbGet("media", mediaId);
  if (!media?.ready || !Number.isSafeInteger(media.size) || media.size < 0) return null;
  return computeStatus(media);
}

async function notifyProgress(media, origin = null) {
  try {
    const status = await computeStatus(media);
    const clients = await self.clients.matchAll({ type: "window", includeUncontrolled: true });
    for (const client of clients) {
      if (origin && safeOrigin(client.url) !== origin) continue;
      try { client.postMessage({ type: "ROOM_RANGE_PROGRESS", status }); } catch {}
    }
  } catch {}
}

async function purgeMedia(mediaId) {
  mediaEpochs.set(mediaId, getEpoch(mediaId) + 1);
  const pq = prefetchQueues.get(mediaId);
  if (pq) {
    pq.queue.length = 0;
    prefetchQueues.delete(mediaId);
  }
  const prefix = `${mediaId}:`;
  for (const [key, item] of inflight.entries()) {
    if (key.startsWith(prefix)) {
      item.controller.abort();
      inflight.delete(key);
      activePrefetchControllers.delete(key);
    }
  }
  mediaCacheIndex.delete(mediaId);

  const db = await getDb();
  const records = (await dbGetAll("blocks")).filter(item => item.mediaId === mediaId);
  await new Promise((resolve, reject) => {
    const tx = db.transaction(["media", "blocks"], "readwrite");
    tx.objectStore("media").delete(mediaId);
    const store = tx.objectStore("blocks");
    for (const item of records) store.delete([mediaId, item.index]);
    tx.oncomplete = resolve;
    tx.onerror = () => reject(tx.error || new Error("Could not clear room metadata"));
  });

  const root = await navigator.storage.getDirectory();
  await Promise.all(records.map(async item => {
    try { await root.removeEntry(item.fileName); }
    catch (error) { if (error.name !== "NotFoundError") throw error; }
  }));
}

function parseRange(header, size) {
  if (!header) return null;
  if (!/^bytes=/i.test(header) || header.includes(",") || size <= 0) return false;
  const match = /^bytes=(\d*)-(\d*)$/i.exec(header.trim());
  if (!match || (!match[1] && !match[2])) return false;
  let start, end;
  if (!match[1]) {
    const suffix = Number(match[2]);
    if (!Number.isSafeInteger(suffix) || suffix <= 0) return false;
    start = Math.max(0, size - suffix); end = size - 1;
  } else {
    start = Number(match[1]); end = match[2] ? Number(match[2]) : size - 1;
    if (!Number.isSafeInteger(start) || !Number.isSafeInteger(end) || start >= size || end < start) return false;
    end = Math.min(end, size - 1);
  }
  return { start, end };
}

function fail(status, text, headers = {}) {
  return new Response(text, { status, headers: { "Content-Type": "text/plain; charset=utf-8", "Cache-Control": "no-store", ...headers } });
}

async function readBlock(mediaId, index) {
  const record = await dbGet("blocks", [mediaId, index]);
  if (!record?.ready) {
    const idx = mediaCacheIndex.get(mediaId);
    if (idx) idx.blocks.delete(index);
    return null;
  }
  const root = await navigator.storage.getDirectory();
  try {
    const handle = await root.getFileHandle(record.fileName);
    const file = await handle.getFile();
    if (file.size === record.size) {
      const idx = mediaCacheIndex.get(mediaId);
      if (idx) idx.blocks.set(index, record.size);
      return file;
    }
    const idx = mediaCacheIndex.get(mediaId);
    if (idx) idx.blocks.delete(index);
    return null;
  } catch (error) {
    if (error.name === "NotFoundError") {
      const idx = mediaCacheIndex.get(mediaId);
      if (idx) idx.blocks.delete(index);
      return null;
    }
    throw error;
  }
}

function startBlockDownload(media, index, origin, isPrefetch) {
  const key = `${media.id}:${index}`;
  const existing = inflight.get(key);
  if (existing) {
    if (!isPrefetch) {
      existing.isPrefetch = false;
      activePrefetchControllers.delete(key);
    }
    return existing;
  }

  const blockSize = media.blockSize || BLOCK_SIZE;
  const start = index * blockSize;
  const end = Math.min(media.size - 1, start + blockSize - 1);
  const expectedLength = end - start + 1;
  const epoch = getEpoch(media.id);
  const controller = new AbortController();
  const entry = {
    mediaId: media.id,
    index,
    controller,
    waiters: 0,
    isPrefetch: !!isPrefetch,
    epoch,
    promise: null
  };
  if (isPrefetch) activePrefetchControllers.set(key, true);

  entry.promise = (async () => {
    let lastError;
    for (let attempt = 1; attempt <= MAX_FETCH_ATTEMPTS; attempt++) {
      if (controller.signal.aborted || getEpoch(media.id) !== epoch) {
        throw new DOMException("Range request cancelled", "AbortError");
      }
      const clients = await self.clients.matchAll({ type: "window", includeUncontrolled: true });
      const client = origin
        ? clients.find(item => safeOrigin(item.url) === origin)
        : clients[0];
      if (!client) throw new Error("No active room page can serve this byte range.");

      try {
        const bytes = await new Promise((resolve, reject) => {
          const channel = new MessageChannel();
          let settled = false;
          const cleanup = () => {
            clearTimeout(timer);
            controller.signal.removeEventListener("abort", onAbort);
            channel.port1.close();
          };
          const timer = setTimeout(() => {
            if (settled) return;
            settled = true;
            try { channel.port1.postMessage({ type: "cancel" }); } catch {}
            cleanup();
            reject(new Error("Range provider timed out."));
          }, 45000);
          const onAbort = () => {
            if (settled) return;
            settled = true;
            try { channel.port1.postMessage({ type: "cancel" }); } catch {}
            cleanup();
            reject(new DOMException("Range request cancelled", "AbortError"));
          };
          controller.signal.addEventListener("abort", onAbort, { once: true });
          channel.port1.onmessage = event => {
            if (settled) return;
            settled = true;
            cleanup();
            if (event.data?.ok && event.data.bytes instanceof ArrayBuffer) {
              resolve(new Uint8Array(event.data.bytes));
            } else {
              const error = new Error(event.data?.error || "Range provider failed.");
              error.name = event.data?.name || "Error";
              reject(error);
            }
          };
          client.postMessage(
            { type: "ROOM_RANGE_GET", mediaId: media.id, size: media.size, index, start, end, attempt, prefetch: entry.isPrefetch },
            [channel.port2]
          );
        });

        if (getEpoch(media.id) !== epoch || controller.signal.aborted) {
          throw new DOMException("Range request cancelled", "AbortError");
        }
        if (bytes.byteLength !== expectedLength) {
          throw new Error(`Peer returned ${bytes.byteLength} bytes instead of ${expectedLength}.`);
        }

        const root = await navigator.storage.getDirectory();
        const fileName = `bekrum-${media.id}-${index}.block`;
        const estimate = await navigator.storage.estimate?.();
        if (estimate?.quota && estimate.quota - (estimate.usage || 0) < bytes.byteLength) {
          const error = new Error("Insufficient OPFS quota for the requested range block.");
          error.name = "QuotaExceededError";
          throw error;
        }
        const handle = await root.getFileHandle(fileName, { create: true });
        const writer = await handle.createWritable();
        try {
          await writer.write(bytes);
          await writer.close();
        } catch (error) {
          try { await writer.abort(); } catch {}
          throw error;
        }

        if (getEpoch(media.id) !== epoch) {
          try { await root.removeEntry(fileName); } catch {}
          throw new DOMException("Range request cancelled", "AbortError");
        }

        await dbPut("blocks", { mediaId: media.id, index, fileName, size: bytes.byteLength, ready: true });
        const cacheEntry = await ensureCacheIndex(media);
        cacheEntry.blocks.set(index, bytes.byteLength);

        const pq = prefetchQueues.get(media.id);
        if (pq) pq.lastError = null;
        notifyProgress(media, origin);
        return true;
      } catch (error) {
        lastError = error;
        if (isAbortError(error) || isNonRetryableError(error)) throw error;
        if (attempt < MAX_FETCH_ATTEMPTS) {
          await sleep(RETRY_DELAYS_MS[Math.min(attempt - 1, RETRY_DELAYS_MS.length - 1)]);
        }
      }
    }
    throw lastError || new Error("Range request failed.");
  })().finally(() => {
    if (inflight.get(key) === entry) inflight.delete(key);
    activePrefetchControllers.delete(key);
  });

  inflight.set(key, entry);
  return entry;
}

// Reference-counted waiter: cancelling one consumer NEVER aborts another consumer sharing the same block download.
async function askPageForBlock(media, index, origin, signal) {
  if (signal?.aborted) throw new DOMException("Range request cancelled", "AbortError");
  const entry = startBlockDownload(media, index, origin, false);
  entry.waiters++;
  if (!signal) {
    try { return await entry.promise; }
    finally { entry.waiters = Math.max(0, entry.waiters - 1); }
  }
  return new Promise((resolve, reject) => {
    let settled = false;
    const onAbort = () => {
      if (settled) return;
      settled = true;
      entry.waiters = Math.max(0, entry.waiters - 1);
      if (entry.waiters === 0 && !entry.isPrefetch) {
        entry.controller.abort();
      }
      reject(new DOMException("Range request cancelled", "AbortError"));
    };
    signal.addEventListener("abort", onAbort, { once: true });
    entry.promise.then(
      value => {
        if (settled) return;
        settled = true;
        signal.removeEventListener("abort", onAbort);
        entry.waiters = Math.max(0, entry.waiters - 1);
        resolve(value);
      },
      error => {
        if (settled) return;
        settled = true;
        signal.removeEventListener("abort", onAbort);
        entry.waiters = Math.max(0, entry.waiters - 1);
        reject(error);
      }
    );
  });
}

function getOrCreatePrefetchState(media, origin) {
  let pq = prefetchQueues.get(media.id);
  if (!pq) {
    pq = { media, anchor: 0, queue: [], active: new Set(), lastError: null, origin };
    prefetchQueues.set(media.id, pq);
  } else {
    pq.media = media;
    if (origin) pq.origin = origin;
  }
  return pq;
}

function schedulePrefetch(media, startIndex, origin, count = PREFETCH_AHEAD) {
  if (!media?.size || media.size <= 0) return;
  const blockSize = media.blockSize || BLOCK_SIZE;
  const totalBlocks = Math.ceil(media.size / blockSize);
  const first = Math.max(0, startIndex);
  const last = Math.min(totalBlocks - 1, first + count - 1);
  if (first > last) return;

  const pq = getOrCreatePrefetchState(media, origin);
  const isJump = Math.abs(first - pq.anchor) > count;
  pq.anchor = first;

  // On seek jump, abort pure-prefetch downloads outside the new window and drop stale queued blocks.
  if (isJump) {
    pq.queue.length = 0;
    const prefix = `${media.id}:`;
    for (const [key, item] of inflight.entries()) {
      if (!key.startsWith(prefix)) continue;
      if (item.isPrefetch && item.waiters === 0 && (item.index < first || item.index > last)) {
        item.controller.abort();
      }
    }
  }

  const desired = [];
  for (let i = first; i <= last; i++) desired.push(i);
  const cacheEntry = mediaCacheIndex.get(media.id);
  for (const idx of desired) {
    if (cacheEntry?.loaded && cacheEntry.blocks.has(idx)) continue;
    if (inflight.has(`${media.id}:${idx}`)) continue;
    if (pq.active.has(idx)) continue;
    if (!pq.queue.includes(idx)) pq.queue.push(idx);
  }
  pq.queue.sort((a, b) => Math.abs(a - first) - Math.abs(b - first));
  pumpPrefetchQueue(media.id);
}

function pumpPrefetchQueue(mediaId) {
  const pq = prefetchQueues.get(mediaId);
  if (!pq) return;
  const epoch = getEpoch(mediaId);
  while (pq.active.size < MAX_PREFETCH_CONCURRENCY && pq.queue.length > 0) {
    if (getEpoch(mediaId) !== epoch) { pq.queue.length = 0; return; }
    const index = pq.queue.shift();
    const cacheEntry = mediaCacheIndex.get(mediaId);
    if (cacheEntry?.loaded && cacheEntry.blocks.has(index)) continue;
    if (inflight.has(`${mediaId}:${index}`)) continue;

    pq.active.add(index);
    const entry = startBlockDownload(pq.media, index, pq.origin, true);
    entry.promise
      .catch(error => {
        if (isAbortError(error)) return;
        pq.lastError = error.message || String(error);
        if (error.name === "QuotaExceededError") {
          pq.queue.length = 0;
        }
        notifyProgress(pq.media, pq.origin);
      })
      .finally(() => {
        pq.active.delete(index);
        if (getEpoch(mediaId) === epoch && pq.queue.length > 0) {
          pumpPrefetchQueue(mediaId);
        }
      });
  }
}

async function handlePrefetchMessage(mediaId, startIndex, count, origin) {
  const media = await dbGet("media", mediaId);
  if (!media?.ready || !Number.isSafeInteger(media.size) || media.size <= 0) return;
  await ensureCacheIndex(media);
  schedulePrefetch(media, startIndex, origin, count);
  notifyProgress(media, origin);
}

function blockStream(media, start, end, request) {
  let cursor = start;
  let cancelled = false;
  const origin = safeOrigin(request.url);
  const abortController = new AbortController();
  if (request.signal?.aborted) abortController.abort();
  else request.signal?.addEventListener("abort", () => abortController.abort(), { once: true });
  return new ReadableStream({
    async pull(controller) {
      try {
        if (cancelled || cursor > end) { controller.close(); return; }
        const blockSize = media.blockSize || BLOCK_SIZE;
        const index = Math.floor(cursor / blockSize);
        let file = await readBlock(media.id, index);
        if (!file) {
          await askPageForBlock(media, index, origin, abortController.signal);
          file = await readBlock(media.id, index);
        }
        if (!file) throw new Error(`OPFS block ${index} is unavailable after transfer.`);
        // Keep the lookahead window warm in the background as playback progresses.
        schedulePrefetch(media, index + 1, origin, PREFETCH_AHEAD);

        const blockStart = index * blockSize;
        const localStart = cursor - blockStart;
        const localEnd = Math.min(end, blockStart + file.size - 1) - blockStart;
        const reader = file.slice(localStart, localEnd + 1).stream().getReader();
        while (true) {
          const { done, value } = await reader.read();
          if (done) break;
          if (cancelled) { await reader.cancel(); return; }
          controller.enqueue(value);
        }
        cursor = blockStart + localEnd + 1;
        if (cursor > end) controller.close();
      } catch (error) {
        controller.error(error);
      }
    },
    cancel() { cancelled = true; abortController.abort(); }
  });
}

async function ensureRangeBlocks(media, start, end, request) {
  const blockSize = media.blockSize || BLOCK_SIZE;
  const origin = safeOrigin(request.url);
  const first = Math.floor(start / blockSize), last = Math.floor(end / blockSize);
  for (let index = first; index <= last; index++) {
    if (request.signal?.aborted) throw new DOMException("Range request cancelled", "AbortError");
    if (!await readBlock(media.id, index)) {
      await askPageForBlock(media, index, origin, request.signal);
      if (!await readBlock(media.id, index)) throw new Error(`OPFS block ${index} is missing after transfer.`);
    }
  }
}

async function serveMedia(request, url) {
  if (request.method !== "GET" && request.method !== "HEAD") return fail(405, "Method Not Allowed", { Allow: "GET, HEAD" });
  const mediaId = decodeURIComponent(url.pathname.split("/room-media/").pop() || "");
  if (!/^[A-Z0-9_-]{4,80}$/i.test(mediaId)) return fail(404, "Invalid room media id.");
  let media;
  try { media = await dbGet("media", mediaId); }
  catch (error) { return fail(500, `Media metadata error: ${error.message}`); }
  if (!media?.ready || !Number.isSafeInteger(media.size) || media.size < 0) return fail(404, "Room video metadata is unavailable.");
  await ensureCacheIndex(media);
  const common = { "Accept-Ranges": "bytes", "Content-Type": media.type || "application/octet-stream", "Cache-Control": "no-store" };
  const range = parseRange(request.headers.get("Range"), media.size);
  if (range === false) return new Response(null, { status: 416, headers: { ...common, "Content-Range": `bytes */${media.size}`, "Content-Length": "0" } });
  const start = range ? range.start : 0;
  const end = range ? range.end : media.size - 1;
  const length = media.size ? end - start + 1 : 0;
  const status = range ? 206 : 200;
  const headers = { ...common, "Content-Length": String(length), ...(range ? { "Content-Range": `bytes ${start}-${end}/${media.size}` } : {}) };
  if (request.method === "HEAD" || !length) return new Response(null, { status, headers });
  const blockSize = media.blockSize || BLOCK_SIZE;
  const startBlock = Math.floor(start / blockSize);
  const origin = safeOrigin(request.url);
  if (range) {
    const firstBlockEnd = Math.min(end, (startBlock + 1) * blockSize - 1);
    try { await ensureRangeBlocks(media, start, firstBlockEnd, request); }
    catch (error) {
      if (error.name === "QuotaExceededError") return fail(507, error.message, { "Accept-Ranges": "bytes" });
      if (error.name === "AbortError") return fail(503, error.message, { "Retry-After": "1" });
      if (error.name === "AuthError") return fail(401, error.message, { "Accept-Ranges": "bytes" });
      return fail(503, `Range unavailable: ${error.message}`, { "Accept-Ranges": "bytes", "Retry-After": "1", "X-Range-Missing": "true" });
    }
    // Kick off background lookahead immediately so the next blocks download while this range plays.
    schedulePrefetch(media, startBlock + 1, origin, PREFETCH_AHEAD);
  } else {
    schedulePrefetch(media, 1, origin, PREFETCH_AHEAD);
  }
  return new Response(blockStream(media, start, end, request), { status, headers });
}
