"use strict";

const DB_NAME = "bekrum-range-prototype";
const DB_VERSION = 2;
const BLOCK_SIZE = 1024 * 1024;
const SW_BUILD = "range-room-2";
const inflight = new Map();

self.addEventListener("install", event => event.waitUntil(self.skipWaiting()));
self.addEventListener("activate", event => event.waitUntil(self.clients.claim()));
self.addEventListener("message", event => {
  if (event.data?.type === "ROOM_RANGE_PING" && event.ports?.[0]) {
    event.ports[0].postMessage({ type: "ROOM_RANGE_PONG", build: SW_BUILD });
    return;
  }
  if (event.data?.type === "ROOM_RANGE_PURGE" && typeof event.data.mediaId === "string") {
    event.waitUntil(purgeMedia(event.data.mediaId));
  }
});
self.addEventListener("fetch", event => {
  const url = new URL(event.request.url);
  if (url.pathname.includes("/room-media/")) event.respondWith(serveMedia(event.request, url));
});

async function purgeMedia(mediaId) {
  const db = await openDb();
  let records = [];
  try {
    records = await new Promise((resolve, reject) => {
      const tx = db.transaction("blocks", "readonly");
      const req = tx.objectStore("blocks").getAll();
      req.onsuccess = () => resolve((req.result || []).filter(item => item.mediaId === mediaId));
      req.onerror = () => reject(req.error || new Error("Could not list room blocks"));
    });
    await new Promise((resolve, reject) => {
      const tx = db.transaction(["media", "blocks"], "readwrite");
      tx.objectStore("media").delete(mediaId);
      const store = tx.objectStore("blocks");
      for (const item of records) store.delete([mediaId, item.index]);
      tx.oncomplete = resolve;
      tx.onerror = () => reject(tx.error || new Error("Could not clear room metadata"));
    });
  } finally { db.close(); }
  const root = await navigator.storage.getDirectory();
  await Promise.all(records.map(async item => {
    try { await root.removeEntry(item.fileName); }
    catch (error) { if (error.name !== "NotFoundError") throw error; }
  }));
}

function openDb() {
  return new Promise((resolve, reject) => {
    const req = indexedDB.open(DB_NAME, DB_VERSION);
    req.onupgradeneeded = () => {
      const db = req.result;
      if (!db.objectStoreNames.contains("media")) db.createObjectStore("media", { keyPath: "id" });
      if (!db.objectStoreNames.contains("blocks")) db.createObjectStore("blocks", { keyPath: ["mediaId", "index"] });
    };
    req.onsuccess = () => resolve(req.result);
    req.onerror = () => reject(req.error || new Error("IndexedDB open failed"));
  });
}

async function dbGet(store, key) {
  const db = await openDb();
  try {
    return await new Promise((resolve, reject) => {
      const tx = db.transaction(store, "readonly");
      const req = tx.objectStore(store).get(key);
      req.onsuccess = () => resolve(req.result || null);
      req.onerror = () => reject(req.error || new Error("IndexedDB read failed"));
    });
  } finally { db.close(); }
}

async function dbPut(store, value) {
  const db = await openDb();
  try {
    await new Promise((resolve, reject) => {
      const tx = db.transaction(store, "readwrite");
      tx.objectStore(store).put(value);
      tx.oncomplete = resolve;
      tx.onerror = () => reject(tx.error || new Error("IndexedDB write failed"));
      tx.onabort = () => reject(tx.error || new Error("IndexedDB transaction aborted"));
    });
  } finally { db.close(); }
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
  if (!record?.ready) return null;
  const root = await navigator.storage.getDirectory();
  try {
    const handle = await root.getFileHandle(record.fileName);
    const file = await handle.getFile();
    return file.size === record.size ? file : null;
  } catch (error) {
    if (error.name === "NotFoundError") return null;
    throw error;
  }
}

async function askPageForBlock(media, index, request, signal) {
  const key = `${media.id}:${index}`;
  if (inflight.has(key)) return inflight.get(key);
  const promise = (async () => {
    const start = index * (media.blockSize || BLOCK_SIZE);
    const end = Math.min(media.size - 1, start + (media.blockSize || BLOCK_SIZE) - 1);
    let lastError;
    for (let attempt = 1; attempt <= 3; attempt++) {
      if (signal?.aborted) throw new DOMException("Range request cancelled", "AbortError");
      const clients = await self.clients.matchAll({ type: "window", includeUncontrolled: true });
      const client = clients.find(item => new URL(item.url).origin === new URL(request.url).origin);
      if (!client) throw new Error("No active room page can serve this byte range.");
      try {
        const bytes = await new Promise((resolve, reject) => {
          const channel = new MessageChannel();
          const cleanup = () => { clearTimeout(timer); signal?.removeEventListener("abort", cancel); channel.port1.close(); };
          const timer = setTimeout(() => { cleanup(); reject(new Error("Range provider timed out.")); }, 45000);
          const cancel = () => { try { channel.port1.postMessage({ type: "cancel" }); } catch {} cleanup(); reject(new DOMException("Range request cancelled", "AbortError")); };
          signal?.addEventListener("abort", cancel, { once: true });
          channel.port1.onmessage = event => {
            cleanup();
            if (event.data?.ok && event.data.bytes instanceof ArrayBuffer) resolve(new Uint8Array(event.data.bytes));
            else { const error = new Error(event.data?.error || "Range provider failed."); error.name = event.data?.name || "Error"; reject(error); }
          };
          client.postMessage({ type: "ROOM_RANGE_GET", mediaId: media.id, size: media.size, index, start, end, attempt }, [channel.port2]);
        });
        if (bytes.byteLength !== end - start + 1) throw new Error("Peer returned a range with the wrong length.");
        const root = await navigator.storage.getDirectory();
        const fileName = `bekrum-${media.id}-${index}.block`;
        const handle = await root.getFileHandle(fileName, { create: true });
        const estimate = await navigator.storage.estimate?.();
        if (estimate?.quota && estimate.quota - (estimate.usage || 0) < bytes.byteLength) {
          const error = new Error("Insufficient OPFS quota for the requested range block."); error.name = "QuotaExceededError"; throw error;
        }
        const writer = await handle.createWritable();
        try { await writer.write(bytes); await writer.close(); }
        catch (error) { try { await writer.abort(); } catch {} throw error; }
        await dbPut("blocks", { mediaId: media.id, index, fileName, size: bytes.byteLength, ready: true });
        return true;
      } catch (error) { lastError = error; if (error.name === "QuotaExceededError" || error.name === "AbortError") throw error; }
    }
    throw lastError || new Error("Range request failed.");
  })().finally(() => inflight.delete(key));
  inflight.set(key, promise);
  return promise;
}

function blockStream(media, start, end, request) {
  let cursor = start;
  let cancelled = false;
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
        if (!file) { await askPageForBlock(media, index, request, abortController.signal); file = await readBlock(media.id, index); }
        if (!file) throw new Error(`OPFS block ${index} is unavailable after transfer.`);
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
  const first = Math.floor(start / blockSize), last = Math.floor(end / blockSize);
  for (let index = first; index <= last; index++) {
    if (request.signal?.aborted) throw new DOMException("Range request cancelled", "AbortError");
    if (!await readBlock(media.id, index)) {
      await askPageForBlock(media, index, request, request.signal);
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
  const common = { "Accept-Ranges": "bytes", "Content-Type": media.type || "application/octet-stream", "Cache-Control": "no-store" };
  const range = parseRange(request.headers.get("Range"), media.size);
  if (range === false) return new Response(null, { status: 416, headers: { ...common, "Content-Range": `bytes */${media.size}`, "Content-Length": "0" } });
  const start = range ? range.start : 0;
  const end = range ? range.end : media.size - 1;
  const length = media.size ? end - start + 1 : 0;
  const status = range ? 206 : 200;
  const headers = { ...common, "Content-Length": String(length), ...(range ? { "Content-Range": `bytes ${start}-${end}/${media.size}` } : {}) };
  if (request.method === "HEAD" || !length) return new Response(null, { status, headers });
  if (range) {
    const blockSize = media.blockSize || BLOCK_SIZE;
    const firstBlockEnd = Math.min(end, (Math.floor(start / blockSize) + 1) * blockSize - 1);
    try { await ensureRangeBlocks(media, start, firstBlockEnd, request); }
    catch (error) {
      if (error.name === "QuotaExceededError") return fail(507, error.message, { "Accept-Ranges": "bytes" });
      if (error.name === "AbortError") return fail(503, error.message, { "Retry-After": "1" });
      return fail(503, `Range unavailable: ${error.message}`, { "Accept-Ranges": "bytes", "Retry-After": "1", "X-Range-Missing": "true" });
    }
  }
  return new Response(blockStream(media, start, end, request), { status, headers });
}
