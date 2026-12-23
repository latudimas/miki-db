interface CorruptTailMessage {
  readonly fileName: string;
  readonly bytes: Uint8Array;
}

interface SyncAccessHandle {
  getSize(): number;
  write(buffer: ArrayBufferView, options?: { at?: number }): number;
  flush(): void;
  close(): void;
}

interface SyncFileHandle {
  createSyncAccessHandle(): Promise<SyncAccessHandle>;
}

globalThis.addEventListener("message", (event) => {
  const payload = (event as MessageEvent<CorruptTailMessage>).data;
  void (async () => {
    try {
      const root = await navigator.storage.getDirectory();
      const fileHandle = (await root.getFileHandle(payload.fileName, {
        create: true,
      })) as unknown as SyncFileHandle;
      const syncHandle = await fileHandle.createSyncAccessHandle();
      try {
        const startSize = syncHandle.getSize();
        syncHandle.write(payload.bytes, { at: startSize });
        syncHandle.flush();
        const endSize = syncHandle.getSize();
        globalThis.postMessage({ ok: true, startSize, endSize });
      } finally {
        syncHandle.close();
      }
    } catch (error) {
      globalThis.postMessage({
        ok: false,
        message: error instanceof Error ? error.message : String(error),
      });
    }
  })();
});
