import { clearMocks, mockIPC } from "@tauri-apps/api/mocks";
import { createBackend, type Backend } from "../../src/lib/backend.ts";

/** Use the production IPC adapter in a Node test. Each case owns its save queue assertions. */
export async function withBackend(
  handler: Parameters<typeof mockIPC>[0],
  run: (backend: Backend) => Promise<void>,
) {
  const previous = Object.getOwnPropertyDescriptor(globalThis, "window");
  Object.defineProperty(globalThis, "window", { value: { crypto: globalThis.crypto }, configurable: true, writable: true });
  try {
    mockIPC(handler);
    await run(createBackend());
  } finally {
    clearMocks();
    if (previous) Object.defineProperty(globalThis, "window", previous);
    else Reflect.deleteProperty(globalThis, "window");
  }
}
