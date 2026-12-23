export function isHistoryShortcut(event: Pick<KeyboardEvent, "key" | "altKey">): boolean {
  return event.altKey && (event.key === "ArrowLeft" || event.key === "ArrowRight");
}

/** WebKitGTK can report Shift+Tab as Unidentified while preserving code=Tab. */
export function isTabKey(event: Pick<KeyboardEvent, "key" | "code">): boolean {
  return event.key === "Tab" || (event.key === "Unidentified" && event.code === "Tab");
}

export function cycleFocus(stops: HTMLElement[], backwards: boolean): void {
  if (!stops.length) return;
  const current = stops.findIndex(node => node === document.activeElement);
  const next = current < 0 ? (backwards ? stops.length - 1 : 0)
    : (current + (backwards ? stops.length - 1 : 1)) % stops.length;
  stops[next].focus();
}

/** Keep IME confirmation keys out of editor shortcuts, including WebKit's
 * compositionend-before-keydown ordering and its legacy keyCode 229. */
export function createCompositionGuard() {
  let composing = false;
  let endedAt = -Infinity;
  return {
    start() { composing = true; },
    end(event: Pick<CompositionEvent, "timeStamp">) {
      composing = false;
      endedAt = event.timeStamp;
    },
    reset() { composing = false; endedAt = -Infinity; },
    blocksShortcut(event: Pick<KeyboardEvent, "isComposing" | "keyCode" | "timeStamp">) {
      const sinceEnd = event.timeStamp - endedAt;
      return composing || event.isComposing || event.keyCode === 229
        || (sinceEnd >= 0 && sinceEnd <= 50);
    },
  };
}
