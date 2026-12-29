import { tick } from "svelte";

export function focusIfLost(...targets: (HTMLElement | null | undefined)[]): void {
  const active = document.activeElement;
  if (active && active !== document.body && active.isConnected && !active.matches(":disabled")) return;
  for (const target of targets) {
    if (!target?.isConnected || target.matches(":disabled")) continue;
    target.focus({ preventScroll: true });
    if (document.activeElement === target) return;
  }
}

export function releaseOffscreenFocus(event: Event): void {
  const viewport = event.currentTarget as HTMLElement;
  const control = viewport.ownerDocument.activeElement;
  if (!control || control === viewport || !viewport.contains(control)) return;
  const item = control.getBoundingClientRect();
  const bounds = viewport.getBoundingClientRect();
  if (item.bottom <= bounds.top || item.top >= bounds.bottom || item.right <= bounds.left || item.left >= bounds.right) {
    viewport.focus({ preventScroll: true });
  }
}

/** Keep the active control visible, or stop on its group at the end of navigation. */
export async function keepNavigationFocus(group?: HTMLElement | null, fallback?: HTMLElement | null, start?: HTMLElement): Promise<void> {
  const trigger = group?.ownerDocument.activeElement;
  if (!group || !trigger || !group.contains(trigger)) return;
  await tick();
  if (document.activeElement !== trigger && document.activeElement !== document.body) return;
  const target = !group.isConnected ? fallback
    : !trigger.isConnected || trigger.matches(":disabled, [aria-disabled=true]") ? group : trigger;
  if (!(target instanceof HTMLElement) || !target.isConnected) return;
  if (target !== document.activeElement) target.focus({ preventScroll: true });
  (start ?? target).scrollIntoView({ block: start ? "start" : "nearest", inline: "nearest" });
}

export function isHistoryShortcut(event: Pick<KeyboardEvent, "key" | "altKey">): boolean {
  return event.altKey && (event.key === "ArrowLeft" || event.key === "ArrowRight");
}

export function isWorkspaceHistoryShortcut(event: KeyboardEvent): boolean {
  if (!isHistoryShortcut(event)) return false;
  const target = event.target as HTMLElement | null;
  return !target || !(target.isContentEditable || ["INPUT", "TEXTAREA", "SELECT"].includes(target.tagName));
}

/** WebKitGTK can report Shift+Tab as Unidentified while preserving code=Tab. */
export function isTabKey(event: Pick<KeyboardEvent, "key" | "code">): boolean {
  return event.key === "Tab" || (event.key === "Unidentified" && event.code === "Tab");
}

export function unmodifiedKey(event: KeyboardEvent, allowShift = false): string | undefined {
  if (event.defaultPrevented || event.isComposing || event.keyCode === 229 || event.altKey
    || event.ctrlKey || event.metaKey || (event.shiftKey && !allowShift)) return;
  return event.key;
}

export function menuItemIndex(key: string, current: number, count: number): number | null {
  if (!count) return null;
  switch (key) {
    case "ArrowDown": return (current + 1) % count;
    case "ArrowUp": return current > 0 ? current - 1 : count - 1;
    case "Home": return 0;
    case "End": return count - 1;
    default: return null;
  }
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
