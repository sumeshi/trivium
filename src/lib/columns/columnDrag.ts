import { isTabKey } from '../utils/keyboard.ts';

export type ColumnDrop = { id: string; after: boolean };

interface DragOptions {
  readonly header: HTMLElement | null;
  readonly body: HTMLDivElement | null;
  readonly frozenEdge: number;
  scroll(body: HTMLDivElement): void;
  activate(): void;
  highlight(target: ColumnDrop | null): void;
  finish(target: ColumnDrop | null, suppressClick: boolean): void;
}

export function trackColumnDrag(start: PointerEvent, options: DragOptions) {
  const element = start.currentTarget as HTMLElement;
  const { pointerId } = start;
  const listeners = new AbortController();
  const { signal } = listeners;
  let active = false;
  let x = start.clientX, y = start.clientY;
  let frame: number | null = null;
  let target: ColumnDrop | null = null;

  function finish(drop: ColumnDrop | null, suppressClick: boolean) {
    if (signal.aborted) return;
    listeners.abort();
    if (frame !== null) cancelAnimationFrame(frame);
    if (element.hasPointerCapture(pointerId)) element.releasePointerCapture(pointerId);
    options.finish(drop, suppressClick);
  }

  const cancel = () => finish(null, true);
  function cancelPointer(event: PointerEvent) {
    if (event.pointerId !== pointerId) return;
    // Touch can transfer implicit capture from the button to the heading.
    if (event.type === 'lostpointercapture' && active && event.target !== element) return;
    cancel();
  }

  function updateTarget() {
    const heading = document.elementFromPoint(x, y)?.closest<HTMLElement>('.column-heading[data-column-id]');
    if (!heading || !options.header?.contains(heading)) {
      if (target) options.highlight(target = null);
      return;
    }
    const rect = heading.getBoundingClientRect();
    const id = heading.dataset.columnId!, after = x >= rect.left + rect.width / 2;
    if (target?.id === id && target.after === after) return;
    target = { id, after };
    options.highlight(target);
  }

  function pan() {
    frame = null;
    const { body, header } = options;
    if (!body || !header) return;
    const rect = header.getBoundingClientRect();
    const direction = y < rect.top || y > rect.bottom ? 0
      : x > rect.right - 40 ? 1
      : x < rect.left + Math.min(options.frozenEdge, rect.width - 40) + 20 ? -1 : 0;
    const previousLeft = body.scrollLeft;
    if (direction) body.scrollLeft += direction * 14;
    if (body.scrollLeft !== previousLeft) options.scroll(body);
    updateTarget();
    if (body.scrollLeft !== previousLeft) frame = requestAnimationFrame(pan);
  }

  function move(event: PointerEvent) {
    if (event.pointerId !== pointerId) return;
    x = event.clientX;
    y = event.clientY;
    if (!active) {
      if (Math.hypot(x - start.clientX, y - start.clientY) < 5) return;
      active = true;
      options.activate();
      element.setPointerCapture(pointerId);
    }
    event.preventDefault();
    updateTarget();
    if (frame === null) frame = requestAnimationFrame(pan);
  }

  function drop(event: PointerEvent) {
    if (event.pointerId !== pointerId) return;
    if (!active) return finish(null, false);
    x = event.clientX;
    y = event.clientY;
    event.preventDefault();
    updateTarget();
    finish(target, true);
  }

  window.addEventListener('pointermove', move, { signal, passive: false });
  window.addEventListener('pointerup', drop, { signal });
  window.addEventListener('pointercancel', cancelPointer, { signal });
  window.addEventListener('lostpointercapture', cancelPointer, { signal });
  window.addEventListener('keydown', event => {
    if (event.key !== 'Escape' && !isTabKey(event)) return;
    cancel();
    if (event.key === 'Escape') { event.preventDefault(); event.stopPropagation(); }
  }, { signal, capture: true });
  window.addEventListener('blur', cancel, { signal });
  window.addEventListener('trivium-pause-gestures', cancel, { signal });
  return cancel;
}
