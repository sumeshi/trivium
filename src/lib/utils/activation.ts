import { on } from 'svelte/events';

/** A press must still refer to the same control and data when released. */
export function guardActivation(node: HTMLElement, scope: (control: Element) => readonly unknown[]) {
  function snapshot(event: Event) {
    const target = event.target as Element;
    const control = target.closest('button,input') ?? target;
    if (control.matches(':disabled,[aria-disabled=true]')) return;
    const column = control.closest<HTMLElement>('[data-column-id]')?.dataset.columnId;
    return [control, column, ...scope(control)];
  }
  type Press = ReturnType<typeof snapshot>;
  let pointer: { id: number; origin: Press } | undefined;
  let space: Press;
  function block(event: Event) {
    event.preventDefault();
    event.stopImmediatePropagation();
  }
  function check(event: Event, origin: Press) {
    const current = snapshot(event);
    if (origin && current && origin.length === current.length && origin.every((value, i) => value === current[i])) return;
    block(event);
  }

  const capture = { capture: true };
  const listeners = [
    // Touch can synthesize mousedown on a different row after the finger lifts.
    on(node, 'pointerdown', event => {
      pointer = { id: event.pointerId, origin: snapshot(event) };
    }, capture),
    on(node, 'pointercancel', () => { pointer = undefined; }, capture),
    on(node, 'contextmenu', event => {
      if (event.button !== 2 || !pointer) return;
      check(event, pointer.origin);
      pointer = undefined;
    }, capture),
    on(node, 'click', event => {
      if (!event.detail) return;
      check(event, 'pointerId' in event && pointer?.id !== event.pointerId ? undefined : pointer?.origin);
      pointer = undefined;
    }, capture),
    on(node, 'keydown', event => {
      if (event.repeat && (event.key === 'Enter' || event.key === ' ')) return block(event);
      if (event.key === ' ') space = snapshot(event);
    }, capture),
    on(node, 'keyup', event => {
      if (event.key !== ' ') return;
      check(event, space);
      space = undefined;
    }, capture),
  ];
  return { destroy: () => listeners.forEach(remove => remove()) };
}
