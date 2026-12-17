export function dismissOnBackdrop(dialog: HTMLDialogElement, dismiss: () => void) {
  let startedOutside = false;
  function outside(event: MouseEvent) {
    if (event.target !== dialog) return false;
    const box = dialog.getBoundingClientRect();
    return event.clientX < box.left || event.clientX >= box.right
      || event.clientY < box.top || event.clientY >= box.bottom;
  }
  function down(event: PointerEvent) {
    startedOutside = event.button === 0 && outside(event);
  }
  function click(event: MouseEvent) {
    if (startedOutside && outside(event)) dismiss();
    startedOutside = false;
  }
  dialog.addEventListener("pointerdown", down);
  dialog.addEventListener("click", click);
  return { destroy() {
    dialog.removeEventListener("pointerdown", down);
    dialog.removeEventListener("click", click);
  } };
}
