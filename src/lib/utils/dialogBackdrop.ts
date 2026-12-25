/** Yield the native top layer to the close prompt without discarding the dialog's state. */
export function syncModal(dialog: HTMLDialogElement, closing: boolean, focus?: HTMLElement) {
  if (closing) {
    if (dialog.open) dialog.close();
  } else if (!dialog.open) {
    dialog.showModal();
    focus?.focus({ preventScroll: true });
  }
}

export function dismissOnBackdrop(dialog: HTMLElement, dismiss: () => void) {
  let startedOutside = false;
  function outside(event: MouseEvent) {
    if (event.target !== dialog) return false;
    if (dialog.localName !== "dialog") return true;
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
