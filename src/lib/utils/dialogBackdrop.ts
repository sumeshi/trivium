import { cycleFocus, isTabKey } from "./keyboard.ts";

// Only the notification belongs above the backdrop. Background actions stay inert.
function moveToasts(from: Element, to: Element) {
  const region = from.querySelector(".toast-region");
  if (region) to.append(region);
}

export function closeModal(dialog?: HTMLDialogElement) {
  if (!dialog?.open) return;
  const home = document.querySelector(".background-notices");
  if (home) moveToasts(dialog, home);
  dialog.close();
}

/** Yield the native top layer to the close prompt without discarding the dialog's state. */
export function syncModal(dialog: HTMLDialogElement, closing: boolean, focus?: HTMLElement) {
  if (closing) {
    closeModal(dialog);
  } else if (!dialog.open) {
    dialog.showModal();
    const home = document.querySelector(".background-notices");
    if (home) moveToasts(home, dialog);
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

export function dialogControls(dialog: HTMLElement) {
  return [...dialog.querySelectorAll<HTMLElement>(
    "button, input, select, textarea, summary, a[href], [tabindex='0']",
  )].filter(control => control.tabIndex >= 0 && !control.matches(":disabled")
    && (control.checkVisibility?.({ visibilityProperty: true }) ?? control.getClientRects().length > 0));
}

export function cycleDialogFocus(dialog: HTMLElement, backwards: boolean) {
  const controls = dialogControls(dialog);
  cycleFocus(controls.length ? controls : [dialog], backwards);
}

type ModalOptions = { closing: boolean; dismiss: () => void; initialFocus?: HTMLElement };

export function modal(dialog: HTMLDialogElement, options: ModalOptions) {
  const backdrop = dismissOnBackdrop(dialog, () => options.dismiss());
  const cancel = (event: Event) => {
    event.preventDefault();
    options.dismiss();
  };
  const keydown = (event: KeyboardEvent) => {
    event.stopPropagation();
    if (!isTabKey(event) || event.defaultPrevented || event.altKey || event.ctrlKey || event.metaKey) return;
    event.preventDefault();
    cycleDialogFocus(dialog, event.shiftKey);
  };
  const update = (next: ModalOptions) => {
    options = next;
    syncModal(dialog, options.closing, options.initialFocus);
  };
  dialog.addEventListener("cancel", cancel);
  dialog.addEventListener("keydown", keydown);
  update(options);
  return {
    update,
    destroy() {
      backdrop.destroy();
      dialog.removeEventListener("cancel", cancel);
      dialog.removeEventListener("keydown", keydown);
      closeModal(dialog);
    },
  };
}
