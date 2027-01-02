import { isTabKey } from "./keyboard.ts";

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

const controls = "button, input, select, textarea, summary, a[href], [tabindex='0']";

function canTab(control: HTMLElement) {
  return control.tabIndex >= 0 && !control.matches(":disabled")
    && (control.checkVisibility?.({ visibilityProperty: true }) ?? control.getClientRects().length > 0);
}

export function dialogControls(dialog: HTMLElement) {
  return [...dialog.querySelectorAll<HTMLElement>(controls)].filter(canTab);
}

// Let the browser handle tab order inside the dialog, including radio groups.
export function handleDialogKey(event: KeyboardEvent, dialog: HTMLElement, dismiss: () => void) {
  event.stopPropagation();
  if (event.defaultPrevented) return;
  if (event.key === "Escape") {
    event.preventDefault();
    dismiss();
    return;
  }
  if (!isTabKey(event) || event.altKey || event.ctrlKey || event.metaKey) return;
  const stops = dialogControls(dialog);
  const active = document.activeElement as HTMLElement;
  if (stops.includes(active) && active !== (event.shiftKey ? stops[0] : stops.at(-1))) return;
  event.preventDefault();
  const next = event.shiftKey ? stops.at(-1) : stops[0];
  (next ?? dialog).focus({ preventScroll: true });
}

export function cycleDialogFocus(dialog: HTMLElement, backwards: boolean) {
  // Stop at the next control without measuring the rest of a long list.
  const accepts = (node: Node) => node !== dialog && node instanceof HTMLElement && node.matches(controls) && canTab(node);
  const walker = document.createTreeWalker(dialog, NodeFilter.SHOW_ELEMENT, node =>
    accepts(node) ? NodeFilter.FILTER_ACCEPT : NodeFilter.FILTER_SKIP);
  const active = document.activeElement;
  if (active && active !== dialog && dialog.contains(active)) {
    walker.currentNode = active;
    const next = backwards ? walker.previousNode() : walker.nextNode();
    if (next) return (next as HTMLElement).focus();
    walker.currentNode = dialog;
  }
  if (backwards) {
    while (walker.lastChild()) { /* Descend through nested focusable groups. */ }
  } else walker.firstChild();
  (walker.currentNode as HTMLElement).focus();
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
    if (options.closing) return closeModal(dialog);
    if (dialog.open) return;
    dialog.showModal();
    const home = document.querySelector(".background-notices");
    if (home) moveToasts(home, dialog);
    options.initialFocus?.focus({ preventScroll: true });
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
