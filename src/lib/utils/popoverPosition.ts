export interface PopoverRect {
  left: number;
  top: number;
  right: number;
  bottom: number;
  width: number;
  height: number;
}

export interface PopoverSize {
  width: number;
  height: number;
}

export interface PopoverViewport {
  width: number;
  height: number;
}

export interface PopoverPosition {
  top: number;
  left: number;
  width: number;
  maxHeight: number;
  placement: 'top' | 'bottom';
}

export interface PopoverPlacementOptions {
  gap?: number;
  margin?: number;
}

const clamp = (value: number, min: number, max: number) => Math.min(max, Math.max(min, value));

/** Place a fixed popover beside its anchor, flipping and clamping it into the viewport. */
export function placePopover(
  anchor: PopoverRect,
  menu: PopoverSize,
  viewport: PopoverViewport,
  options: PopoverPlacementOptions = {},
): PopoverPosition {
  const gap = Math.max(0, options.gap ?? 6);
  const margin = Math.max(0, options.margin ?? 8);
  const viewportWidth = Math.max(0, viewport.width);
  const viewportHeight = Math.max(0, viewport.height);
  const availableWidth = Math.max(0, viewportWidth - margin * 2);
  const availableHeight = Math.max(0, viewportHeight - margin * 2);
  const width = Math.min(Math.max(0, menu.width), availableWidth);
  const visibleHeight = Math.min(Math.max(0, menu.height), availableHeight);
  const left = clamp(anchor.left, margin, Math.max(margin, viewportWidth - margin - width));

  const below = anchor.bottom + gap;
  const above = anchor.top - gap - visibleHeight;
  const fitsBelow = below + visibleHeight <= viewportHeight - margin;
  const fitsAbove = above >= margin;
  let placement: PopoverPosition['placement'];
  if (fitsBelow) placement = 'bottom';
  else if (fitsAbove) placement = 'top';
  else {
    const belowSpace = Math.max(0, viewportHeight - margin - below);
    const aboveSpace = Math.max(0, anchor.top - gap - margin);
    placement = aboveSpace > belowSpace ? 'top' : 'bottom';
  }
  const desiredTop = placement === 'bottom' ? below : anchor.top - gap - visibleHeight;
  const top = clamp(desiredTop, margin, Math.max(margin, viewportHeight - margin - visibleHeight));

  return { top, left, width, maxHeight: availableHeight, placement };
}

export function dismissOnLayoutChange(panel: HTMLElement, close?: (restoreFocus: boolean) => void) {
  if (!close) return;
  const dismiss = (event: Event) => {
    if (event.target instanceof Node && panel.contains(event.target)) return;
    close(panel.contains(document.activeElement));
  };
  window.addEventListener('scroll', dismiss, true);
  window.addEventListener('resize', dismiss);
  return { destroy() {
    window.removeEventListener('scroll', dismiss, true);
    window.removeEventListener('resize', dismiss);
  } };
}
