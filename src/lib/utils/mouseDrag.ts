export function trackMouseDrag(move: (event: MouseEvent) => void, finish: () => void, interrupt = finish) {
  const release = (event: MouseEvent) => {
    if (event.button === 0) finish();
  };
  window.addEventListener("mousemove", move);
  window.addEventListener("mouseup", release);
  window.addEventListener("blur", interrupt);
  window.addEventListener("trivium-pause-gestures", interrupt);
  return () => {
    window.removeEventListener("mousemove", move);
    window.removeEventListener("mouseup", release);
    window.removeEventListener("blur", interrupt);
    window.removeEventListener("trivium-pause-gestures", interrupt);
  };
}
