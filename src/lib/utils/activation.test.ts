import assert from "node:assert/strict";
import { test } from "node:test";
import { guardActivation } from "./activation.ts";

async function panel() {
  const target = { project: "case-a", row: 43, column: "message", disabled: false };
  const node = new EventTarget() as HTMLElement;
  const button = () => ({
    closest: () => ({ dataset: { columnId: target.column } }),
    matches: () => target.disabled,
  });
  let control = button();
  Object.assign(node, { closest: () => control });
  guardActivation(node, () => [target.project, target.row]);
  await Promise.resolve();
  const send = (type: string, detail = 1, pointerId = 1) => node.dispatchEvent(Object.assign(
    new Event(type, { cancelable: true }), { detail, button: type === "contextmenu" ? 2 : 0, pointerId, key: " " },
  ));
  return { node, target, send, replaceControl() { control = button(); } };
}

test("a press is cancelled when the target changes or becomes available only after the press", async () => {
  for (const change of [{ row: 115 }, { column: "host" }, { project: "case-b" }, { disabled: false }]) {
    for (const event of ["click", "contextmenu", "keyup"]) {
      const { target, send } = await panel();
      target.disabled = "disabled" in change;
      const press = event === "keyup" ? "keydown" : "pointerdown";
      send(press);
      Object.assign(target, change);
      if (event === "click") send("mousedown");
      assert.equal(send(event), false);
      send(press);
      assert.equal(send(event), true);
    }
  }
});

test("a retargeted or cancelled tap cannot activate another control, but keyboard clicks still work", async () => {
  const { send, replaceControl } = await panel();
  send("pointerdown");
  replaceControl();
  assert.equal(send("click"), false);
  send("pointerdown");
  assert.equal(send("click", 1, 2), false);
  send("pointerdown");
  send("pointercancel");
  assert.equal(send("click"), false);
  assert.equal(send("click", 0), true);
  assert.equal(send("contextmenu"), true);
});

test("holding an activation key cannot repeat a write after the first one completes", async () => {
  const { node } = await panel();
  const repeat = (key: string) => node.dispatchEvent(Object.assign(
    new Event("keydown", { cancelable: true }), { key, repeat: true },
  ));
  assert.equal(repeat("Enter"), false);
  assert.equal(repeat(" "), false);
  assert.equal(repeat("ArrowDown"), true);
});
