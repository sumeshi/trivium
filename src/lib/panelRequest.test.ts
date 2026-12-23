import assert from "node:assert/strict";
import { test } from "node:test";

import { createPanelRequest } from "./panelRequest.ts";

test("superseded panel reads cannot publish results or clear a newer error", async () => {
  const events: unknown[] = [];
  const panel = createPanelRequest((busy, message) => events.push([busy, message]));
  const old = Promise.withResolvers<number>();
  const prior = panel.run(() => old.promise, value => events.push(value));
  await panel.run(async () => { throw "read failed"; }, () => assert.fail());
  old.resolve(1);
  await prior;
  assert.deepEqual([...events], [[true, ""], [true, ""], [false, "read failed"]]);
  const late = panel.run(async () => 2, value => events.push(value));
  panel.dispose();
  await late;
  assert.deepEqual(events.slice(3), [[true, ""]]);
});
