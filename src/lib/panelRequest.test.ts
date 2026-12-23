import assert from "node:assert/strict";
import { test } from "node:test";

import { createPanelRequest } from "./panelRequest.ts";

test("superseded panel reads cannot publish results or clear a newer error", async () => {
  const events: unknown[] = [];
  let refreshes = 0;
  const panel = createPanelRequest((busy, message) => events.push([busy, message]), () => { refreshes++; });
  const changed = new Error("The current results changed. Refresh the table and try again.");
  const old = Promise.withResolvers<number>();
  const prior = panel.run(() => old.promise, value => events.push(value));
  await panel.run(async () => { throw "read failed"; }, () => assert.fail());
  old.reject(changed);
  await prior;
  assert.deepEqual([...events], [[true, ""], [true, ""], [false, "read failed"]]);
  assert.equal(refreshes, 0);
  await panel.run(async () => { throw changed; }, () => assert.fail());
  assert.equal(refreshes, 1);
  assert.deepEqual(events.slice(-2), [[true, ""], [false, changed.message]]);
  const late = panel.run(async () => 2, value => events.push(value));
  panel.dispose();
  await late;
  assert.deepEqual(events.slice(5), [[true, ""]]);
});
