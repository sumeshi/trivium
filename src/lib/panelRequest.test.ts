import assert from "node:assert/strict";
import { test } from "node:test";

import { createPanelRequest, shouldRequestPanel } from "./panelRequest.ts";

test("closed panel never requests data", () => {
  assert.equal(
    shouldRequestPanel({ open: false, projectId: "p1", column: "c1" }),
    false
  );
});

test("open panel requests only when project and column are ready", () => {
  assert.equal(
    shouldRequestPanel({ open: true, projectId: "p1", column: "c1" }),
    true
  );
  assert.equal(
    shouldRequestPanel({ open: true, projectId: "", column: "c1" }),
    false
  );
  assert.equal(
    shouldRequestPanel({ open: true, projectId: "p1", column: "" }),
    false
  );
});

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
