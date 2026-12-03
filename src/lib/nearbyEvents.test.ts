import assert from "node:assert/strict";
import test from "node:test";
import { nearbyColumnChoices, nearbyTimeColumns } from "./nearbyEvents.ts";

test("nearby timestamp choices distinguish repeated source headers", () => {
  const columns = Array.from({ length: 4096 }, (_, index) => `c${index + 1}`);
  const labels = new Map([["c1", "Host"], ["c2", "Time"], ["c4096", "Host"]]);
  const choices = nearbyColumnChoices(columns, labels);
  assert.equal(choices.length, 4096);
  assert.deepEqual(choices[0], { id: "c1", label: "Host (column 1)" });
  assert.deepEqual(choices[1], { id: "c2", label: "Time" });
  assert.deepEqual(choices[2], { id: "c3", label: "c3" });
  assert.deepEqual(choices[4095], { id: "c4096", label: "Host (column 4096)" });
});

test("context menus prefer the clicked timestamp column and retain the other choices", () => {
  const columns = ["Time", "User", "Received"];
  const kinds = { Time: "datetime", User: "string", Received: "datetime" } as const;
  assert.deepEqual(nearbyTimeColumns(columns, kinds, "Received"), ["Received", "Time"]);
  assert.deepEqual(nearbyTimeColumns(columns, kinds, "User"), ["Time", "Received"]);
  assert.deepEqual(nearbyTimeColumns(columns, {}), []);
  assert.deepEqual(nearbyTimeColumns(columns, kinds, "User", {
    User: { kind: "string", text: "2026-12-02T12:00:00Z", datetime_nanos: "1796212800000000000",
      length: 20, truncated: false },
  }), ["User", "Time", "Received"]);
});
