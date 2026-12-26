export type RowJump = { rowIndex: number; signal: AbortSignal };

/** First and last links belong to the result that supplied their row IDs. */
export function createObservationLinks() {
  let owner: AbortController | undefined;
  return {
    to(rowIndex: number): RowJump {
      owner ??= new AbortController();
      return { rowIndex, signal: owner.signal };
    },
    invalidate() {
      owner?.abort();
      owner = undefined;
    },
  };
}
