import type * as Wire from "../generated/engine";

/** Frozen wire definitions are shared by filtering, extraction and the catalog. */
export type FormatDefinition = Wire.FormatDefinition;
export type FormatCatalog = Wire.FormatCatalog;
export type FormatCatalogEntry = Wire.FormatCatalogEntry;
export type FormatCondition = Wire.FormatCondition;
export type FormatValidation = Wire.FormatValidation;

const VALIDATIONS = {
  "ipv4-like": true, "ipv6-like": true, "domain-like": true, "http-url-like": true,
  "ipv6": true, "ipv4-cidr": true, "ipv6-cidr": true, "ip-port": true,
  "http-url": true, "domain": true, "email": true, "mac": true,
  "windows-sid": true, "uuid": true, "cve": true, "defanged-ipv4": true,
  "defanged-url": true, "defanged-domain": true, "powershell-encoded": true, "jwt": true,
  "pem": true, "ssh-public-key": true, "bitlocker-recovery-key": true, "base64": true,
  "hex": true,
} satisfies Record<FormatValidation, true>;

function cloneExamples(examples: Wire.FormatExample[]) {
  return examples.map(({ text, values }) => ({ text, values: [...values] }));
}

/** Editor copies preserve empty examples and share only immutable strings. */
export function cloneFormat(definition: FormatDefinition): FormatDefinition {
  const copy = { ...definition };
  if (definition.examples) copy.examples = cloneExamples(definition.examples);
  return copy;
}

/** Presets and saved views can return the same definition in different field orders. */
export function formatSnapshot({ id, name, pattern, valueGroup, validation, examples }: FormatDefinition): FormatDefinition {
  const snapshot: FormatDefinition = { id, name, pattern };
  if (valueGroup !== undefined) snapshot.valueGroup = valueGroup;
  if (validation !== undefined) snapshot.validation = validation;
  if (examples?.length) snapshot.examples = cloneExamples(examples);
  return snapshot;
}

export function sameFormatDefinition(a: FormatDefinition, b: FormatDefinition): boolean {
  if (a.id !== b.id || a.name !== b.name || a.pattern !== b.pattern
    || a.validation !== b.validation || a.valueGroup !== b.valueGroup) return false;
  const left = a.examples ?? [], right = b.examples ?? [];
  return left.length === right.length && left.every(({ text, values }, i) =>
    text === right[i].text && values.length === right[i].values.length
      && values.every((value, j) => value === right[i].values[j]));
}

const record = (value: unknown): value is Record<string, unknown> =>
  value !== null && typeof value === "object" && !Array.isArray(value);
const DEFINITION_FIELDS = new Set(["id", "name", "pattern", "valueGroup", "validation", "examples"]);

/** Structural checks only. The Rust matcher validates expressions and examples. */
export function isFormatDefinition(value: unknown): value is FormatDefinition {
  if (!record(value) || typeof value.id !== "string" || !value.id.trim()
    || typeof value.name !== "string" || !value.name.trim() || typeof value.pattern !== "string") return false;
  if (Object.keys(value).some(field => !DEFINITION_FIELDS.has(field))) return false;
  if (value.valueGroup !== undefined && typeof value.valueGroup !== "string") return false;
  if (value.validation !== undefined && (typeof value.validation !== "string" || !Object.hasOwn(VALIDATIONS, value.validation))) return false;
  return value.examples === undefined || (Array.isArray(value.examples) && value.examples.every(example =>
    record(example) && Object.keys(example).every(field => field === "text" || field === "values")
    && typeof example.text === "string" && Array.isArray(example.values)
    && example.values.every(item => typeof item === "string")));
}

export function parseFormatDefinition(value: unknown): FormatDefinition {
  if (!isFormatDefinition(value)) throw new Error("Invalid pattern definition.");
  return cloneFormat(value);
}

export function formatFileName(definition: FormatDefinition): string {
  const name = definition.name.trim().replace(/[^\p{L}\p{N}._-]+/gu, "-").slice(0, 80).replace(/[.-]+$/g, "");
  return `trivium-pattern-${name || "custom"}.json`;
}
