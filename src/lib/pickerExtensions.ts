/** GTK matches picker extension patterns case-sensitively. */
export function caseInsensitivePickerExtensions(extensions: readonly string[]): string[] {
  return extensions.flatMap(extension => {
    let variants = [''];
    for (const letter of extension.toLowerCase()) {
      const uppercase = letter.toUpperCase();
      variants = variants.flatMap(prefix => uppercase === letter
        ? [prefix + letter]
        : [prefix + letter, prefix + uppercase]);
    }
    return variants;
  });
}
