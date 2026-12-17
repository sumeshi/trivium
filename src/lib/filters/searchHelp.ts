export const SEARCH_EXAMPLES = [
  ['alpha bravo', 'Both terms (AND)'],
  ['alpha | bravo', 'Either term (OR)'],
  ['-charlie', 'Exclude charlie (NOT)'],
  ['"alpha bravo"', 'Keep the phrase together'],
  ['-"alpha bravo"', 'Exclude the phrase'],
  ['column:value', 'Search one named column'],
  ['"Event ID":4624', 'Quote a column name containing spaces'],
  ['column:"alpha bravo"', 'A phrase in one column'],
  ['@tag:review', 'Rows with the tag review'],
  ['@tag:*', 'Rows with any tag'],
] as const;

export const SEARCH_PLACEHOLDER = '"alpha bravo" charlie | delta -echo';

export const SEARCH_SYNTAX_HELP = [
  'Case-insensitive text search.',
  ...SEARCH_EXAMPLES.map(([query, meaning]) => `${query} — ${meaning}`),
  'Quote literal colons: "https://example.test".',
  'Use Filter → Rules for grouped AND/OR, comparisons, dates or regular expressions.',
].join('\n');
