export const SEARCH_EXAMPLES = [
  ['Lorem ipsum', 'Both terms (AND)'],
  ['Lorem | ipsum', 'Either term (OR)'],
  ['-amet', 'Exclude the term (NOT)'],
  ['"Lorem ipsum"', 'Quote phrases or text with colons'],
  ['-"Lorem ipsum"', 'Exclude the phrase'],
  ['column:value', 'Search one named column'],
  ['"Event ID":4624', 'Quote a column name containing spaces'],
  ['column:"Lorem ipsum"', 'A phrase in one column'],
  ['@tag:review', 'Rows with the tag review'],
  ['@tag:*', 'Rows with any tag'],
] as const;

export const SEARCH_PLACEHOLDER = '"Lorem ipsum" dolor | sit -amet';
export const RULES_FEATURES = 'AND/OR groups, comparisons, dates and regex';

export const SEARCH_SYNTAX_HELP = [
  'Case-insensitive text search.',
  ...SEARCH_EXAMPLES.map(([query, meaning]) => `${query} — ${meaning}`),
  `Use Filter → Rules for ${RULES_FEATURES}.`,
].join('\n');
