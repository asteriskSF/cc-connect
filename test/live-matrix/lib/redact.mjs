// redactor returns a function that replaces each private term (server name,
// homeserver URL, home folder, temporary folder) with a placeholder, longest
// term first, so a report or screenshot shows no machine-specific detail.

export function redactor(terms) {
  const list = Object.entries(terms)
    .filter(([term]) => typeof term === 'string' && term.length >= 3)
    .sort((a, b) => b[0].length - a[0].length);
  return (text) => {
    let out = String(text ?? '');
    for (const [term, placeholder] of list) out = out.split(term).join(placeholder);
    return out;
  };
}

// localpart turns a full Matrix ID into "@name", for anything shown publicly.
export function localpart(userId) {
  return String(userId).split(':')[0];
}
