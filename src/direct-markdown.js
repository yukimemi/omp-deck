const renderMarkdown = (() => {
  const md = markdownit({
    html: false,
    breaks: true,
    highlight(code, language) {
      return language && hljs.getLanguage(language) ? hljs.highlight(code, {language, ignoreIllegals: true}).value : '';
    },
  });
  const validateLink = md.validateLink;
  md.validateLink = url => /^(https?:\/\/|mailto:)/i.test(url) && validateLink(url);
  md.renderer.rules.link_open = (tokens, i, options, env, renderer) => {
    tokens[i].attrSet('target', '_blank');
    tokens[i].attrSet('rel', 'noopener noreferrer');
    return renderer.renderToken(tokens, i, options);
  };
  // Markdown must not fetch external images. RPC image attachments are rendered separately.
  md.renderer.rules.image = (tokens, i, options, env, renderer) =>
    md.utils.escapeHtml(renderer.renderInlineAsText(tokens[i].children, options, env));

  for (const rule of ['fence', 'code_block']) {
    const original = md.renderer.rules[rule];
    md.renderer.rules[rule] = (tokens, i, options, env, renderer) => {
      const token = tokens[i];
      const language = token.info.trim().split(/\s+/)[0];
      const label = language ? 'Code · ' + md.utils.escapeHtml(language) : 'Code';
      return '<details class="code-block"><summary>' + label + '</summary>' +
        original(tokens, i, options, env, renderer) + '</details>\n';
    };
  }
  return text => md.render(text);
})();
