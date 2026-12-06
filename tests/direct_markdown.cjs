// Run with: node --test tests/direct_markdown.cjs
const { test } = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const vm = require('node:vm');

const render = vm.runInNewContext([
  'src/vendor/markdown-it.min.js', 'src/vendor/highlight.min.js', 'src/direct-markdown.js',
].map(path => fs.readFileSync(path, 'utf8')).join('\n') + '\nrenderMarkdown');

test('assistant Markdown renders headings, tables, lists and inline formatting', () => {
  const html = render('### Steer\n\n|Mode|Action|\n|---|---|\n|**Steer**|Follow-up|\n\n- use `--help`');
  assert.match(html, /<h3>Steer<\/h3>/);
  assert.match(html, /<table>[\s\S]*<td><strong>Steer<\/strong><\/td>[\s\S]*<\/table>/);
  assert.match(html, /<li>use <code>--help<\/code><\/li>/);
});

test('complete and unfinished code fences are folded; known languages are highlighted', () => {
  for (const suffix of ['\n```', '']) {
    const html = render('```rust\nfn main() { let x = "<tag>"; }' + suffix);
    assert.match(html, /<details class="code-block"><summary>Code · rust<\/summary>/);
    assert.match(html, /<span class="hljs-keyword">fn<\/span>/);
    assert.match(html, /&lt;tag&gt;/);
  }
  assert.match(render('```unknown\n<test>\n```'), /<details class="code-block">.*<summary>Code · unknown<\/summary><pre><code class="language-unknown">&lt;test&gt;/s);
  assert.match(render('    plain code'), /<details class="code-block"><summary>Code<\/summary><pre><code>plain code/);
});

test('Markdown does not emit raw HTML, external images or non-web links', () => {
  const html = render('<em>raw</em>\n\n![Diagram](https://example.com/image.png)\n\n[local](file:///tmp/a) [web](https://example.com/)');
  assert.match(html, /&lt;em&gt;raw&lt;\/em&gt;/);
  assert.match(html, /<p>Diagram<\/p>/);
  assert.doesNotMatch(html, /<img|href="file:/);
  assert.match(html, /<a href="https:\/\/example\.com\/" target="_blank" rel="noopener noreferrer">web<\/a>/);
});

test('assistant text remains visible when Markdown is unavailable or throws', () => {
  const page = fs.readFileSync('src/direct.html', 'utf8');
  const source = page.slice(page.indexOf('  function renderContent('), page.indexOf('  function identity('));
  const text = '<em>raw</em>\n**bold**';
  for (const renderer of ['', 'const renderMarkdown = () => { throw new Error("render failed"); };']) {
    const content = [];
    const renderContent = vm.runInNewContext(renderer + '\n' + source + '\nrenderContent', {
      element: (tag, textContent, className) => ({tag, textContent, className}),
    });
    const parent = {append: node => content.push(node)};
    renderContent(parent, text, true);
    renderContent(parent, [{type: 'text', text}], true);
    assert.deepEqual(content, Array(2).fill({tag: 'div', textContent: text, className: 'content'}));
  }
});
