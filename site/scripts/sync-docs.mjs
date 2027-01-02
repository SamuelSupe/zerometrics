#!/usr/bin/env node
/**
 * Sync repository docs/en/*.md, docs/*.md, and docs/*.pdf into site/ for VitePress builds.
 *
 * CRITICAL PACKAGING CONSTRAINT:
 * - Never mutate ../docs/** or write any artifacts into ../docs/.
 * - Clean stale previously synced outputs in site/docs/, site/zh/docs/, legacy site/en/docs/, and site/public/reports/.
 * - Copy the 12 active ../docs/en/*.md -> site/docs/ (default English root, gitignored) with link & Vue-template sanitization.
 * - Copy the 12 active ../docs/*.md -> site/zh/docs/ (Simplified Chinese locale, gitignored) with link & Vue-template sanitization.
 * - Copy ../docs/*.pdf -> site/public/reports/ (gitignored), covering both zh and -en.pdf reports.
 */

import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);

const SITE_DIR = path.resolve(__dirname, '..');
const REPO_ROOT = path.resolve(SITE_DIR, '..');
const SRC_DOCS_DIR = path.join(REPO_ROOT, 'docs');
const SRC_EN_DOCS_DIR = path.join(SRC_DOCS_DIR, 'en');
const DEST_DOCS_DIR = path.join(SITE_DIR, 'docs');
const DEST_ZH_DOCS_DIR = path.join(SITE_DIR, 'zh', 'docs');
const LEGACY_EN_DIR = path.join(SITE_DIR, 'en');
const LEGACY_EN_DOCS_DIR = path.join(LEGACY_EN_DIR, 'docs');
const DEST_REPORTS_DIR = path.join(SITE_DIR, 'public', 'reports');

const GITHUB_BLOB_BASE = 'https://github.com/SamuelSupe/zerometrics/blob/main';
const KNOWN_README_TARGETS = new Set(['README.md', 'README.zh-CN.md']);

// Standard HTML5 & SVG tag names that Vue 3 template compiler handles safely.
const ALLOWED_HTML_TAGS = new Set([
  'a', 'abbr', 'address', 'area', 'article', 'aside', 'audio', 'b', 'bdi', 'bdo',
  'blockquote', 'br', 'button', 'canvas', 'caption', 'cite', 'code', 'col',
  'colgroup', 'data', 'datalist', 'dd', 'del', 'details', 'dfn', 'dialog', 'div',
  'dl', 'dt', 'em', 'embed', 'fieldset', 'figcaption', 'figure', 'footer', 'form',
  'h1', 'h2', 'h3', 'h4', 'h5', 'h6', 'header', 'hgroup', 'hr', 'i', 'iframe',
  'img', 'input', 'ins', 'kbd', 'label', 'legend', 'li', 'main', 'map', 'mark',
  'menu', 'meter', 'nav', 'noscript', 'object', 'ol', 'optgroup', 'option',
  'output', 'p', 'picture', 'pre', 'progress', 'q', 'rp', 'rt', 'ruby', 's',
  'samp', 'section', 'select', 'small', 'source', 'span', 'strong', 'sub',
  'summary', 'sup', 'svg', 'path', 'rect', 'circle', 'line', 'polyline',
  'polygon', 'g', 'defs', 'lineargradient', 'stop', 'table', 'tbody', 'td',
  'template', 'textarea', 'tfoot', 'th', 'thead', 'time', 'tr', 'track', 'u',
  'ul', 'var', 'video', 'wbr',
]);

function findClosingBackticks(str, start, count) {
  let i = start;
  while (i < str.length) {
    if (str[i] === '`') {
      let run = 0;
      while (i + run < str.length && str[i + run] === '`') {
        run++;
      }
      if (run === count) {
        return i;
      }
      i += run;
    } else {
      i++;
    }
  }
  return -1;
}

/**
 * Split a line into segments alternating between plain text and inline code spans
 * (`...`, ``...``, etc.) so transformations never touch inline code.
 */
function transformOutsideInlineCode(line, transformFn) {
  let result = '';
  let i = 0;
  let plainStart = 0;

  while (i < line.length) {
    if (line[i] === '`') {
      let tickCount = 0;
      while (i + tickCount < line.length && line[i + tickCount] === '`') {
        tickCount++;
      }
      const closeIdx = findClosingBackticks(line, i + tickCount, tickCount);
      if (closeIdx !== -1) {
        if (i > plainStart) {
          result += transformFn(line.slice(plainStart, i));
        }
        const spanEnd = closeIdx + tickCount;
        result += line.slice(i, spanEnd);
        i = spanEnd;
        plainStart = i;
        continue;
      }
      i += tickCount;
      continue;
    }
    i++;
  }

  if (plainStart < line.length) {
    result += transformFn(line.slice(plainStart));
  }
  return result;
}

/**
 * Rewrite a single Markdown link `[label](rawHref)` for VitePress site paths:
 * 1. Links to PDF reports (*.pdf) -> `/reports/<filename>.pdf`.
 * 2. Cross-locale links (`en/<doc>.md` from `docs/` -> `/docs/<doc>.md`, or `../<doc>.md` from `docs/en/` -> `/zh/docs/<doc>.md`).
 * 3. Repo-relative links outside `docs/` (`../...` or `../../...`) -> GitHub blob URL if present (or known README target).
 * 4. Sibling `.md` links stay relative (`/docs/<doc>` or `/zh/docs/<doc>`).
 */
function rewriteSingleLink(label, rawHref, { isEn, srcDir, fileName }) {
  if (
    rawHref.startsWith('http://') ||
    rawHref.startsWith('https://') ||
    rawHref.startsWith('mailto:') ||
    rawHref.startsWith('#') ||
    rawHref.startsWith('/')
  ) {
    return `[${label}](${rawHref})`;
  }

  const hashIdx = rawHref.indexOf('#');
  const targetPath = hashIdx === -1 ? rawHref : rawHref.slice(0, hashIdx);
  const hash = hashIdx === -1 ? '' : rawHref.slice(hashIdx);
  const cleanTarget = targetPath.replace(/^\.\//, '');

  // 1. Local PDF report links (e.g. foo.pdf, ./foo.pdf, or ../foo.pdf from docs/en/)
  if (cleanTarget.toLowerCase().endsWith('.pdf')) {
    const pdfName = path.basename(cleanTarget);
    return `[${label}](/reports/${pdfName}${hash})`;
  }

  // 2. Cross-locale link from docs/<file>.md (/zh/docs/) to docs/en/<doc>.md (/docs/)
  if (!isEn && cleanTarget.startsWith('en/') && cleanTarget.toLowerCase().endsWith('.md')) {
    const docName = path.basename(cleanTarget);
    if (fs.existsSync(path.join(SRC_EN_DOCS_DIR, docName))) {
      return `[${label}](/docs/${docName}${hash})`;
    }
  }

  // 3. Parent-directory links (../... from docs/ or ../... / ../../... from docs/en/)
  if (targetPath.startsWith('../')) {
    const absFromSrc = path.resolve(srcDir, targetPath);

    // From docs/en/ (/docs/), a single-level ../<file>.md refers to a Chinese doc in docs/ (/zh/docs/)
    if (isEn && path.dirname(absFromSrc) === SRC_DOCS_DIR && cleanTarget.toLowerCase().endsWith('.md')) {
      const docName = path.basename(cleanTarget);
      if (docName === fileName || /中文/.test(label)) {
        if (fs.existsSync(absFromSrc)) {
          return `[${label}](/zh/docs/${docName}${hash})`;
        }
      }
      if (fs.existsSync(path.join(SRC_EN_DOCS_DIR, docName))) {
        return `[${label}](${docName}${hash})`;
      }
      if (fs.existsSync(absFromSrc)) {
        return `[${label}](/zh/docs/${docName}${hash})`;
      }
    }

    // Repo-relative target (../<repoRel> from docs/, or ../../<repoRel> from docs/en/)
    const repoRelFromSrc = path.relative(REPO_ROOT, absFromSrc).split(path.sep).join('/');
    if (!repoRelFromSrc.startsWith('..')) {
      if (repoRelFromSrc === 'README.en.md' && !fs.existsSync(absFromSrc)) {
        return `[${label}](${GITHUB_BLOB_BASE}/README.md${hash})`;
      }
      if (fs.existsSync(absFromSrc) || KNOWN_README_TARGETS.has(repoRelFromSrc)) {
        return `[${label}](${GITHUB_BLOB_BASE}/${repoRelFromSrc}${hash})`;
      }
    }

    // Fallback: strip leading ../ prefixes and check against REPO_ROOT
    const repoRel = targetPath.replace(/^(\.\.\/)+/, '');
    const absFromRoot = path.resolve(REPO_ROOT, repoRel);
    if (repoRel === 'README.en.md' && !fs.existsSync(absFromRoot)) {
      return `[${label}](${GITHUB_BLOB_BASE}/README.md${hash})`;
    }
    if (fs.existsSync(absFromRoot) || KNOWN_README_TARGETS.has(repoRel)) {
      return `[${label}](${GITHUB_BLOB_BASE}/${repoRel}${hash})`;
    }

    // Target path no longer present in the workspace
    return isEn
      ? `${label} (\`${repoRel}\`)`
      : `${label}（\`${repoRel}\`）`;
  }

  // 4. Relative sibling markdown links stay relative
  return `[${label}](${rawHref})`;
}

/**
 * Scan a line for Markdown links `[label](href)` outside top-level inline code spans,
 * properly supporting inline code spans (e.g. `[Manual (`AGENTS.md`)](../AGENTS.md)`)
 * nested inside link labels.
 */
function rewriteLinksInLine(line, opts) {
  let out = '';
  let i = 0;

  while (i < line.length) {
    // Skip top-level inline code spans untouched
    if (line[i] === '`') {
      let tickCount = 0;
      while (i + tickCount < line.length && line[i + tickCount] === '`') {
        tickCount++;
      }
      const closeIdx = findClosingBackticks(line, i + tickCount, tickCount);
      if (closeIdx !== -1) {
        out += line.slice(i, closeIdx + tickCount);
        i = closeIdx + tickCount;
        continue;
      }
      out += line.slice(i, i + tickCount);
      i += tickCount;
      continue;
    }

    // Match [label](href), skipping image syntax ![alt](src)
    if (line[i] === '[' && (i === 0 || line[i - 1] !== '!')) {
      let j = i + 1;
      let depth = 1;
      while (j < line.length && depth > 0) {
        if (line[j] === '`') {
          let tickCount = 0;
          while (j + tickCount < line.length && line[j + tickCount] === '`') {
            tickCount++;
          }
          const closeIdx = findClosingBackticks(line, j + tickCount, tickCount);
          if (closeIdx !== -1) {
            j = closeIdx + tickCount;
            continue;
          }
          j += tickCount;
          continue;
        }
        if (line[j] === '\\' && j + 1 < line.length) {
          j += 2;
          continue;
        }
        if (line[j] === '[') depth++;
        else if (line[j] === ']') depth--;
        j++;
      }

      if (depth === 0 && line[j] === '(') {
        const label = line.slice(i + 1, j - 1);
        let k = j + 1;
        while (k < line.length && line[k] !== ')' && !/\s/.test(line[k])) {
          k++;
        }
        if (k > j + 1 && line[k] === ')') {
          const rawHref = line.slice(j + 1, k);
          out += rewriteSingleLink(label, rawHref, opts);
          i = k + 1;
          continue;
        }
      }
    }

    out += line[i];
    i++;
  }

  return out;
}

/**
 * Escape non-HTML angle-bracket placeholders (e.g. <原名>, <层名>, <统计量>, <tenant>, <id>)
 * and stray Vue mustache interpolations ({{ ... }}) outside code blocks/spans so Vue 3's
 * markdown compiler parses all synced docs cleanly without errors.
 */
function escapeVueTemplateHazards(segment) {
  // Preserve HTML comments <!-- ... --> and autolinks <https://...> / <mailto:...>
  let out = segment.replace(/<([^<>\n]+)>/g, (match, inner) => {
    const trimmed = inner.trim();

    // Keep HTML comments untouched
    if (trimmed.startsWith('!--') && trimmed.endsWith('--')) {
      return match;
    }

    // Keep Markdown autolinks (<https://...>, <http://...>, <mailto:...>)
    if (/^(?:https?:\/\/|mailto:)/i.test(trimmed)) {
      return match;
    }

    // Keep legitimate closing or opening HTML tags (<tag>, </tag>, <tag attr="...">, <br/>)
    const tagMatch = trimmed.match(/^\/?([a-zA-Z][a-zA-Z0-9-]*)(?:\s[^<>]*|\/)?$/);
    if (tagMatch && ALLOWED_HTML_TAGS.has(tagMatch[1].toLowerCase())) {
      return match;
    }

    // Otherwise escape placeholder like <原名>, <tenant>, <id>, <层名>, etc.
    return `&lt;${inner}&gt;`;
  });

  // Escape raw Vue mustache delimiters outside code blocks/spans
  out = out.replace(/\{\{/g, '&#123;&#123;').replace(/\}\}/g, '&#125;&#125;');
  return out;
}

function transformLine(content, opts) {
  const withLinks = rewriteLinksInLine(content, opts);
  return transformOutsideInlineCode(withLinks, escapeVueTemplateHazards);
}

function transformMarkdown(source, opts) {
  const lines = source.split(/\r?\n/);
  const output = [];
  let inFence = false;
  let fenceChar = '';
  let fenceLen = 0;

  for (const line of lines) {
    const fenceMatch = line.match(/^\s*(`{3,}|~{3,})/);
    if (fenceMatch) {
      const marker = fenceMatch[1];
      if (!inFence) {
        inFence = true;
        fenceChar = marker[0];
        fenceLen = marker.length;
      } else if (marker[0] === fenceChar && marker.length >= fenceLen && /^\s*(`{3,}|~{3,})\s*$/.test(line)) {
        inFence = false;
        fenceChar = '';
        fenceLen = 0;
      }
      output.push(line);
      continue;
    }

    if (inFence) {
      output.push(line);
      continue;
    }

    // Preserve blockquote markers at line start while transforming content
    const bqMatch = line.match(/^(\s*(?:>\s*)+)(.*)$/);
    if (bqMatch) {
      output.push(bqMatch[1] + transformLine(bqMatch[2], opts));
    } else {
      output.push(transformLine(line, opts));
    }
  }

  return output.join('\n');
}

function clearAndEnsureDir(dirPath) {
  fs.rmSync(dirPath, { recursive: true, force: true });
  fs.mkdirSync(dirPath, { recursive: true });
}

function syncMarkdownDir(srcDir, destDir, isEn) {
  if (!fs.existsSync(srcDir)) {
    return 0;
  }
  clearAndEnsureDir(destDir);
  const entries = fs.readdirSync(srcDir, { withFileTypes: true })
    .filter((entry) => entry.isFile() && !entry.name.startsWith('.') && entry.name.endsWith('.md'))
    .sort((a, b) => a.name.localeCompare(b.name));
  let count = 0;
  for (const entry of entries) {
    const raw = fs.readFileSync(path.join(srcDir, entry.name), 'utf8');
    const transformed = transformMarkdown(raw, { isEn, srcDir, fileName: entry.name });
    fs.writeFileSync(path.join(destDir, entry.name), transformed, 'utf8');
    count++;
  }
  return count;
}

function main() {
  if (!fs.existsSync(SRC_DOCS_DIR)) {
    throw new Error(`Source docs directory not found: ${SRC_DOCS_DIR}`);
  }

  // Always clear stale previously synced Markdown and PDF artifacts before syncing
  fs.rmSync(DEST_DOCS_DIR, { recursive: true, force: true });
  fs.rmSync(DEST_ZH_DOCS_DIR, { recursive: true, force: true });
  fs.rmSync(LEGACY_EN_DOCS_DIR, { recursive: true, force: true });
  if (fs.existsSync(LEGACY_EN_DIR) && fs.readdirSync(LEGACY_EN_DIR).length === 0) {
    fs.rmdirSync(LEGACY_EN_DIR);
  }
  clearAndEnsureDir(DEST_REPORTS_DIR);

  const enMdCount = syncMarkdownDir(SRC_EN_DOCS_DIR, DEST_DOCS_DIR, true);
  const zhMdCount = syncMarkdownDir(SRC_DOCS_DIR, DEST_ZH_DOCS_DIR, false);

  let pdfCount = 0;
  for (const entry of fs.readdirSync(SRC_DOCS_DIR, { withFileTypes: true })) {
    if (!entry.isFile() || entry.name.startsWith('.') || !entry.name.endsWith('.pdf')) continue;
    fs.copyFileSync(path.join(SRC_DOCS_DIR, entry.name), path.join(DEST_REPORTS_DIR, entry.name));
    pdfCount++;
  }

  console.log(
    `[sync-docs] Synced ${enMdCount} en docs -> site/docs/, ${zhMdCount} zh docs -> site/zh/docs/, and ${pdfCount} PDF reports -> site/public/reports/`
  );
}

main();
