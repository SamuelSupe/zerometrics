#!/usr/bin/env node
/**
 * Sync repository docs/*.md, docs/en/*.md, and docs/*.pdf into site/ for VitePress builds.
 *
 * CRITICAL PACKAGING CONSTRAINT:
 * - Never mutate ../docs/** or write any artifacts into ../docs/.
 * - Copy ../docs/*.md -> site/docs/ (gitignored) with link & Vue-template sanitization.
 * - Copy ../docs/en/*.md -> site/en/docs/ (gitignored, if docs/en/ exists) with link & Vue-template sanitization.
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
const DEST_EN_DOCS_DIR = path.join(SITE_DIR, 'en', 'docs');
const DEST_REPORTS_DIR = path.join(SITE_DIR, 'public', 'reports');

const GITHUB_BLOB_BASE = 'https://github.com/SamuelSupe/zerometrics/blob/main';
// GitHub drops dots in numbered headings. VitePress replaces them with dashes
// and prefixes IDs that start with a digit. Leave the source manuals unchanged.
const NUMBERED_SECTIONS = new Map([
  ['testing-0.3.md#030-多租户冷热混合负载', 'testing-0.3.md#_0-3-0-多租户冷热混合负载'],
  ['multi-tenant-object-storage.md#132-正确性验收', 'multi-tenant-object-storage.md#_13-2-正确性验收'],
]);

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
 * Rewrite relative links in a plain-text (non-code) segment:
 * 1. Links to PDF reports (*.pdf) in docs/ (including ../<name>.pdf from docs/en/ or <name>.pdf):
 *    - Rewrite to /reports/<filename>.pdf (VitePress applies base: '/zerometrics/' automatically).
 * 2. Links outside docs/ (../<repoRel> from docs/ or ../../<repoRel> from docs/en/):
 *    - If target exists in the repository, rewrite to GitHub blob URL.
 *    - If target is a legacy pre-0.6 path removed from main, render safely as text + inline code.
 * 3. Relative sibling links (foo.md) stay relative (resolving to /docs/foo or /en/docs/foo).
 */
function rewriteLinks(segment, { isEn, srcDir }) {
  return segment.replace(/\[([^\]\n]+)\]\(([^)\s]+)\)/g, (full, label, rawHref) => {
    if (
      rawHref.startsWith('http://') ||
      rawHref.startsWith('https://') ||
      rawHref.startsWith('mailto:') ||
      rawHref.startsWith('#') ||
      rawHref.startsWith('/')
    ) {
      return full;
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

    // 2. Parent-directory links (../... from docs/ or ../... / ../../... from docs/en/)
    if (targetPath.startsWith('../')) {
      const absFromSrc = path.resolve(srcDir, targetPath);

      // From docs/en/, a single-level ../<file>.md may refer to a Chinese doc in docs/
      if (isEn && path.dirname(absFromSrc) === SRC_DOCS_DIR && cleanTarget.toLowerCase().endsWith('.md')) {
        const docName = path.basename(cleanTarget);
        if (fs.existsSync(path.join(SRC_EN_DOCS_DIR, docName))) {
          return `[${label}](${docName}${hash})`;
        }
        if (fs.existsSync(absFromSrc)) {
          const section = NUMBERED_SECTIONS.get(docName + hash);
          return `[${label}](/docs/${section ?? (docName + hash)})`;
        }
      }

      // Repo-relative target (../<repoRel> from docs/, or ../../<repoRel> from docs/en/)
      const repoRelFromSrc = path.relative(REPO_ROOT, absFromSrc).split(path.sep).join('/');
      if (!repoRelFromSrc.startsWith('..') && fs.existsSync(absFromSrc)) {
        return `[${label}](${GITHUB_BLOB_BASE}/${repoRelFromSrc}${hash})`;
      }

      // Fallback: strip leading ../ prefixes and check against REPO_ROOT
      const repoRel = targetPath.replace(/^(\.\.\/)+/, '');
      const absFromRoot = path.resolve(REPO_ROOT, repoRel);
      if (fs.existsSync(absFromRoot)) {
        return `[${label}](${GITHUB_BLOB_BASE}/${repoRel}${hash})`;
      }

      // Legacy source path no longer present in the workspace
      return isEn
        ? `${label} (legacy source \`${repoRel}\`)`
        : `${label}（历史源码 \`${repoRel}\`）`;
    }

    // 3. Relative sibling markdown links stay relative
    const section = NUMBERED_SECTIONS.get(cleanTarget + hash);
    if (section) return `[${label}](${section})`;

    return full;
  });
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

function transformMarkdown(source, opts) {
  // The site layout supplies one archive notice with current links for all old manuals.
  const stripped = opts.isEn
    ? source
    : source.replace(/^> 历史材料，保留原版本的设计、操作或验证条件。当前版本请查阅 .*验证说明.*$/m, '');
  const lines = stripped.split(/\r?\n/);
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
      const prefix = bqMatch[1];
      const rest = transformOutsideInlineCode(bqMatch[2], (seg) =>
        escapeVueTemplateHazards(rewriteLinks(seg, opts))
      );
      output.push(prefix + rest);
    } else {
      output.push(
        transformOutsideInlineCode(line, (seg) =>
          escapeVueTemplateHazards(rewriteLinks(seg, opts))
        )
      );
    }
  }

  return output.join('\n');
}

function syncMarkdownDir(srcDir, destDir, isEn) {
  if (!fs.existsSync(srcDir)) {
    return 0;
  }
  fs.mkdirSync(destDir, { recursive: true });
  const entries = fs.readdirSync(srcDir, { withFileTypes: true });
  let count = 0;
  for (const entry of entries) {
    if (!entry.isFile() || entry.name.startsWith('.') || !entry.name.endsWith('.md')) continue;
    const raw = fs.readFileSync(path.join(srcDir, entry.name), 'utf8');
    const transformed = transformMarkdown(raw, { isEn, srcDir });
    fs.writeFileSync(path.join(destDir, entry.name), transformed, 'utf8');
    count++;
  }
  return count;
}

function main() {
  if (!fs.existsSync(SRC_DOCS_DIR)) {
    throw new Error(`Source docs directory not found: ${SRC_DOCS_DIR}`);
  }

  // Clean and recreate generated output directories
  fs.rmSync(DEST_DOCS_DIR, { recursive: true, force: true });
  fs.rmSync(DEST_EN_DOCS_DIR, { recursive: true, force: true });
  fs.rmSync(DEST_REPORTS_DIR, { recursive: true, force: true });
  fs.mkdirSync(DEST_DOCS_DIR, { recursive: true });
  fs.mkdirSync(DEST_REPORTS_DIR, { recursive: true });

  const zhMdCount = syncMarkdownDir(SRC_DOCS_DIR, DEST_DOCS_DIR, false);
  const enMdCount = syncMarkdownDir(SRC_EN_DOCS_DIR, DEST_EN_DOCS_DIR, true);

  let pdfCount = 0;
  for (const entry of fs.readdirSync(SRC_DOCS_DIR, { withFileTypes: true })) {
    if (!entry.isFile() || entry.name.startsWith('.') || !entry.name.endsWith('.pdf')) continue;
    fs.copyFileSync(path.join(SRC_DOCS_DIR, entry.name), path.join(DEST_REPORTS_DIR, entry.name));
    pdfCount++;
  }

  console.log(
    `[sync-docs] Synced ${zhMdCount} zh docs -> site/docs/, ${enMdCount} en docs -> site/en/docs/, and ${pdfCount} PDF reports -> site/public/reports/`
  );
}

main();
