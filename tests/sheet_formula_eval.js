/* tests/sheet_formula_eval.js
 * A small evaluator of the sheet formulas that the Apps Script files of this project write into their own cells and
 * conditional rules (31_Final_Decision_Column 1.7.0, 28_Plan_Of_Record 1.0.3 and 27_Decision_Pages_v2 1.4.18, [FEED-GUARD]): IF, OR, AND, NOT, IFERROR,
 * VLOOKUP, INDEX, INDIRECT, TRIM, TO_TEXT, ROW, ROWS, NOW, N, ISNUMBER, SEARCH, LEN, LEFT, VALUE, SUBSTITUTE, COUNTA, SUMPRODUCT with
 * EXACT, TO_TEXT and LEFT over whole ranges (one value beside a range counts for each of its cells), CHAR, unary minus, & and the comparisons. It lets a harness ask
 * what a cell or a rule shows at a later minute WITHOUT another run of the script. NOW() is the workbook's clock: the
 * instant on the workbook's own time zone.
 * env = { read(sheet, row, col) -> the cell's value ('' when empty; it may itself evaluate a formula; it throws FErr('#REF!')
 *         for a sheet that is not there), lastRow(sheet), tz (IANA name of TZ) with nowMs - or nowSerial, the workbook's
 *         clock as its own date number -, sheet, row, col (the cell the formula stands in), shift (rows between the cell
 *         and the first row of its rule's range; 0 for a cell), across (the same for the columns) }.
 */
'use strict';
const TZ = { 'Asia/Riyadh': '+0300', 'Etc/UTC': '+0000', 'America/New_York': '-0500' };
const tzMin = tz => { const z = TZ[tz]; return (z[0] === '-' ? -1 : 1) * (+z.slice(1, 3) * 60 + +z.slice(3, 5)); };
class FErr extends Error {}
function fTokens(src) {
  const out = [], re = /\s*(?:("(?:[^"]|"")*")|(\d+(?:\.\d+)?)|((?:[A-Za-z_][A-Za-z0-9_]*!)?\$?[A-Z]{1,2}\$?\d*(?::\$?[A-Z]{1,2}\$?\d*)?(?![A-Za-z0-9_(]))|([A-Za-z_][A-Za-z0-9_.]*)|(<>|>=|<=|[=<>&*+\-(),]))/y;
  let m; re.lastIndex = 0;
  while (re.lastIndex < src.length) {
    const at = re.lastIndex; m = re.exec(src);
    if (!m || m[0] === '') { if (/^\s*$/.test(src.slice(at))) break; throw new Error('formula not read at ' + at + ': ' + src.slice(at, at + 40)); }
    if (m[1] !== undefined) out.push({ t: 'str', v: m[1].slice(1, -1).replace(/""/g, '"') });
    else if (m[2] !== undefined) out.push({ t: 'num', v: +m[2] });
    else if (m[3] !== undefined) out.push({ t: 'ref', v: m[3] });
    else if (m[4] !== undefined) out.push({ t: 'id', v: m[4].toUpperCase() });
    else out.push({ t: 'op', v: m[5] });
  }
  return out;
}
const colNo = s => s.split('').reduce((n, ch) => n * 26 + ch.charCodeAt(0) - 64, 0);
function fRange(text, here, shift, across) {   // 'Sheet!$A:$C', '$B20' (its row moves with the rule's row), '$A$3'
  const m = /^(?:([A-Za-z_][A-Za-z0-9_]*)!)?(\$?)([A-Z]{1,2})(\$?)(\d*)(?::(\$?)([A-Z]{1,2})(\$?)(\d*))?$/.exec(text);
  if (!m) throw new FErr('#REF!');
  const row = (abs, d) => d === '' ? null : +d + (abs ? 0 : shift), col = (abs, s) => colNo(s) + (abs ? 0 : across || 0);
  return { range: true, sheet: m[1] || here, r1: row(m[4], m[5]) || 1, c1: col(m[2], m[3]), r2: m[7] ? row(m[8], m[9]) : row(m[4], m[5]), c2: m[7] ? col(m[6], m[7]) : col(m[2], m[3]) };
}
const READ = new Map();   // a formula is taken apart once
function fEval(formula, env) {   // env = { book, sheet, row, col, nowMs, shift }
  if (!READ.has(formula)) { if (READ.size > 20000) READ.clear(); READ.set(formula, fTokens(formula.replace(/^=/, ''))); }
  const toks = READ.get(formula); let i = 0;
  const peek = () => toks[i], take = v => { const k = toks[i++]; if (v !== undefined && (!k || k.v !== v)) throw new Error('expected ' + v + ' in ' + formula.slice(0, 80)); return k; };
  const cellOf = (sheet, r, c) => env.read(sheet, r, c);
  const scalar = v => v && v.range ? cellOf(v.sheet, v.r1, v.c1) : v;
  const text = v => { v = scalar(v); return v === true ? 'TRUE' : v === false ? 'FALSE' : String(v === null || v === undefined ? '' : v); };
  const num = v => { v = scalar(v); if (typeof v === 'number') return v; if (typeof v === 'boolean') return v ? 1 : 0; if (v === '') return 0; if (/^-?\d+(\.\d+)?$/.test(String(v))) return +v; throw new FErr('#VALUE!'); };
  const truth = v => { v = scalar(v); if (typeof v === 'boolean') return v; if (typeof v === 'number') return v !== 0; throw new FErr('#VALUE!'); };
  const same = (a, b) => { a = scalar(a); b = scalar(b); return typeof a === 'string' && typeof b === 'string' ? a.toUpperCase() === b.toUpperCase() : a === b; };
  const skip = () => { let depth = 0; for (;;) { const k = toks[i]; if (!k) throw new Error('unbalanced'); if (k.v === '(') depth++; else if (k.v === ')') { if (!depth) return; depth--; } else if (k.v === ',' && !depth) return; i++; } };
  function expr() {
    let a = concat(); const k = peek();
    if (k && k.t === 'op' && ['=', '<>', '>=', '<=', '>', '<'].indexOf(k.v) >= 0) {
      i++; const b = concat();
      if (k.v === '=') return same(a, b); if (k.v === '<>') return !same(a, b);
      const x = scalar(a), y = scalar(b); if (typeof x !== typeof y) throw new FErr('#VALUE!');
      return k.v === '>=' ? x >= y : k.v === '<=' ? x <= y : k.v === '>' ? x > y : x < y;
    }
    return a;
  }
  function concat() { let a = add(); while (peek() && peek().v === '&') { i++; a = text(a) + text(add()); } return a; }
  function add() { let a = mul(); while (peek() && peek().t === 'op' && (peek().v === '+' || peek().v === '-')) { const o = take().v, b = mul(); a = o === '+' ? num(a) + num(b) : num(a) - num(b); } return a; }
  function mul() { let a = prim(); while (peek() && peek().v === '*') { i++; a = num(a) * num(prim()); } return a; }
  function args(lazy) { const out = []; take('('); if (peek().v === ')') { i++; return out; } for (;;) { out.push(lazy ? i : expr()); if (lazy) skip(); if (peek().v === ',') { i++; continue; } take(')'); return out; } }
  const grid = v => {   // a range as its rows of values; one value as one cell
    if (v && v.arr) return v.arr; if (!(v && v.range)) return [[v]];
    const out = []; for (let r = v.r1; r <= (v.r2 || env.lastRow(v.sheet)); r++) { const row = []; for (let c = v.c1; c <= v.c2; c++) row.push(cellOf(v.sheet, r, c)); out.push(row); }
    if (v.sheet !== env.sheet) env.lastRow(v.sheet);   // a sheet that is gone is an error, whatever the range
    return out;
  };
  let arrays = 0;   // inside SUMPRODUCT a range is taken cell by cell
  const each = (f, ...vs) => {
    if (!arrays) return f(...vs.map(scalar));
    let gs = vs.map(grid); const h = Math.max(...gs.map(g => g.length)), w = Math.max(...gs.map(g => g[0].length));
    gs = gs.map(g => (g.length === 1 && g[0].length === 1 ? Array.from({ length: h }, () => Array(w).fill(g[0][0])) : g));   // one value beside a range stands for every cell of it
    if (gs.some(g => g.length !== h || g.some(row => row.length !== w))) throw new FErr('#N/A');
    return { arr: gs[0].map((row, r) => row.map((x, c) => f(...gs.map(g => g[r][c])))) };
  };
  const at = (pos) => { const keep = i; i = pos; try { return expr(); } finally { i = keep; } };
  function prim() {
    const k = take();
    if (!k) throw new Error('formula ends early: ' + formula.slice(0, 80));
    if (k.t === 'str' || k.t === 'num') return k.v;
    if (k.t === 'ref') return fRange(k.v, env.sheet, env.shift || 0, env.across || 0);
    if (k.t === 'op' && k.v === '(') { const v = expr(); take(')'); return v; }
    if (k.t === 'op' && k.v === '-') return each(x => -num(x), prim());
    if (k.v === 'SUMPRODUCT') { arrays++; try { const g = args(false).map(grid); if (g.some(x => x.length !== g[0].length || x[0].length !== g[0][0].length)) throw new FErr('#VALUE!'); return g[0].reduce((n, row, r) => row.reduce((m, _, k) => m + g.reduce((p, x) => p * (typeof x[r][k] === 'number' ? x[r][k] : 0), 1), n), 0); } finally { arrays--; } }
    if (k.t !== 'id') throw new Error('unexpected ' + k.v);
    if (k.v === 'TRUE') return true; if (k.v === 'FALSE') return false;
    if (k.v === 'IF') { const a = args(true); return truth(at(a[0])) ? at(a[1]) : at(a[2]); }
    if (k.v === 'IFERROR') { const a = args(true); try { return scalar(at(a[0])); } catch (e) { if (e instanceof FErr) return at(a[1]); throw e; } }
    if (k.v === 'ISNUMBER') { const a = args(true); try { return typeof scalar(at(a[0])) === 'number'; } catch (e) { if (e instanceof FErr) return false; throw e; } }   // an error is not a number
    if (k.v === 'OR' || k.v === 'AND') { const a = args(true); let r = k.v === 'AND'; for (const p of a) { const v = truth(at(p)); r = k.v === 'AND' ? r && v : r || v; } return r; }   // every argument is evaluated, as the sheet does
    const a = args(false);
    switch (k.v) {
      case 'NOT': return !truth(a[0]);
      case 'TRIM': return text(a[0]).replace(/^\s+|\s+$/g, '').replace(/ {2,}/g, ' ');
      case 'TO_TEXT': return each(text, a[0]);
      case 'EXACT': return each((x, y) => text(x) === text(y), a[0], a[1]);
      case 'COUNTA': return grid(a[0]).reduce((n, row) => n + row.filter(x => x !== '' && x !== null && x !== undefined).length, 0);
      case 'SUBSTITUTE': return text(a[0]).split(text(a[1])).join(text(a[2]));
      case 'VALUE': { const t = text(a[0]); if (!/^-?\d+(\.\d+)?$/.test(t)) throw new FErr('#VALUE!'); return +t; }
      case 'LEN': return text(a[0]).length;
      case 'LEFT': return each((x, y) => text(x).slice(0, num(y)), a[0], a[1]);
      case 'CHAR': return String.fromCharCode(num(a[0]));
      case 'N': { const v = scalar(a[0]); return typeof v === 'number' ? v : v === true ? 1 : 0; }
      case 'SEARCH': { const p = text(a[1]).toUpperCase().indexOf(text(a[0]).toUpperCase()); if (p < 0) throw new FErr('#VALUE!'); return p + 1; }
      case 'ROW': return env.row;
      case 'ROWS': return (a[0].r2 || env.lastRow(a[0].sheet)) - a[0].r1 + 1;   // to its last line for an open end, as grid() reads it
      case 'NOW': return env.nowSerial !== undefined ? env.nowSerial : env.nowMs / 86400000 + 25569 + tzMin(env.tz) / 1440;
      case 'INDEX': return cellOf(a[0].sheet, a[0].r1 + num(a[1]) - 1, a[0].c1 + num(a[2]) - 1);
      case 'INDIRECT': { const t = text(a[0]), rc = /^R(\d+)C(\d+)$/.exec(t); return rc ? cellOf(env.sheet, +rc[1], +rc[2]) : fRange(t, env.sheet, 0); }
      case 'VLOOKUP': {
        const key = scalar(a[0]), rg = a[1];
        for (let r = rg.r1; r <= (rg.r2 || env.lastRow(rg.sheet)); r++) if (same(cellOf(rg.sheet, r, rg.c1), key) && key !== '') return cellOf(rg.sheet, r, rg.c1 + num(a[2]) - 1);
        throw new FErr('#N/A');
      }
      default: throw new Error('function not in the evaluator: ' + k.v);
    }
  }
  const v = expr(); if (i !== toks.length) throw new Error('formula not read to its end: ' + formula.slice(0, 80));
  return scalar(v);
}

module.exports = { FErr, fEval, fRange, TZ, tzMin };
