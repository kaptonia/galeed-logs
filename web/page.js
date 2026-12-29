(() => {
'use strict';
const $ = id => document.getElementById(id);
const el = (tag, cls, text) => { const e = document.createElement(tag); if (cls) e.className = cls; if (text != null) e.textContent = text; return e; };
const store = { get: k => { try { return localStorage.getItem(k); } catch { return null; } }, set: (k, v) => { try { localStorage.setItem(k, v); } catch {} } };

// ---------------------------------------------------------------- words

const T = {
  zh: {
    title: '日志索引', connect: '连接', scope: '收录范围', source: '源码', other: 'EN', otherLabel: 'Switch to English',
    chains: '各链状态', chain: '链', strata: '日志分布', since: '收录起点', till: '至今', head: '最新块', logs: '日志',
    record: '可用记录', queries: '日志查询', day24: '近 24 小时', check: '检查合约是否收录', checkBtn: '检查',
    own: '自行部署', mit: 'MIT 许可',
    loading: '正在读取状态', fine: n => `${'零一两三四五六七八九十'[n] || n}条链全部正常`, many: (n, stop) => `${n} 条链${stop ? '出现异常' : '落后'}`,
    gone: '无法连接日志索引', goneSub: '正在自动重试，页面显示的是最后一次读到的数据。',
    up: t => `已连续运行 ${t}`, troubles: '其余各链正常。',
    ok: '正常', filling: '正常 · 正在补录', late: t => `落后 ${t}`, halted: '已停止',
    figLogs: '已收日志', figQ: '近 24 小时查询', figMs: '通常处理时间', unitLogs: '条', unitQ: '次', under: n => `${n} 毫秒内`,
    from: '收录起点', block: n => `第 ${n} 块`, final: '已终局', checked: '已与其他节点核对至', last: '最近一条日志', addr: '连接地址', ups: '数据来源', none: '暂无',
    using: '使用中', ready: '可用', standby: '备用', resting: n => `限流 · ${n} 秒后恢复`, unread: '暂无响应',
    over: (a, b) => `${a} 至 ${b}`, nlogs: n => `${n} 条日志`,
    r24: '24 小时', r30: '30 天', now: '现在', today: '今天', ago24: '24 小时前', ago30: '30 天前', good: '正常', slow: '短暂落后', bad: '中断', blank: '无记录',
    avail: p => `可用 ${p}`, worst: t => `最多落后 ${t}`,
    noOut: d => `${d} 开始记录，至今无中断。`, down: '服务中断', behind: '更新中断', allChains: '所有链',
    qHeld: '由索引直接返回', qFwd: '转发至公共节点', qOut: '超出收录范围', qFail: '未成功', qMs: '半数查询的处理时间', qMs95: '95% 查询的处理时间', times: n => `${n} 次`, noQ: '暂无查询记录',
    copy: '复制', copyUrl: '复制地址', copied: '已复制', js: 'JavaScript', py: 'Python',
    fUse: '应用', fUseV: '在「设置 › 网络」的「日志索引节点」中填入以上地址。', fKey: '密钥', fKeyV: '无需密钥，网页可直接读取。', fKeyT: '需要访问令牌。',
    fM: '方法', fIn: '收录范围内', fInV: n => `一次请求可跨整条链，最多返回 ${n} 条日志。`, fOut: '收录范围外', fOutV: n => `转发至公共节点，一次最多 ${n} 个区块。`,
    token: '<访问令牌>', badAddr: '地址格式不正确。请输入以 0x 开头的 40 位十六进制地址。', yes: ms => `已收录 · ${ms} 毫秒`, no: '未收录', fail: '无法读取', checking: '正在检查',
    events: '事件', bridge: '跨链转移', extra: '自动收录', sinceBlock: n => `自第 ${n} 块`,
    cls: { 'eravon-instance': '每笔 Eravon 订单的合约', 'miknah-instance': '每份 Miknah 合同', 'chelek-company': '每家 Chelek 公司', 'chelek-wallet': '公司钱包', 'chelek-book': '公司的交易簿', company: '公司合约（上一代）' }, men: { 'eravon-instance': '转入 Eravon 订单合约的任何代币', 'miknah-instance': '转入和转出 Miknah 合同的任何代币' }, join: '、', stop: '。',
    names: { 'galeed-registry': '登记合约', 'succession-book': '继任簿', 'zikaron-registry': '登记合约', 'zikaron-registry-sepolia': '登记合约', 'zikaron-revocation': '撤销合约', 'zikaron-revocation-sepolia': '撤销合约', 'eravon-board': '公告板', 'eravon-panel': '名册', 'eravon-logic': '订单合约', 'eravon-logic-2': '订单合约（新一代）', 'eravon-verifier': '验证合约', 'eravon-logic-trial': '订单合约（试用）', 'eravon-reference-instance': '参考订单', 'miknah-logic': '标准合约', 'miknah-panel': '名册', 'chelek-copies': '多链登记' },
    others: '其他', chain1: '以太坊主网', chain10: 'OP 主网',
  },
  en: {
    title: 'Log index', connect: 'Connect', scope: 'Coverage', source: 'Source', other: '中文', otherLabel: '切换到中文',
    chains: 'Chains', chain: 'Chain', strata: 'Distribution of logs', since: 'First covered block', till: 'now', head: 'Newest block', logs: 'Logs',
    record: 'Uptime', queries: 'Log queries', day24: 'Last 24 hours', check: 'Check whether a contract is covered', checkBtn: 'Check',
    own: 'Run your own', mit: 'MIT licence',
    loading: 'Reading status', fine: n => `All ${n} chains are up to date`, many: (n, stop) => `${n} chains ${stop ? 'have problems' : 'are behind'}`,
    gone: 'The log index cannot be reached', goneSub: 'Retrying. The page shows the last data it read.',
    up: t => `Running for ${t}`, troubles: 'The other chains are up to date.',
    ok: 'Up to date', filling: 'Up to date · backfilling', late: t => `${t} behind`, halted: 'Stopped',
    figLogs: 'Logs stored', figQ: 'Queries in 24 hours', figMs: 'Typical processing time', unitLogs: '', unitQ: '', under: n => `under ${n} ms`,
    from: 'Covered from', block: n => `block ${n}`, final: 'Finalized', checked: 'Compared with another node to', last: 'Latest log', addr: 'Address', ups: 'Sources', none: 'None yet',
    using: 'In use', ready: 'Ready', standby: 'Standby', resting: n => `Rate limited · back in ${n} s`, unread: 'No response',
    over: (a, b) => `${a} to ${b}`, nlogs: n => `${n} logs`,
    r24: '24 hours', r30: '30 days', now: 'Now', today: 'Today', ago24: '24 hours ago', ago30: '30 days ago', good: 'Normal', slow: 'Briefly behind', bad: 'Interrupted', blank: 'No record',
    avail: p => `${p} available`, worst: t => `at most ${t} behind`,
    noOut: d => `Recorded since ${d}, with no interruption.`, down: 'Service down', behind: 'Updates interrupted', allChains: 'All chains',
    qHeld: 'Answered from the index', qFwd: 'Forwarded to public nodes', qOut: 'Outside the coverage', qFail: 'Unsuccessful', qMs: 'Processing time, half of queries', qMs95: 'Processing time, 95% of queries', times: n => `${n}`, noQ: 'No queries recorded yet',
    copy: 'Copy', copyUrl: 'Copy address', copied: 'Copied', js: 'JavaScript', py: 'Python',
    fUse: 'In the apps', fUseV: 'Enter the address above under Settings › Network, as a log index node.', fKey: 'Key', fKeyV: 'None needed. Web pages can read it directly.', fKeyT: 'An access token is required.',
    fM: 'Methods', fIn: 'Covered logs', fInV: n => `One request may span the whole chain and returns up to ${n} logs.`, fOut: 'Other logs', fOutV: n => `Forwarded to public nodes, up to ${n} blocks per request.`,
    token: '<access token>', badAddr: 'This is not a valid address. Please enter 0x followed by 40 hexadecimal digits.', yes: ms => `Covered · ${ms} ms`, no: 'Not covered', fail: 'Cannot be read', checking: 'Checking',
    events: 'Events', bridge: 'Bridge transfers', extra: 'Added automatically', sinceBlock: n => `from block ${n}`,
    cls: { 'eravon-instance': 'The contract of every Eravon order', 'miknah-instance': 'every Miknah agreement', 'chelek-company': 'every Chelek company', 'chelek-wallet': 'company wallets', 'chelek-book': 'company trade books', company: 'company contracts (first generation)' }, men: { 'eravon-instance': 'any token sent to an Eravon order contract', 'miknah-instance': 'any token sent to or from a Miknah agreement' }, join: '; ', stop: '.',
    names: { 'galeed-registry': 'Registry', 'succession-book': 'Succession book', 'zikaron-registry': 'Registry', 'zikaron-registry-sepolia': 'Registry', 'zikaron-revocation': 'Revocations', 'zikaron-revocation-sepolia': 'Revocations', 'eravon-board': 'Board', 'eravon-panel': 'Panel book', 'eravon-logic': 'Order contract', 'eravon-logic-2': 'Order contract (new generation)', 'eravon-verifier': 'Verifier', 'eravon-logic-trial': 'Order contract (trial)', 'eravon-reference-instance': 'Reference order', 'miknah-logic': 'Standard contract', 'miknah-panel': 'Panel book', 'chelek-copies': 'Copies on other chains' },
    others: 'Others', chain1: 'Ethereum', chain10: 'OP Mainnet',
  },
};
const asked = new URLSearchParams(location.search).get('lang');
if (T[asked]) store.set('lang', asked);
let lang = (T[asked] && asked) || store.get('lang') || (/^zh/i.test(navigator.language) ? 'zh' : 'en');
if (!T[lang]) lang = 'en';
let t = T[lang];

const ORDER = [1, 10, 8453, 42161, 11155111, 11155420, 84532];
const NAMES = { 8453: 'Base', 42161: 'Arbitrum One', 11155111: 'Sepolia', 11155420: 'OP Sepolia', 84532: 'Base Sepolia' };
const chainName = id => t['chain' + id] || NAMES[id] || String(id);
const nf = n => Number(n).toLocaleString('en-US');
const loc = () => (lang === 'zh' ? 'zh-CN' : 'en-GB');
const when = (s, o) => new Intl.DateTimeFormat(loc(), o).format(new Date(s * 1000));
const HM = { hour: '2-digit', minute: '2-digit', hour12: false };
const MD = { month: 'short', day: 'numeric' };
const span = s => {
  s = Math.max(0, Math.round(s));
  const [n, u] = s < 90 ? [s, 0] : s < 5400 ? [Math.round(s / 60), 1] : s < 172800 ? [Math.round(s / 3600), 2] : [Math.floor(s / 86400), 3];
  return lang === 'zh' ? `${n} ${['秒', '分钟', '小时', '天'][u]}` : `${n} ${['second', 'minute', 'hour', 'day'][u]}${n === 1 ? '' : 's'}`;
};
const ago = s => (lang === 'zh' ? `${span(s)}前` : `${span(s)} ago`);
const short = a => a.slice(0, 6) + '…' + a.slice(-4);

// ---------------------------------------------------------------- state

let health = null, status = null, gone = false, open = new Set(), range = 'day', chosen = null, tab = 'curl', sig = null, grown = false;
const rows = new Map();
const chains = () => (health ? health.chains : []).slice().sort((a, b) => rank(a.chain) - rank(b.chain));
const rank = id => { const i = ORDER.indexOf(id); return i < 0 ? 99 : i; };
const facts = id => status && status.chains.find(c => c.chain === id);
const lagLimit = () => (status ? status.lag : 60);
const level = c => (c.halted || c.behind_seconds > lagLimit() ? 'bad' : c.behind_seconds > 0 ? 'warn' : 'ok');
const says = c => (c.halted ? t.halted : c.behind_seconds > 0 ? t.late(span(c.behind_seconds)) : c.backfilling > 0 ? t.filling : t.ok);
const url = id => {
  const f = facts(id);
  return location.origin + (status && !status.open ? '/' + t.token : '') + '/' + ((f && f.name) || id);
};

// ---------------------------------------------------------------- small parts

const tip = $('tip');
function showTip(at, head, rest) {
  tip.replaceChildren(el('b', '', head), document.createTextNode(rest || ''));
  tip.hidden = false;
  const r = at.getBoundingClientRect(), w = tip.offsetWidth, h = tip.offsetHeight;
  tip.style.left = Math.max(8, Math.min(innerWidth - w - 8, r.left + r.width / 2 - w / 2)) + 'px';
  tip.style.top = (r.top - h - 10 < 8 ? r.bottom + 10 : r.top - h - 10) + 'px';
}
const hideTip = () => { tip.hidden = true; };
addEventListener('scroll', hideTip, { passive: true });

/** One pointer handler for a strip of marks: the nearest mark under the pointer speaks. */
function speak(box, marks, words) {
  let hot = null;
  const drop = () => { if (hot) hot.classList.remove('hot'); hot = null; hideTip(); };
  box.onpointermove = box.onpointerdown = e => {
    const r = marks[0].getBoundingClientRect(), z = marks[marks.length - 1].getBoundingClientRect();
    const i = Math.max(0, Math.min(marks.length - 1, Math.floor((e.clientX - r.left) / (z.right - r.left) * marks.length)));
    if (hot !== marks[i]) { drop(); hot = marks[i]; hot.classList.add('hot'); }
    const [a, b] = words(i);
    showTip(hot, a, b);
  };
  box.onpointerleave = drop;
}

function seg(box, items, now, pick) {
  box.replaceChildren(...items.map(([k, label]) => {
    const b = el('button', '', label);
    b.type = 'button';
    b.setAttribute('aria-pressed', String(k === now));
    b.onclick = () => pick(k);
    return b;
  }));
}

async function copy(button, text, label) {
  try { await navigator.clipboard.writeText(text); } catch {
    const a = el('textarea'); a.value = text; document.body.append(a); a.select(); document.execCommand('copy'); a.remove();
  }
  button.textContent = t.copied;
  setTimeout(() => { button.textContent = label(); }, 1600);
}

const kv = pairs => {
  const d = el('dl', 'kv');
  for (const [k, v] of pairs) d.append(el('dt', '', k), el('dd', '', v));
  return d;
};

// ---------------------------------------------------------------- head

function drawHead() {
  const cs = chains(), wrong = cs.filter(c => level(c) !== 'ok');
  const lamp = $('lamp'), say = $('state'), sub = $('state-sub');
  let cls = '', a = t.loading, b = '';
  if (gone) [cls, a, b] = ['bad', t.gone, health ? t.goneSub : ''];
  else if (health) {
    if (!wrong.length) [cls, a, b] = ['ok', t.fine(cs.length), t.up(span(health.uptime_seconds))];
    else {
      cls = wrong.some(c => level(c) === 'bad') ? 'bad' : 'warn';
      a = wrong.length === 1 ? `${chainName(wrong[0].chain)} ${lang === 'en' && !wrong[0].halted ? 'is ' : ''}${wrong[0].halted && lang === 'en' ? 'has stopped' : says(wrong[0])}` : t.many(wrong.length, wrong.some(c => c.halted));
      b = wrong.length < cs.length ? t.troubles : '';
    }
  }
  lamp.className = 'lamp ' + cls;
  if (say.textContent !== a) say.textContent = a;
  sub.textContent = b;
  document.body.classList.toggle('stale', gone);
  const figs = $('figs');
  if (!status) return figs.replaceChildren();
  const q = status.queries.hours.reduce((s, h) => s + (h ? h[0] + h[1] + h[2] + h[3] : 0), 0);
  const list = [[t.figLogs, nf(status.chains.reduce((s, c) => s + c.logs, 0)), t.unitLogs]];
  if (q) list.push([t.figQ, nf(q), t.unitQ]);
  if (status.queries.ms.half) list.push([t.figMs, t.under(status.queries.ms.half), '']);
  figs.replaceChildren(...list.map(([k, v, u]) => {
    const d = el('div'), n = el('dd', '', v);
    if (u) n.append(el('small', '', u));
    d.append(el('dt', '', k), n);
    return d;
  }));
}

// ---------------------------------------------------------------- chains

function buildChains() {
  const box = $('chains');
  rows.clear();
  box.replaceChildren(...chains().map(c => {
    const item = el('div', 'item'), b = el('button', 'row'), id = 'more-' + c.chain;
    b.type = 'button';
    b.setAttribute('aria-controls', id);
    const who = el('span'), st = el('span', 'st'), core = el('span', 'core'), head = el('span', 'n'), logs = el('span', 'n q');
    core.setAttribute('aria-hidden', 'true');
    who.append(el('b', '', chainName(c.chain)), st);
    b.append(who, core, head, logs);
    b.insertAdjacentHTML('beforeend', '<svg class="chev" viewBox="0 0 12 12" aria-hidden="true"><path d="M2.5 4.5L6 8l3.5-3.5"/></svg>');
    const more = el('div', 'more');
    more.id = id;
    b.onclick = () => { open.has(c.chain) ? open.delete(c.chain) : open.add(c.chain); drawChain(c.chain); };
    item.append(b, more);
    rows.set(c.chain, { b, st, core, head, logs, more, at: null });
    return item;
  }));
  for (const c of chains()) { drawCore(c.chain); drawChain(c.chain); }
}

function drawCore(id) {
  const r = rows.get(id), f = facts(id);
  if (!r || !f) return;
  // Heights are to scale up to a cap a few crowded columns may pass; the tip gives each count.
  const some = f.slices.filter(Boolean).sort((a, b) => a - b), top = Math.min(some[some.length - 1], some[Math.floor(some.length * .95)] * 1.25) || 1;
  const marks = f.slices.map((n, i) => {
    const m = el('i', n ? '' : 'z');
    m.style.setProperty('--i', i);
    m.style.height = n ? Math.max(5, Math.min(1, n / top) * 100) + '%' : '100%';
    return m;
  });
  r.core.replaceChildren(...marks);
  if (marks.length) speak(r.core, marks, i => {
    const a = f.first_log + i * f.slice, o = f.slice < 86400 ? { ...MD, ...HM } : MD;
    return [t.nlogs(nf(f.slices[i])), t.over(when(a, o), when(Math.min(a + f.slice, status.at), o))];
  });
  r.logs.textContent = nf(f.logs);
}

const still = matchMedia('(prefers-reduced-motion: reduce)');
/** New blocks slide into the newest column one by one, spread over the round they came in, so
 *  each chain keeps its own pace; the number counts along with them. */
function arrive(r, was, head) {
  const many = Math.min(head - was, 6);
  r.turn = (r.turn || 0) + 1;
  const turn = r.turn;
  for (let i = 0; i < many; i++) setTimeout(() => {
    if (turn === r.turn) r.head.textContent = nf(was + Math.round((head - was) * (i + 1) / many));
    const to = [...r.core.querySelectorAll('i:not(.z)')].pop();
    if (!to) return;
    const b = el('span', 'blk'), way = to.getBoundingClientRect().right - r.core.getBoundingClientRect().right;
    r.core.append(b);
    b.animate([
      { transform: 'translateX(0) scaleY(.35)', opacity: 0 },
      { transform: `translateX(${way * .25}px) scaleY(1)`, opacity: .85, offset: .4 },
      { transform: `translateX(${way}px) scaleY(1)`, opacity: .85, offset: .92 },
      { transform: `translateX(${way}px) scaleY(1)`, opacity: 0 },
    ], { duration: 900, easing: 'cubic-bezier(.45,.05,.3,1)' }).onfinish = () => {
      b.remove();
      const css = getComputedStyle(document.documentElement);
      to.animate([{ backgroundColor: css.getPropertyValue('--core-deep') }, { backgroundColor: css.getPropertyValue('--core') }], { duration: 800, easing: 'ease-out' });
    };
  }, i * 1800 / many);
}

function drawChain(id) {
  const r = rows.get(id), c = chains().find(x => x.chain === id), f = facts(id);
  if (!r || !c) return;
  r.st.className = 'st ' + level(c);
  r.st.textContent = says(c);
  if (c.head !== r.at) {
    const was = r.at;
    r.at = c.head;
    if (was !== null && c.head > was && !gone && !document.hidden && !still.matches) arrive(r, was, c.head);
    else r.head.textContent = nf(c.head);
  }
  const on = open.has(id);
  r.b.setAttribute('aria-expanded', String(on));
  r.more.hidden = !on;
  if (!on) return;
  const now = Date.now() / 1000, left = el('div'), right = el('div');
  const pairs = [[t.from, f ? t.block(nf(f.start)) + (f.first_log ? ' · ' + when(f.first_log, { year: 'numeric', month: 'short' }) : '') : ''],
    [t.final, t.block(nf(c.finalized))], [t.checked, c.checked ? t.block(nf(c.checked)) : t.none],
    [t.last, f && f.last_log ? ago(now - f.last_log) : t.none], [t.addr, url(id)]];
  left.append(kv(pairs));
  right.append(el('h3', '', t.ups));
  const seen = new Set(), ul = el('ul', 'ups');
  for (const u of c.upstreams) {
    const name = u.host.replace(/ #\d+$/, '');
    if (u.standby && seen.has(name)) continue;
    seen.add(name);
    const li = el('li');
    const [cls, word] = u.host === c.upstream ? ['ok', t.using] : u.resting_seconds != null ? ['warn', t.resting(Math.max(1, u.resting_seconds))] : u.standby ? ['', t.standby] : u.head == null ? ['', t.unread] : ['ok', t.ready];
    li.append(el('span', 'dot ' + cls), el('span', '', name), el('span', '', word));
    ul.append(li);
  }
  right.append(ul);
  r.more.replaceChildren(left, right);
}

// ---------------------------------------------------------------- record

function drawRecord() {
  const step = range === 'day' ? 900 : 86400, count = range === 'day' ? 96 : 30;
  const from = range === 'day' ? Math.floor(status.at / 900) * 900 - 95 * 900 : Math.floor(status.at / 86400) * 86400 - 29 * 86400;
  seg($('range'), [['day', t.r24], ['days', t.r30]], range, k => { range = k; drawRecord(); });
  const out = status.chains.slice().sort((a, b) => rank(a.chain) - rank(b.chain)).map(c => {
    const row = el('div', 'rec'), box = el('span', 'cells'), data = c[range];
    const look = v => (!v ? '' : v[0] < 995 ? 'bad' : v[1] > 0 ? 'warn' : 'ok');
    const marks = data.map(v => el('i', look(v)));
    box.append(...marks);
    const had = data.filter(Boolean), share = had.length ? had.reduce((s, v) => s + v[0], 0) / had.length / 10 : null;
    const pct = p => (p >= 99.995 ? '100%' : (Math.floor(p * 100) / 100).toFixed(2) + '%');
    speak(box, marks, i => {
      const a = from + i * step, v = data[i];
      const at = range === 'day' ? `${when(a, HM)}–${when(a + step, HM)}` : when(a, { ...MD, timeZone: 'UTC' });
      return [v ? t.avail(pct(v[0] / 10)) : t.blank, at + (v && v[1] ? '\n' + t.worst(span(v[1])) : '')];
    });
    row.append(el('span', '', chainName(c.chain)), box, el('span', '', share == null ? '–' : pct(share)));
    return row;
  });
  const axis = el('div', 'axis');
  axis.append(el('span', '', range === 'day' ? t.ago24 : t.ago30), el('span', '', range === 'day' ? t.now : t.today));
  const key = el('div', 'key');
  for (const [c, w] of [['ok', t.good], ['warn', t.slow], ['bad', t.bad], ['', t.blank]]) { const s = el('span'); s.append(el('i', c), document.createTextNode(w)); key.append(s); }
  $('record').replaceChildren(...out, axis, key);

  // The same stretch on several chains is one outage.
  const groups = new Map();
  for (const o of status.outages) { const k = [o.from, o.to, o.down].join(); groups.has(k) ? groups.get(k).ids.push(o.chain) : groups.set(k, { ...o, ids: [o.chain] }); }
  const ul = el('ul', 'out');
  if (!groups.size) ul.append(el('li', '', status.record_from ? t.noOut(when(status.record_from, { ...MD, ...HM })) : t.blank));
  for (const o of [...groups.values()].slice(0, 6)) {
    const li = el('li'), who = o.ids.length === status.chains.length ? t.allChains : o.ids.sort((a, b) => rank(a) - rank(b)).map(chainName).join(lang === 'zh' ? '、' : ', ');
    li.append(el('time', '', `${when(o.from, { ...MD, ...HM })} – ${when(o.to, HM)}`), el('b', '', o.down ? t.down : t.behind), el('span', '', who));
    ul.append(li);
  }
  $('outages').replaceChildren(ul);
}

function drawQueries() {
  const q = status.queries, box = $('queries');
  const sum = i => q.hours.reduce((s, h) => s + (h ? h[i] : 0), 0), all = sum(0) + sum(1) + sum(2) + sum(3);
  if (!all) return box.replaceChildren(el('p', 'note', t.noQ));
  const totals = q.hours.map(h => (h ? h[0] + h[1] + h[2] + h[3] : 0)), raw = Math.max(...totals);
  const unit = 10 ** Math.floor(Math.log10(raw)), top = [1, 2, 3, 4, 5, 6, 8, 10].map(m => m * unit).find(v => v >= raw);
  const plot = el('div', 'plot'), max = el('span', 'max', t.times(nf(top))), bars = el('div', 'bars');
  const marks = totals.map(n => { const m = el('i'); m.style.height = n ? Math.max(1.5, n / top * 100) + '%' : '0'; return m; });
  bars.append(...marks.map(m => { const s = el('span'); s.append(m); return s; }));
  plot.append(max, bars);
  speak(bars, marks, i => {
    const a = q.from + i * 3600, h = q.hours[i] || [0, 0, 0, 0];
    return [t.times(nf(totals[i])), `${when(a, HM)}–${when(a + 3600, HM)}\n${t.qHeld} ${nf(h[0])}\n${t.qFwd} ${nf(h[1])}` + (h[2] ? `\n${t.qOut} ${nf(h[2])}` : '') + (h[3] ? `\n${t.qFail} ${nf(h[3])}` : '')];
  });
  const ends = el('div', 'ends');
  ends.append(el('span', '', t.ago24), el('span', '', t.now));
  const part = n => `${nf(n)} · ${(n / all * 100).toFixed(n && n < all / 100 ? 2 : 1).replace(/\.0$/, '')}%`;
  const list = [[t.qHeld, part(sum(0))], [t.qFwd, part(sum(1))], [t.qOut, part(sum(2))], [t.qFail, part(sum(3))]];
  if (q.ms.half) list.push([t.qMs, t.under(q.ms.half)], [t.qMs95, t.under(q.ms.most)]);
  box.replaceChildren(plot, ends, kv(list));
}

// ---------------------------------------------------------------- connect

function snippet(id) {
  const f = facts(id), k = f && (f.contracts.find(c => c.name === 'galeed-registry') || f.contracts[0]);
  const u = url(id), a = k ? k.address : '0x…', from = '0x' + (k ? k.from : 0).toString(16);
  const ask = `{"jsonrpc":"2.0","id":1,"method":"eth_getLogs","params":[{\n    "address":"${a}",\n    "fromBlock":"${from}","toBlock":"latest"}]}`;
  return {
    curl: `curl ${u} \\\n  -H 'content-type: application/json' \\\n  -d '${ask}'`,
    js: `const reply = await fetch('${u}', {\n  method: 'POST',\n  headers: { 'content-type': 'application/json' },\n  body: JSON.stringify({\n    jsonrpc: '2.0', id: 1, method: 'eth_getLogs',\n    params: [{ address: '${a}',\n               fromBlock: '${from}', toBlock: 'latest' }],\n  }),\n});\nconst { result } = await reply.json();`,
  }[tab];
}

function drawConnect() {
  const ids = status.chains.map(c => c.chain).sort((a, b) => rank(a) - rank(b));
  if (!ids.includes(chosen)) chosen = ids[0];
  for (const box of ['pick', 'pick2']) seg($(box), ids.map(id => [id, chainName(id)]), chosen, id => { chosen = id; drawConnect(); drawScope(); });
  $('url').textContent = url(chosen);
  $('copy-url').textContent = t.copyUrl;
  $('copy-url').onclick = () => copy($('copy-url'), url(chosen), () => t.copyUrl);
  seg($('tabs'), [['curl', 'curl'], ['js', t.js]], tab, k => { tab = k; drawConnect(); });
  $('snippet').textContent = snippet(chosen);
  $('copy-code').textContent = t.copy;
  $('copy-code').onclick = () => copy($('copy-code'), snippet(chosen), () => t.copy);
  const list = [[t.fUse, t.fUseV], [t.fKey, status.open ? t.fKeyV : t.fKeyT], [t.fIn, t.fInV(nf(status.rows))], [t.fOut, t.fOutV(nf(status.forward_blocks))], [t.fM, 'eth_getLogs, eth_blockNumber, eth_chainId']];
  $('facts').replaceChildren(...list.map(([k, v]) => { const d = el('div'); d.append(el('dt', '', k), el('dd', '', v)); return d; }));
}

// ---------------------------------------------------------------- check an address

async function askHeld(id, address) {
  const f = facts(id), t0 = performance.now();
  // A fourth topic no event carries keeps the answer empty: only whether it is held matters.
  const params = [{ address, fromBlock: '0x0', toBlock: 'latest', topics: [null, null, null, '0x' + 'ff'.repeat(32)] }];
  const r = await fetch('/' + ((f && f.name) || id), { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify({ jsonrpc: '2.0', id: 1, method: 'eth_getLogs', params }) });
  const v = await r.json(), ms = Math.max(1, Math.round(performance.now() - t0));
  if (Array.isArray(v.result)) return ['ok', t.yes(ms)];
  return v.error && v.error.data && v.error.data.addresses ? ['', t.no] : ['warn', t.fail];
}

$('check').onsubmit = async e => {
  e.preventDefault();
  const a = $('addr').value.trim(), box = $('found'), go = $('check').querySelector('button');
  if (!status) return;
  if (!/^0x[0-9a-fA-F]{40}$/.test(a)) return box.replaceChildren(el('p', 'err', t.badAddr));
  go.disabled = true;
  const ul = el('ul', 'res');
  box.replaceChildren(ul);
  await Promise.all(status.chains.map(c => c.chain).sort((x, y) => rank(x) - rank(y)).map(async id => {
    const li = el('li'), dot = el('span', 'dot'), word = el('span', '', t.checking);
    li.append(dot, el('span', '', chainName(id)), word);
    ul.append(li);
    let got;
    try { got = await askHeld(id, a.toLowerCase()); } catch { got = ['warn', t.fail]; }
    dot.className = 'dot ' + got[0];
    word.textContent = got[1];
  }));
  go.disabled = false;
};

// ---------------------------------------------------------------- coverage

const BRIDGE = /^(ETHDepositInitiated|ERC20DepositInitiated|DepositForBurn|MessagePassed|WithdrawalInitiated)\(/;
function drawScope() {
  const f = facts(chosen);
  if (!f) return;
  const fams = [['Galeed', /^(galeed-|succession-)/], ['Eravon', /^eravon-/], ['Zikaron', /^zikaron-/], ['Miknah', /^miknah-/], ['Chelek', /^chelek-/]];
  const used = new Set(), out = [];
  const fam = (title, body) => { const d = el('div', 'fam'); d.append(el('h3', '', title), body); return d; };
  const list = ks => {
    const ul = el('ul');
    for (const k of ks) {
      const li = el('li'), b = el('button', '', k.address);
      b.type = 'button';
      b.title = t.copy;
      b.onclick = () => copy(b, k.address, () => k.address);
      li.append(el('span', '', t.names[k.name] || k.name), b, el('span', 'note num', t.sinceBlock(nf(k.from))));
      ul.append(li);
    }
    return ul;
  };
  for (const [title, re] of fams) {
    const ks = f.contracts.filter(k => re.test(k.name));
    ks.forEach(k => used.add(k));
    if (ks.length) out.push(fam(title, list(ks)));
  }
  const rest = f.contracts.filter(k => !used.has(k));
  if (rest.length) out.push(fam(t.others, list(rest)));
  $('contracts').replaceChildren(...out);

  const name = s => s.split('(')[0];
  const chips = es => {
    const ul = el('ul', 'sigs');
    for (const s of new Set(es.map(name))) {
      const li = el('li'), b = el('button', '', s);
      b.type = 'button';
      b.setAttribute('aria-pressed', String(sig === s));
      b.onclick = () => { sig = sig === s ? null : s; drawScope(); };
      li.append(b);
      ul.append(li);
    }
    return ul;
  };
  const ev = [], own = f.events.filter(s => !BRIDGE.test(s)), br = f.events.filter(s => BRIDGE.test(s));
  const withFull = es => { const d = el('div'); d.append(chips(es)); for (const s of es.filter(s => name(s) === sig)) d.append(el('p', 'full', s)); return d; };
  if (own.length) ev.push(fam(t.events, withFull(own)));
  if (br.length) ev.push(fam(t.bridge, withFull(br)));
  const auto = f.classes.map(c => t.cls[c] || c);
  for (const c of new Set(f.mentions.map(m => m.class))) if (t.men[c]) auto.push(t.men[c]);
  if (auto.length) ev.push(fam(t.extra, el('p', '', auto.join(t.join) + t.stop)));
  $('events').replaceChildren(...ev);
}

// ---------------------------------------------------------------- rounds

function drawStatus() {
  for (const c of status.chains) drawCore(c.chain);
  if (!grown) { grown = true; document.body.classList.add('rise'); setTimeout(() => document.body.classList.remove('rise'), 1500); }
  drawRecord(); drawQueries(); drawConnect(); drawScope();
  $('ver').textContent = 'galeed-logs ' + status.version;
}

function words() {
  t = T[lang];
  document.documentElement.lang = lang === 'zh' ? 'zh-CN' : 'en';
  document.title = `${t.title} · Galeed`;
  for (const a of document.querySelectorAll('a[data-home]')) a.href = 'https://galeed.xyz/' + (lang === 'zh' ? '' : 'en/');
  for (const e of document.querySelectorAll('[data-t]')) e.textContent = t[e.dataset.t];
  $('lang').textContent = t.other;
  $('lang').setAttribute('aria-label', t.otherLabel);
  $('addr').setAttribute('aria-label', t.check);
  $('found').replaceChildren();
  drawHead();
  if (health) buildChains();
  if (status) drawStatus();
}
$('lang').onclick = () => {
  lang = lang === 'zh' ? 'en' : 'zh';
  store.set('lang', lang);
  // The address keeps the language shown, for a reload or a shared link.
  const here = new URL(location.href);
  here.searchParams.set('lang', lang);
  history.replaceState(null, '', here);
  words();
};

const get = async (path, ms) => {
  const r = await fetch(path, { signal: AbortSignal.timeout(ms) });
  const v = await r.json();
  if (!v.chains) throw new Error('no data');
  return v;
};

let misses = 0;
async function beat() {
  if (!document.hidden) {
    try {
      const v = await get('health', 6000), first = !health || v.chains.length !== health.chains.length;
      health = v; misses = 0; gone = false;
      first ? buildChains() : v.chains.forEach(c => drawChain(c.chain));
    } catch { if (++misses >= 2) gone = true; }
    drawHead();
  }
  setTimeout(beat, gone ? 5000 : 2000);
}
let statusAt = 0;
async function slow() {
  if (!document.hidden && Date.now() - statusAt > 55e3) {
    try { status = await get('status', 10000); statusAt = Date.now(); drawStatus(); drawHead(); if (health) health.chains.forEach(c => drawChain(c.chain)); } catch {}
  }
  setTimeout(slow, status ? 5000 : 2000);
}
words();
beat();
slow();
})();
