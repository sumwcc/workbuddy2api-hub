/* CodeArts 账号表与启停/删除/签到操作。
 *
 * Run with Node: node tests/_test_codearts_accounts.js
 */
'use strict';
const assert = require('assert');
const {dashboardHtml, dashboardScript} = require('./_dashboard_source.js');
const dom = require('./_dom_stub.js');

const html = dashboardHtml();
const script = dashboardScript();

assert.ok(html.includes('id="codeartsAccounts"'), '缺少 CodeArts 账号表');
assert.ok(/renderCodeartsAccounts/.test(script), '缺少账号表渲染函数');
assert.ok(/codeartsSlotSelectHtml/.test(script), '缺少 CodeArts 出口选择器');
assert.ok(script.includes('/codearts/accounts/proxy'), '缺少出口绑定端点');
assert.ok(script.includes("codeartsAccountAction(\\'delete\\'"),
          '缺少删除操作入口');
assert.ok(/confirm\("删除 CodeArts 账号/.test(script), '删除应有二次确认');

let POSTS = [];
dom.installDom({
  confirm: () => true,
  fetch: (url, opts) => {
    const body = opts && opts.body ? JSON.parse(String(opts.body)) : {};
    if (opts && opts.method === 'POST') POSTS.push({url: String(url), body});
    const payload = {ok: true, message: '已删除 u1', online: true,
                     stats: {total: 2, healthy: 1}, accounts: [], models: []};
    return Promise.resolve({
      status: 200, ok: true,
      json: () => Promise.resolve(payload),
      text: () => Promise.resolve(JSON.stringify(payload)),
    });
  },
});

const realLog = console.log;
console.log = () => {};
let api;
try {
  api = new Function(script + `
    window.updateUI = function(){};
    return {renderCodeartsAccounts: renderCodeartsAccounts,
            renderCodeartsCards: renderCodeartsCards,
            loadCodeartsOverview: loadCodeartsOverview,
            codeartsAccountAction: codeartsAccountAction,
            codeartsCheckinAll: codeartsCheckinAll,
            codeartsSetProxy: codeartsSetProxy,
            refreshCodeartsCredits: refreshCodeartsCredits,
            clearCodeartsFilters: clearCodeartsFilters,
            setUsage: function(v){ USAGE_BY_ACCOUNT = v; },
            getUsage: function(){ return USAGE_BY_ACCOUNT; },
            CODEARTS_FILTERS: CODEARTS_FILTERS,
            WB_I18N: window.WB_I18N,
            setSlots: function(v){ PROXY_SLOTS = v; }};
  `)();
} catch (e) {
  console.log = realLog;
  console.error('脚本求值失败:', e.message);
  process.exit(1);
}
console.log = realLog;

const box = document.getElementById('codeartsAccounts');
api.setSlots([{id: 'slot-1', name: '美国 住宅', url: 'http://p:1',
               enabled: true}]);
api.renderCodeartsAccounts({
  stats: {total: 2, healthy: 1},
  accounts: [
    {uid: 'u1', nickname: '账号一', disabled: false, cooling: false,
     proxy_slot: 'slot-1', note: '备注一', tasks_enabled: true,
     token_remaining: '1h0m0s', expires_at: '2026-10-31T12:00:00+08:00',
     active_concurrent: 0, max_concurrent: 5, checkin: {ok: true}},
    {uid: 'u2', nickname: '账号二', disabled: true, cooling: false,
     reason: 'manual', token_remaining: '2h0m0s', expires_at: '',
     active_concurrent: 0, max_concurrent: 5, checkin: null},
  ],
});
assert.ok(box.innerHTML.includes('账号一'), '应渲染昵称');
assert.ok(box.innerHTML.includes('账号二'), '应渲染第二个账号');
assert.ok(box.innerHTML.includes('已停用'), '停用账号应显示状态');
assert.ok(box.innerHTML.includes('已签到'), '签到状态应显示');
assert.ok(box.innerHTML.includes("codeartsAccountAction('enable','u2')"),
  '停用账号应显示启用按钮');
assert.ok(box.innerHTML.includes("codeartsAccountAction('disable','u1')"),
  '正常账号应显示停用按钮');
assert.ok(box.innerHTML.includes("codeartsRelogin('u1')"),
  '应显示重新登录按钮');
assert.ok(box.innerHTML.includes("codeartsAccountAction('test','u1')"),
  '应显示单账号测试按钮');
assert.ok(box.innerHTML.includes("codeartsAccountAction('tasks','u1',false)"),
  '应显示任务开关按钮');
assert.ok(box.innerHTML.includes("codeartsEditNote('u1')"),
  '应显示备注按钮');
assert.ok(box.innerHTML.includes("codeartsAccountAction('delete','u1')"),
  '应显示删除按钮');
assert.ok(box.innerHTML.includes('备注一'), '账号表应显示备注');
assert.ok(box.innerHTML.includes('codeartsSetProxy'), '应显示出口选择器');
assert.ok(box.innerHTML.includes('slot-1'), '出口选择器应包含已绑定槽位');
assert.ok(box.innerHTML.includes('美国 住宅'), '出口选择器应显示槽位名称');

// UID 来自服务端/上游，不能直接拼进 inline onclick 的 JS 字符串。HTML 转义
// 不处理单引号，所以这里必须用只允许安全字符的 id 形态。
api.renderCodeartsAccounts({
  stats: {total: 1, healthy: 1},
  accounts: [{uid: "x' onmouseover='alert(1)", nickname: 'evil',
              disabled: false, cooling: false, proxy_slot: '',
              token_remaining: '1h0m0s', expires_at: '',
              active_concurrent: 0, max_concurrent: 5, checkin: null}],
});
const evilHtml = box.innerHTML;
assert.ok(!/onclick="[^"]*x' onmouseover/.test(evilHtml),
  'UID 中的单引号不能进入 inline onclick 的 JS 字符串');
assert.ok(evilHtml.includes("codeartsAccountAction('delete','xonmouseoveralert1')"),
  'UID 应按安全字符集收敛后再拼进处理器');

(async () => {
  await api.codeartsAccountAction('delete', 'u1');
  const hit = POSTS.find(p => p.url.indexOf('/codearts/accounts/delete') >= 0);
  assert.ok(hit, '删除应 POST /codearts/accounts/delete');
  assert.equal(hit.body.uid, 'u1', '删除应带上 uid');

  POSTS = [];
  await api.codeartsSetProxy('u1', 'slot-1', null);
  const bind = POSTS.find(p => p.url.indexOf('/codearts/accounts/proxy') >= 0);
  assert.ok(bind, '出口绑定应 POST /codearts/accounts/proxy');
  assert.equal(bind.body.uid, 'u1', '出口绑定应带上 uid');
  assert.equal(bind.body.slot_id, 'slot-1', '出口绑定应带上 slot_id');

  POSTS = [];
  await api.codeartsAccountAction('tasks', 'u1', false);
  const tasks = POSTS.find(p => p.url.indexOf('/codearts/accounts/tasks') >= 0);
  assert.ok(tasks, '任务开关应 POST /codearts/accounts/tasks');
  assert.equal(tasks.body.enabled, false, '任务开关应带上 enabled');

  POSTS = [];
  await api.codeartsAccountAction('note', 'u1', 'hello');
  const note = POSTS.find(p => p.url.indexOf('/codearts/accounts/note') >= 0);
  assert.ok(note, '备注应 POST /codearts/accounts/note');
  assert.equal(note.body.note, 'hello', '备注应带上 note');

  POSTS = [];
  await api.codeartsAccountAction('test', 'u1');
  const tested = POSTS.find(p => p.url.indexOf('/codearts/accounts/test') >= 0);
  assert.ok(tested, '测试应 POST /codearts/accounts/test');
  assert.equal(tested.body.uid, 'u1', '测试应带上 uid');

  POSTS = [];
  await api.refreshCodeartsCredits(null);
  const credits = POSTS.find(p => p.url.indexOf('/codearts/credits/refresh') >= 0);
  assert.ok(credits, '刷新积分应 POST /codearts/credits/refresh');

  POSTS = [];
  await api.codeartsCheckinAll();
  const checkin = POSTS.find(p => p.url.indexOf('/codearts/accounts/checkin') >= 0);
  assert.ok(checkin, '全员签到应 POST /codearts/accounts/checkin');
  assert.deepEqual(checkin.body, {}, '全员签到不应带 uid');

  // 对齐 WorkBuddy：冷却倒计时+恢复时刻、历史过期限流区分、单模型冷却行、流量三列与筛选
  const nowSec = Math.floor(Date.now() / 1000);
  api.setUsage({
    'u-cool': {account: 'u-cool', requests: 123, total_tokens: 4560000, cached_tokens: 1200000, prompt_tokens: 4000000, completion_tokens: 560000},
  });
  const richOverview = {
    stats: {total: 4, healthy: 1, cooling: 1, disabled: 0, credits: 3000, credits_total: 4000, credits_used: 1000},
    models: [{id: 'glm-5.3'}],
    accounts: [
      {uid: 'u-cool', nickname: '限流号', disabled: false, cooling: true,
       cooldown_for: 45, cool_until_ts: nowSec + 45,
       reason: 'Too many requests, the rate limit is 300000000 tokens per minute.',
       token_remaining: '1h', expires_at: '', active_concurrent: 0, max_concurrent: 3},
      {uid: 'u-rec', nickname: '已恢复号', disabled: false, cooling: false,
       cooldown_for: 0, cool_until_ts: 0, last_cool_until_ts: nowSec - 120,
       last_error: 'Too many requests', err_count: 0,
       token_remaining: '1h', expires_at: '', active_concurrent: 0, max_concurrent: 3},
      {uid: 'u-mod', nickname: '模型限流号', disabled: false, cooling: false,
       model_cooldowns: {'glm-5.3': 300},
       model_cooldown_list: [{model: 'glm-5.3', remaining: 300, expires_at: nowSec + 300}],
       token_remaining: '1h', expires_at: '', active_concurrent: 0, max_concurrent: 3},
      {uid: 'u-res', nickname: '保留积分号', disabled: false, cooling: false,
       reserve_blocked: true, credits: {remain: 50, amount: 2000, used: 1950, days_left: 2.0, end_date: '2026-11-22'},
       token_remaining: '1h', expires_at: '', active_concurrent: 0, max_concurrent: 3},
      {uid: 'u-tok', nickname: '失效号', disabled: false, cooling: false,
       token_expired: true, credits: {remain: 100, amount: 1000, used: 900, days_left: 5.0, end_date: '2026-11-25'},
       token_remaining: '0m', expires_at: '', active_concurrent: 0, max_concurrent: 3},
      {uid: 'u-dis', nickname: '停用号', disabled: true, cooling: false,
       credits: {remain: 10, amount: 100, used: 90, days_left: -1.0},
       token_remaining: '1h', expires_at: '', active_concurrent: 0, max_concurrent: 3},
    ],
  };
  api.renderCodeartsCards(richOverview);
  assert.ok(document.getElementById('codeartsCards').innerHTML.includes('已用流量'), '顶部卡片应展示已用流量');
  api.renderCodeartsAccounts(richOverview);
  const richHtml = box.innerHTML;
  assert.ok(/<table class="data-cards codearts-account-cards">/.test(richHtml),
    'CodeArts 表格应使用独立类 .codearts-account-cards，避免误命中 WorkBuddy 12 列下标样式');
  assert.ok(richHtml.includes('冷却 45s') && richHtml.includes('恢复时刻 '), '冷却账号应展示倒计时与恢复时刻');
  assert.ok(richHtml.includes('上次限流已到期'), '已到期历史错误不应伪装成当前限流');
  assert.ok(richHtml.includes('部分限流 (1)') && richHtml.includes('glm-5.3') && richHtml.includes('cool-row'),
    '模型级冷却应显示部分限流徽章及 cool-row 恢复时间');
  assert.ok(richHtml.includes('保留积分') && richHtml.includes('临期') && richHtml.includes('7天内到期'),
    '应正确渲染保留积分、临期与 7 天内到期徽章');
  assert.ok(richHtml.includes('凭证失效') && richHtml.includes('请重新登录'), '失效号应展示凭证失效与重新登录提示');
  assert.ok(richHtml.includes('123') && richHtml.includes('4.56M') && richHtml.includes('1.2M'),
    '流量列应显示请求数、总 Token 与缓存用量');

  // 完整覆盖所有状态筛选与关键字搜索
  for (const [st, expectedName] of [
    ['cooling', '限流号'], ['healthy', '已恢复号'], ['model_limited', '模型限流号'],
    ['reserve', '保留积分号'], ['token_expired', '失效号'], ['disabled', '停用号'],
  ]) {
    api.CODEARTS_FILTERS.status = st;
    api.renderCodeartsAccounts(richOverview);
    assert.ok(box.innerHTML.includes(expectedName), st + ' 筛选应包含 ' + expectedName);
  }
  api.CODEARTS_FILTERS.status = '';
  api.CODEARTS_FILTERS.query = '模型限流';
  api.renderCodeartsAccounts(richOverview);
  assert.ok(box.innerHTML.includes('模型限流号') && !box.innerHTML.includes('u-cool'), '关键字搜索应过滤昵称');
  api.clearCodeartsFilters();
  assert.ok(box.innerHTML.includes('限流号') && box.innerHTML.includes('停用号'), '清除筛选应恢复全部账号');

  // EN i18n 无混译检查
  for (const phrase of [
    '恢复时刻 2026-11-20 15:00:00', '请重新登录', '停任务', '开任务',
    '暂无网关调用统计', '已用流量', '部分限流 (1)', '凭证', '清冷却',
    '上次异常（已恢复）：', '由本进程直接管理', '到点自动恢复', '手动/上游', 'CodeArts 目录',
    '套餐临近 3 天内到期，优先调度消耗避免作废',
  ]) {
    const enOut = api.WB_I18N.translate(phrase);
    assert.ok(!/[\u4e00-\u9fff]/.test(enOut), 'EN 翻译漏译: ' + phrase + ' -> ' + enOut);
  }

  // loadCodeartsOverview 在 /usage/by-account 失败时仍能安全回退渲染
  await api.loadCodeartsOverview(false);
  assert.ok(box.innerHTML.length > 0, 'loadCodeartsOverview 应完成渲染');

  console.log('codearts account assertions passed');
})().catch(error => { console.log = realLog; console.error(error); process.exit(1); });
