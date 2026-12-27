// verify-streaming.mjs — 流式客户端故障注入验证（零依赖，Node 18+）
// 用法: node verify-streaming.mjs
// 验证对象: ./streaming-client.mjs（与项目版 streaming-client.ts 同逻辑）
// 输出: docs/engineering/verification-report.md

import http from 'node:http';
import { writeFileSync, mkdirSync } from 'node:fs';
import { consumeStream } from './streaming-client.mjs';

const TOKENS = ['企业', '知识', 'Agent', '工作台', '流式', '渲染', '验证', '通过'];
let failOnceCount = 0;

function startServer() {
  return new Promise((resolve) => {
    const server = http.createServer((req, res) => {
      const scenario = new URL(req.url, 'http://x').searchParams.get('scenario');
      res.writeHead(200, { 'Content-Type': 'text/event-stream', 'Cache-Control': 'no-cache' });
      const send = (i) => res.write(`data: ${JSON.stringify({ type: 'delta', seq: i, text: TOKENS[i] })}\n\n`);
      const done = () => { res.write(`data: ${JSON.stringify({ type: 'done', seq: TOKENS.length })}\n\n`); res.end(); };
      const streamAll = (interval = 50) => {
        let i = 0;
        const t = setInterval(() => { if (i < TOKENS.length) send(i++); else { clearInterval(t); done(); } }, interval);
      };

      if (scenario === 'normal') streamAll();
      else if (scenario === 'slow-first-token') setTimeout(() => streamAll(), 3000);
      else if (scenario === 'mid-stream-fail') {
        let i = 0;
        const t = setInterval(() => { if (i < 3) send(i++); else { clearInterval(t); res.destroy(); } }, 50);
      } else if (scenario === 'duplicate-events') {
        let i = 0;
        const t = setInterval(() => { if (i < TOKENS.length) { send(i); send(i); i++; } else { clearInterval(t); done(); } }, 50);
      } else if (scenario === 'fail-once-then-ok') {
        failOnceCount++;
        if (failOnceCount === 1) { // 第一次: 发 3 个就断
          let i = 0;
          const t = setInterval(() => { if (i < 3) send(i++); else { clearInterval(t); res.destroy(); } }, 50);
        } else streamAll(); // 重连: 从头重放，靠 seq 去重
      }
      req.on('close', () => res.end());
    });
    server.listen(0, '127.0.0.1', () => resolve({ server, port: server.address().port }));
  });
}

const { server, port } = await startServer();
const base = `http://127.0.0.1:${port}/stream`;
const results = [];

async function run(name, fn, assertFn) {
  const { state, metrics } = await fn();
  const { pass, note } = assertFn(state, metrics);
  results.push({ name, pass, note, state, metrics });
  console.log(`${pass ? 'PASS' : 'FAIL'}  ${name}  首字=${metrics.firstTokenMs ?? '-'}ms 总耗时=${metrics.totalMs}ms 状态=${state.status} 去重=${metrics.duplicatesDropped} 重试=${metrics.retries} 文本="${state.text}" ${note}`);
}

await run('normal 正常流', () => consumeStream(`${base}?scenario=normal`),
  (s) => ({ pass: s.status === 'done' && s.text === TOKENS.join(''), note: '全文完整' }));

await run('slow-first-token 慢首字3s', () => consumeStream(`${base}?scenario=slow-first-token`),
  (s, m) => ({ pass: m.firstTokenMs >= 2900 && s.status === 'done', note: '首字延迟如实记录，未误判超时' }));

await run('mid-stream-fail 中途断流', () => consumeStream(`${base}?scenario=mid-stream-fail`),
  (s) => ({ pass: s.status === 'incomplete' && s.text.length > 0, note: '断流标 incomplete（非静默成功），已收内容保留' }));

await run('duplicate-events 重复事件', () => consumeStream(`${base}?scenario=duplicate-events`),
  (s, m) => ({ pass: s.status === 'done' && s.text === TOKENS.join('') && m.duplicatesDropped === TOKENS.length, note: 'seq 去重，文本不重复拼接' }));

await run('retry 断流自动重试', () => consumeStream(`${base}?scenario=fail-once-then-ok`, { maxRetries: 2 }),
  (s, m) => ({ pass: s.status === 'done' && s.text === TOKENS.join('') && m.retries === 1, note: '重连重放靠 seq 去重，最终全文完整' }));

await run('stop 收到3个token后停止', () => consumeStream(`${base}?scenario=normal`, { stopAfter: 3 }),
  (s) => ({ pass: s.status === 'stopped' && s.deltas === 3, note: '停止后不再追加，内容保留' }));

const ac = new AbortController();
await run('abort 外部取消', () => { setTimeout(() => ac.abort(), 120); return consumeStream(`${base}?scenario=normal`, { signal: ac.signal }); },
  (s) => ({ pass: s.status === 'stopped', note: '取消进入 stopped，不抛未捕获异常' }));

server.close();

const passed = results.filter((r) => r.pass).length;
const md = `# 流式客户端故障注入验证记录

- 日期: ${new Date().toISOString().slice(0, 10)}
- 环境: Node ${process.version} / 本地 Mock SSE（verify-streaming.mjs）
- 验证对象: streaming-client（判别联合状态机 + 边界解析 + seq 去重 + 指数退避重试）
- 结果: ${passed}/${results.length} 通过

| 场景 | 结果 | 首字延迟 | 总耗时 | 终态 | 去重 | 重试 | 说明 |
|---|---|---|---|---|---|---|---|
${results.map((r) => `| ${r.name} | ${r.pass ? 'PASS' : 'FAIL'} | ${r.metrics.firstTokenMs ?? '-'}ms | ${r.metrics.totalMs}ms | ${r.state.status} | ${r.metrics.duplicatesDropped} | ${r.metrics.retries} | ${r.note} |`).join('\n')}

## 结论与遗留
- [ ] 接入真实模型后补一组真实首字延迟（P50/P95）
- [ ] incomplete 状态下 UI 重试入口截图补到 docs/engineering/

> 原则对应: prove-it-works（真实产物验证）、type-system-discipline（事件/状态判别联合）、
> boundary-discipline（网络数据边界解析）、fix-root-causes（断流标 incomplete 而非静默成功）。
`;
mkdirSync('docs/engineering', { recursive: true });
writeFileSync('docs/engineering/verification-report.md', md);
console.log(`\n报告已写入 docs/engineering/verification-report.md（${passed}/${results.length} 通过）`);
process.exit(passed === results.length ? 0 : 1);
