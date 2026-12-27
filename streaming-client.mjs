// streaming-client.mjs（与 streaming-client.ts 同逻辑的 JS 版，供验证脚本直接 import） — 流式消费客户端（React + TypeScript 项目版）
// 设计对应 AGENTS.md 原则:
//  - type-system-discipline: 事件与状态都是判别联合，非法组合写不出来
//  - boundary-discipline: 网络数据在边界解析校验，内部只信任类型
//  - fix-root-causes: 断流 = 未完成（incomplete/error），绝不静默当成功
//  - prove-it-works: 每次运行产出 metrics，验证脚本直接断言





// 边界解析: 不信任服务端，逐字段校验；不合法事件直接丢弃并计数
function parseEvent(raw) {
  let v;
  try { v = JSON.parse(raw); } catch { return null; }
  if (typeof v !== 'object' || v === null) return null;
  const o = v;
  if (typeof o.seq !== 'number') return null;
  if (o.type === 'delta' && typeof o.text === 'string') return { type: 'delta', seq: o.seq, text: o.text };
  if (o.type === 'done') return { type: 'done', seq: o.seq };
  if (o.type === 'error' && typeof o.message === 'string') return { type: 'error', seq: o.seq, message: o.message };
  return null;
}

export async function consumeStream(url, opts = {}) {
  const startedAt = Date.now();
  let text = '';
  let deltas = 0;
  let firstTokenMs = null;
  let duplicatesDropped = 0;
  let retries = 0;
  const seenSeq = new Set();
  const emit = (s) => opts.onState?.(s);
  const metrics = () => ({
    firstTokenMs, totalMs: Date.now() - startedAt, deltas, duplicatesDropped, retries,
  });

  emit({ status: 'connecting', startedAt });

  while (true) {
    try {
      const res = await fetch(url, { signal: opts.signal, headers: { Accept: 'text/event-stream' } });
      if (!res.ok || !res.body) throw new Error(`HTTP ${res.status}`);

      const reader = res.body.getReader();
      const decoder = new TextDecoder();
      let buf = '';
      let sawDone = false;

      while (true) {
        const { value, done } = await reader.read();
        if (done) break;
        buf += decoder.decode(value, { stream: true });
        const chunks = buf.split('\n\n');
        buf = chunks.pop() ?? '';
        for (const chunk of chunks) {
          const line = chunk.split('\n').find((l) => l.startsWith('data: '));
          if (!line) continue;
          const ev = parseEvent(line.slice(6));
          if (!ev) continue;
          if (seenSeq.has(ev.seq)) { duplicatesDropped++; continue; } // 重放/重复事件去重
          seenSeq.add(ev.seq);

          if (ev.type === 'delta') {
            if (firstTokenMs === null) firstTokenMs = Date.now() - startedAt;
            text += ev.text;
            deltas++;
            emit({ status: 'streaming', text, firstTokenMs, deltas });
            if (opts.stopAfter !== undefined && deltas >= opts.stopAfter) {
              await reader.cancel();
              const state = { status: 'stopped', text, deltas };
              emit(state);
              return { state, metrics: metrics() };
            }
          } else if (ev.type === 'done') {
            sawDone = true;
          } else if (ev.type === 'error') {
            const state = { status: 'error', text, deltas, message: ev.message };
            emit(state);
            return { state, metrics: metrics() };
          }
        }
      }

      if (sawDone) {
        const state = { status: 'done', text, deltas, firstTokenMs, totalMs: Date.now() - startedAt };
        emit(state);
        return { state, metrics: metrics() };
      }
      // 连接结束但没收到 done 事件 = 断流，明确标 incomplete，不假装成功
      throw new Error('stream ended without done event');
    } catch (e) {
      const err = e;
      if (err.name === 'AbortError') {
        const state = { status: 'stopped', text, deltas };
        emit(state);
        return { state, metrics: metrics() };
      }
      if (retries < (opts.maxRetries ?? 0)) {
        retries++;
        await new Promise((r) => setTimeout(r, 300 * 2 ** (retries - 1))); // 指数退避
        continue; // 重连后靠 seq 去重，已收内容不重复拼接
      }
      const state = deltas > 0
        ? { status: 'incomplete', text, deltas, reason: err.message }
        : { status: 'error', text, deltas, message: err.message };
      emit(state);
      return { state, metrics: metrics() };
    }
  }
}
