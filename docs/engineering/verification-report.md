# 流式客户端故障注入验证记录

- 日期: 2026-12-27
- 环境: Node v20.19.5 / 本地 Mock SSE（verify-streaming.mjs）
- 验证对象: streaming-client（判别联合状态机 + 边界解析 + seq 去重 + 指数退避重试）
- 结果: 7/7 通过

| 场景 | 结果 | 首字延迟 | 总耗时 | 终态 | 去重 | 重试 | 说明 |
|---|---|---|---|---|---|---|---|
| normal 正常流 | PASS | 91ms | 589ms | done | 0 | 0 | 全文完整 |
| slow-first-token 慢首字3s | PASS | 3079ms | 3584ms | done | 0 | 0 | 首字延迟如实记录，未误判超时 |
| mid-stream-fail 中途断流 | PASS | 62ms | 252ms | incomplete | 0 | 0 | 断流标 incomplete（非静默成功），已收内容保留 |
| duplicate-events 重复事件 | PASS | 62ms | 568ms | done | 8 | 0 | seq 去重，文本不重复拼接 |
| retry 断流自动重试 | PASS | 64ms | 1132ms | done | 3 | 1 | 重连重放靠 seq 去重，最终全文完整 |
| stop 收到3个token后停止 | PASS | 60ms | 185ms | stopped | 0 | 0 | 停止后不再追加，内容保留 |
| abort 外部取消 | PASS | 60ms | 123ms | stopped | 0 | 0 | 取消进入 stopped，不抛未捕获异常 |

## 结论与遗留
- [ ] 接入真实模型后补一组真实首字延迟（P50/P95）
- [ ] incomplete 状态下 UI 重试入口截图补到 docs/engineering/

> 原则对应: prove-it-works（真实产物验证）、type-system-discipline（事件/状态判别联合）、
> boundary-discipline（网络数据边界解析）、fix-root-causes（断流标 incomplete 而非静默成功）。
