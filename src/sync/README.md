# 有序增量同步引擎（`src/sync`）

面向“多人 / 多标签同时改同一份页面数据，靠增量来回同步”的场景。它在 Immer
补丁（`Patch[]`，与 `enablePatches()` 产出的 JSON-Patch 形状一致）之上，
补齐了一套**自洽的对账机制**：顺序、幂等、缺口、持久化、冲突显式上报、
旧协议兼容。核心引擎不依赖 Immer（自带一个兼容的补丁应用器），
`./immer` 提供 Immer 适配器。

## 故障现象 → 行为保证

| 原来的问题 | 现在的行为 | 落点 |
| --- | --- | --- |
| 网慢导致增量乱序到达，后一版顶掉前一版，中段丢失 | 每条增量带权威分配的连续 `seq`；接收端按 `seq` 重组，未到连续位置的消息进缓冲区，绝不提前覆盖文档；缺口补齐后按序冲刷 | `SyncReplica.receive` / `drainQueue` |
| 同一条增量重复到达多出一行 | 每条增量有全局唯一 `id`，`seenIds` 去重；重复投递返回 `duplicate`，补丁最多应用一次 | `receiveSequenced` |
| 缺了一段却跳着用 | `gapStatus()` 给出精确缺失区间 `missingRanges: [{from,to}]` 与 `missingSeqs`，并发出 `gap` 事件；`SyncHub.replayMissing` 只补这些段 | `gapStatus` / `SyncHub.replayMissing` |
| 刷新后本地什么都没了，只能整份重存 | 文档、已应用游标、已见 id、缓冲区、冲突队列写穿到 `StorageLike`（浏览器用 `localStorage`）；`restore()` 后从同一位置继续 | `persist` / `restore` / `MemoryStorage` |
| 旧版本发出的串没有可比较的版本标记，新版套模板错位 | 线协议带 `protocol` + `v: 2` + 可比较 `seq`；`decodeWire` 仍能识别 v1 信封、裸补丁数组、`PSYNC0` 行协议等旧串，归一化后安全应用；经 Hub 提交的旧串会被升级成 v2 进入有序日志 | `protocol.ts` |
| 两人改同一处，谁生效只看网络先后 | 每条增量带 `baseSeq`（作者基于的日志位置）；若与 `(baseSeq, seq)` 内已应用的并发增量路径相交，生成 `ConflictRecord` 并停泊，发出 `conflict` 事件，不静默覆盖；必须 `resolveConflict` 显式选择本地 / 远端 / 自定义值 | `detectConflict` / `resolveConflict` |

## 协议

当前线格式（v2，JSON 字符串）：

```ts
interface SyncEnvelope {
  protocol: "page-sync"
  v: 2
  id: string        // 全局唯一增量 id，幂等键
  seq: number       // 权威方分配的连续 1-based 日志位置（可比较、可排序）
  baseSeq: number   // 作者编辑时已应用的连续位置
  author: string
  patches: SyncPatch[] // Immer/JSON-Patch 形状：{ op, path: (string|number)[], value? }
  createdAt?: number
  upgradedFrom?: "v1" | "patch-array" | "legacy-line"
}
```

约定：

- `seq` 是**同一份文档**的单一追加日志位置，由同步权威（服务端 /
  `SyncHub`）分配；客户端只产出不带 `seq` 的 `DeltaProposal`。
- 接收端只在 `seq === appliedSeq + 1` 时应用；更大的 `seq` 一律缓冲。
- 冲突是一道**屏障**：冲突增量停泊在队首，后续消息继续缓冲，
  解决后自动按序冲刷。

兼容的旧串（`decodeWire` 全部可识别）：

- v1 信封：`{ v: 1, id?, author?, patches: Patch[] }`（无 `seq`）；
- 裸补丁数组：`[{ op, path, value }, ...]`（最老的“那串”）；
- 单个补丁对象；
- 旧行协议：`PSYNC0\t<author>\t<op>\t<escaped-path>\t<json-value>`，
  支持多行批量。

旧串没有顺序标记，直连 `replica.receive(旧串)` 时按到达顺序应用并按内容
哈希 id 去重；把旧串提交给 `SyncHub` 时会被解码、分配新 `seq` 并以 v2
重新广播，从而获得完整的排序 / 去重 / 冲突保证（`upgradedFrom` 记录来源）。

## 快速上手

```ts
import {
  ImmerSyncReplica,
  SyncHub,
  QueueTransport,
  MemoryStorage
} from "./src/sync"

interface PageData { title: string; rows: Array<{ id: string; name: string }> }
const initial: PageData = { title: "订单页", rows: [{ id: "r1", name: "苹果" }] }

// 每个标签 / 客户端一个 replica，各自独立持久化
const tabA = new ImmerSyncReplica<PageData>({
  id: "tab-a",
  initialDoc: initial,
  storage: new MemoryStorage() // 浏览器里传 localStorageStorage()，key 用 storageKey
})
const tabB = new ImmerSyncReplica<PageData>({
  id: "tab-b",
  initialDoc: structuredClone(initial),
  storage: new MemoryStorage()
})

// Hub 是参考权威 + 网络出口；QueueTransport 可人为制造乱序/重复/丢包
const transport = new QueueTransport()
const hub = new SyncHub({ transport })
hub.register(tabA).register(tabB)

// 编辑只产出提案；状态在有序信封广播回来后才前进（含作者自己）
hub.submit(tabA.edit(draft => { draft.title = "新标题" }))
transport.flush(tabB) // 真实环境里由 WebSocket / BroadcastChannel 投递

tabB.doc.title // "新标题"
```

### 乱序 / 丢段 / 补账

```ts
// 消息按任意顺序到达都安全
tabB.receive(wireOfSeq3) // -> { status: "buffered", gap: { missingRanges: [{from:1,to:2}] } }
tabB.receive(wireOfSeq1) // 应用 1，仍缺 2

hub.replayMissing(tabB) // 只重发 [2]
transport.flush(tabB)    // 应用 2，并冲刷已缓冲的 3
```

### 冲突

```ts
tabB.on("conflict", conflict => {
  // conflict.path / currentValue / incomingValue / overlapWith 全部带齐
  showConflictDialog(conflict)
})

tabB.resolveConflict(conflict.id, { choice: "local" })  // 保留当前值
tabB.resolveConflict(conflict.id, { choice: "remote" }) // 采用对端值
tabB.resolveConflict(conflict.id, { choice: "custom", value: "人工合并" })
```

### 刷新续跑

```ts
// 同一标签刷新后，用相同 storage + storageKey 新建 replica 并 restore
const reloaded = new ImmerSyncReplica<PageData>({
  id: "tab-a",
  initialDoc: initial,
  storage: window.localStorage,
  storageKey: "page-sync:doc-1:tab-a"
})
reloaded.restore() // 恢复 doc / appliedSeq / 已见 id / 缓冲 / 未决冲突
// 之后继续 receive / resolveConflict 即可
```

浏览器多标签的实时通道可以用 `BroadcastChannel("page-sync:<docId>")`
（旧浏览器降级到 `localStorage` 的 `storage` 事件），收到字符串直接
`replica.receive(raw)`，发送时 `postMessage(encodeWire(envelope))`；
多用户跨设备则把同一套编解码接到 WebSocket，由服务端承担 `SyncHub`
的分配 `seq` 与日志重放职责。

## 目录

- `protocol.ts`：v2 信封类型、版本化编解码、旧串识别、id / 路径工具。
- `patch.ts`：补丁应用器、路径前缀相交判定、取值工具。
- `storage.ts`：`StorageLike`、`MemoryStorage`、`localStorage` 适配。
- `replica.ts`：`SyncReplica`（重组 / 去重 / 缺口 / 冲突 / 持久化）。
- `hub.ts`：`SyncHub` 权威日志与 `QueueTransport` 网络模拟。
- `immer.ts`：`ImmerSyncReplica`，用 Immer `produceWithPatches` 生成增量、
  `applyPatches` 应用增量。
- `index.ts`：统一导出。

## 验证

```bash
npx vitest run __tests__/sync        # 45 个规约测试
npm run test:sync                     # 同上（package.json 快捷脚本）
```

测试覆盖：协议与四种旧串、乱序重组、多段缺口精确报告、重复幂等、
刷新恢复（含缓冲与未决冲突）、同字段 / 异字段 / 容器前缀冲突、
三种冲突解决与屏障冲刷、Hub 多标签端到端、Immer 真实补丁、
旧串经 Hub 升级，以及带种子随机的乱序 + 重复 + 丢包 + 补账收敛性质测试。
