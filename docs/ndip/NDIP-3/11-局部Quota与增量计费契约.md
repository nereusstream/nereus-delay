# NDIP-3 B4：局部 Quota 与增量计费契约

状态：**IN_PROGRESS / counter、计量、attempt reserve、跨 incarnation 总额、grant 激活、bookkeeping 预留、唯一 payload owner 、Message/共享 metadata 记录计费及 source-derived incarnation 契约已实现，B4 尚未冻结验收**。
本页与原设计 §11.1、§16.6、§17.3 的 B4 合读。它定义已落到代码的 counter 字段与
局部计算边界；逐项业务 owner、完整计量/grant 关联和恢复来源闭合后才办理
B4 VERIFIED。当前 Lane writer、ValueEnvelope 的既有 reader 与持久 quota map 未改动。
新对象的构造、编码及纯规划器均不授予 source apply、Store 激活或生产发送权限。

## 1. 费用归属与独立身份

Counter 按完整 identity 查询；一条记录包含一个 identity 的 usage 和 local revision。
Source Shard 是 Route Incarnation[16] 与原始 unsigned partition[4]；所有 digest 都是
SHA-256，域字符串以单个 NUL 结束。Profile、bucket、channel、domainSlot 不进入 counter
identity，新增这些对象不能复制 Target 总额度。

`TargetQuotaIdentity` schema 1 的字段：

| field | 含义 |
|---:|---|
| 1 | schema=1 |
| 2 | kind：TARGET=1、TENANT_TARGET=2、SHARD=3、TENANT_SHARD=4 |
| 3 | sourceShard[20] |
| 4 | 非零 accountingIncarnation[16] |
| 5 | TargetPartitionId[32]，仅 kind 1/2 存在 |
| 6 | 已认证 tenant routing scope[32]，非零，仅 kind 2/4 存在 |
| 7 | `nereus-delay-target-quota-identity\0` + fields 1–6 的 digest |

`meta_cf` 新 key：`13 01 | kind:u8 | sourceShard[20] | accountingIncarnation[16] |
[targetId[32]] | [tenantScope[32]]`。各分支最大 103 bytes；value 中保留完整 identity，
Store 解码必须同时校验 key 和 Source Shard。SHARD 用于无 Target 归属的控制、结果和
保留记录；不得用它隐藏仍属于某个 Target 的 Message、Reservation 或 attempt。

Kind 1/3 是 aggregate 的唯一主来源。Kind 2/4 是 tenant 投影，不能再相加。
Outcome reserve 与保留账本先依据其冻结的 owner identity 投影到对应主 counter；
aggregate 不再另外加一遍这些账本。旧 incarnation 的费用仍在旧完整 identity 下，
新 queue/accounting incarnation 不覆盖旧费用。legacy reader 的账本来源切换必须
具有唯一所有者，迁移未决 attempt 时不能新旧路径各计一份。

## 2. 资源与 cardinality 不混用

`TargetQuotaUsage` schema 1：

| field | 含义 |
|---:|---|
| 1 | schema=1 |
| 2 | 完整 `CapacityVector`，既有 accounting_version=1，66 维零显式 |
| 3 | Target 数量 |
| 4 | execution domain 数量 |
| 5 | strict ordering domain 数量 |
| 6 | 主计费 incarnation 数量 |
| 7 | `nereus-delay-target-quota-usage\0` + fields 1–6 的 digest |

Field 2 只允许既有维度 1–15、51–55 非零；第 16/17 维旧 LANE_COUNT /
STRONG_LANE_COUNT 必须为零，不能通过改名重解释它们。物理 request/zombie、RocksDB、
cache、IO、producer/thread、query/fetch 等 live Worker 维度同样为零；相应池与监控
继续单独提供有自身生命周期的资源证明，持久 aggregate 的零值不表示这些资源免费。
51–55 为共享 shard control/system-writer reserve，只能进入 SHARD/TENANT_SHARD。

Field 3–6 是独立 Target 格式的计数，不能投影回旧 Lane grant 的 16/17 维。§10 的新
grant artifact 完整携带这些计数与计量规则，认证/source 激活契约见 §11，禁止以既有
grant 自动授权这些新计数。Counter 约束：

- 每个 Target 主/镜像 identity 的 Target 数最多 1，execution domain 数最多 64。
- SHARD/TENANT_SHARD 不分配 Target 或 domain slot，也不能承担资源维度 1/2/5–8。
- 非零主 counter 必须保留恰好一个 accounting incarnation；tenant 镜像的该项始终为零。
- 全零 counter 是退休标记，不可在相同 identity 下恢复为非零。退休所需的真实保护证明
  由 source committer 校验，构造全零对象本身不构成证明。
- 各数值范围为 0..Long.MAX_VALUE，checked add/subtract；下溢、上溢不饱和、不回绕。

## 3. Mutation stamp、counter 与 aggregate

`TargetQuotaMutation` exact fields：1 非零 raw uint64 **source mutation sequence**；
2 完整有界 SourcePosition；3 已接受 source 或完整本地操作的非零 canonical digest[32]。
可选 field 4 为非零 raw uint64 `localClaimOrdinal`；可选 field 5 为非零 raw uint64
`reservationExpiryOrdinal`，两者互斥。Source 操作省略二者并严格推进 sequence/source；
Claim/revoke 只用 field 4，reservation expiry物化只用 field 5。两类本地写共用递增
ordinal且不推进 source，同 ordinal 还须完整 kind/digest一致。显式零、4/5共存和未知
field拒绝。新分支不扩大counter/total/aggregate已预留的11-byte本地stamp宽度。
SourcePosition延续B1边界和物理身份；本地写不混入source sequence或source派生incarnation。

`TargetQuotaCounter` schema 1，预留 NV type **26**：

| field | 含义 |
|---:|---|
| 1 | schema=1 |
| 2 | 完整 TargetQuotaIdentity |
| 3 | 完整 TargetQuotaUsage |
| 4 | 非零 raw uint64 local revision |
| 5 | 完整 TargetQuotaMutation，记录该 counter 最后一次变化 |
| 6 | `nereus-delay-target-quota-counter\0` + fields 1–5 的 digest |

首次分配 local revision=1；实际 usage 变化才精确 +1。未变化的 counter 不重编码、不
刷新 revision、不写 bytes。Local revision 不大于 aggregate revision；它可因本地
Claim 超过 source mutation sequence。不要求不同 counter 的 revision 相等。Raw uint64 全一位值可读，
不可递增；跨 signed Long.MAX_VALUE 使用原始位模式，不误判为负数。

`TargetQuotaAggregate` schema 1，预留 NV type **27**；key：
`14 01 | sourceShard[20]`。Fields：1 schema=1；2 sourceShard[20]；3 非零 shard accounting
incarnation[16]；4 TargetQuotaUsage；5 raw uint64 aggregate revision；6 可选完整
TargetQuotaMutation；7 `nereus-delay-target-quota-aggregate\0` + fields 1–6 的 digest。

唯一 genesis 是 revision=0、usage 全零且无 field 6。首次发生 counter 变化时
aggregate revision=1，之后每个涉及 counter 的 mutation 精确 +1；tenant 镜像单独
变化或主费用之间净零转移也更新 aggregate 的 accounting stamp。业务 mutation 无
quota 变化时，aggregate 不写；Store mutation sequence/Source Position 可以继续推进。
Aggregate 的 shard accounting incarnation 标识当前计费基线，恢复不得因缺记录自行
重建 genesis；它不替代每个 Target 或历史 shard counter 的 owner incarnation。

Counter/aggregate/total 的非 genesis revision 非零，各自按实际 quota 写入递增，
不再以 source sequence 作上界。Counter 最后 source/sequence 不得领先 aggregate，
source 相同当且仅当 source sequence 相同，且完整 source metadata 相同；同一 source
下 ordinal 不得领先父记录，ordinal 也相同时才要求完整 stamp/digest 相同。
Aggregate 不得领先 Store source/sequence；Store frontier 不含 ordinal，故 commit
还必须检查 aggregate 完整旧 bytes，不能只比 SourcePosition。Source-only 的
allocation/grant/bookkeeping/payload owner/attempt budget 仍拒绝 local ordinal。
发现身份、source metadata、revision、ordinal 或摘要不一致时 fail closed，不能通过
正常 Schedule 重置。

所有外层与嵌套 schema 均拒绝未知/缺失字段、错误 oneof、非 canonical bytes、未知
version、digest mismatch 和超界输入。上限常量在对应 Java codec 中；独立 Python
向量校验普通 bytes，以及最大 usage/counter/aggregate 的长度和 SHA-256。当前
ValueEnvelope reader 仍只接受 1–11，合法 CRC 的 26/27 也被拒绝。

## 4. 局部 QuotaDelta 与提交顺序

`TargetQuotaDelta.prepare` 接收上一个 aggregate、Store source/sequence、本次已接受
mutation 的 source/digest、有限 `Update(identity,nextUsage)` 列表，以及只支持完整
identity 单点读取的函数。必须提供正数 `maximumTouchedCounters`，没有无限默认值；
该上限最终绑定 A2/C4 的最大合法 mutation 配置与读预算。

每个 identity 在同一计划中最多一次。Planner 不持有全部 counter 集合；它只读取
受影响的记录，输出 immutable prior/next counter 与 prior/next aggregate。来源端
先将同一 mutation 内同一 counter 的全部合法 ledger delta 合并，再进入 planner。

Aggregate 计算为：从旧 aggregate checked-subtract 所有被修改主 counter 的旧贡献，
再 checked-add 它们的新贡献。Tenant counter 不参与。此顺序与逐维净 delta 等价，
允许容量接近 Long.MAX_VALUE 时的净零转移，不因先加后减出现虚假的中间溢出。
成本取决于本次受影响 counter 数 K 和固定维度数，与全集 L 无关；不复制、排序或
hash 全部 counter，也不生成旧 LaneQuotaUsageMap bytes。

提交顺序固定为：

1. 先做 source replay / Command / System Mutation 去重；命中已完成结果不重计费。
2. 从同一 Store view 读取真实 ledger，校验完整 owner、incarnation、保护、grant 与业务前置条件。
3. 生成有限 delta 计划。任何 arithmetic/budget/source 错误均不改变内存或持久状态。
4. 在 Store mutation guard 内运行 `requireCurrent`，校验 prior aggregate、Store
   source/sequence 及每个变化 counter 的完整旧 bytes；与业务记录、结果、source 一批提交。
5. 仅确认 WriteBatch 成功后发布内存结果；失败不发布，写结果不确定时走 Store 恢复。

Planner 本身没有写 Store、提前更新共享 Map 或模拟成功提交的入口。过期 plan 被拒绝
而不是被解释为 dedupe success；真正重复 source 的结果由步骤 1 的真实账本返回。
`TargetQuotaUsage.permitsGrowth` 支持 grant 下调：已有超额不被删除，单维不增长或
释放仍可通过；增加到 limit 以上被拒绝。完整 grant 认证和保护状态仍由调用端负责。

## 5. 恢复与审计边界

`TargetQuotaDelta.audit` 仅用于恢复/显式审计，输入完整 durable counter 枚举和**独立
从 Message/reservation/attempt/outcome/retained/control/identity 账本重建**的 usage。
缺失或多出的 identity、重复记录、usage 不符、stamp 不符和 aggregate 不守恒均拒绝。
它按主 counter 求和，tenant 镜像只核对：每个镜像必须有对应主 identity；同一主
identity 的所有 tenant 资源维度之和不能超过主费用。共享 metadata 可由主 counter
独有，tenant Target/domain 计数不按主资源维度求和。

审计函数的重算参数不是权威账本 reader；从 counter 自己复制一个 Map 只能验证算术，
不能证明 recovery 正确。C4 将实际恢复遍历接入，D/E 再验证 checkpoint/source replay/
故障接管。正常 mutation 严禁调用全量 audit 作为修复手段。

## 6. B4 尚需闭合的原设计验收项

本批不将源码存在或局部测试冒充 B4 完整冻结。继续完成：

- §7 已实现固定计量 artifact，§8 已实现 attempt reserve 转实占；仍须闭合每类真实
  业务 record 的唯一 owner；§12 已固定 counter/budget 自身 bookkeeping 与相关共享投影，§14 已绑定 Message 家族的实际记录费用来源，§17 已绑定十类 Target metadata 的冻结归属与点读依赖。
- §9 已列原 §17.3 的完整业务 delta 表；继续绑定每行的完整 before/after ledger、
  §13 的 payload owner 与真实业务记录之间的 before/after 关联、identity 保护和结果/控制记录来源，避免只由方法参数声明费用。
- §10–§11 已定义 cardinality/grant artifact、跨 incarnation 总额和认证 source/control
  激活契约；§15 已固定 source-derived incarnation、局部 Queue/OrderState 计数和受保护退休检查。
  仍须闭合完整 tenant cut 关联、Queue 轮换/legacy handover 的 source 配方及独立账本所有权交接，保证不会因多个 Profile/domain 复制 grant。
- 本批向量/测试已覆盖重复 mutation、溢出、Outcome/UNKNOWN/旧 obligation 的必要
  算术与释放顺序；B4 最终仍须把完整 grant/owner/保护规则逐项绑定到原始验收证据。

C4 的真实原子提交、内存发布、账本恢复、固定 K 随 L 增长的 Store 读写计量继续保留；
它们不是本批纯 planner 测试的已完成结论。A2/A3、B5–B7、C–F 的责任没有缩减。

## 7. 固定计量 artifact

`TargetQuotaAccounting` schema 1 的 exact fields：1 schema=1；2 非零完整 Target schema
bundle hash[32]；3 输入 CanonicalScheduleIntent.QUOTA_ACCOUNTING_VERSION=1；4 每个
record 的固定 overhead bytes；5 Kafka adapter envelope overhead bytes；6 Pulsar
adapter envelope overhead bytes；7 最小 DRR record cost bytes；8 digest[32]，域为
`nereus-delay-target-quota-accounting\0`，覆盖 fields 1–7。

Field 4–6 非负，field 7 正数，均不超过 Long.MAX_VALUE；没有隐式默认 artifact。
常量由同一 source-activated Route/grant 选择，旧 charge 保留创建时完整 artifact。
Artifact 的值相等按完整 canonical bytes 判定，hashCode 与其域 digest 一致；独立
解码后的相同 artifact 必须可用于 owner/ref 核对，不能依赖 Java 对象同一性。
输入版本 1 延续既有公共 Schedule 编码，不意味着旧 Lane grant 自动适用新 Target
费用。Schema bundle / artifact / grant 的绑定须通过 §11 的完整授权检查及 C4 的实际后端。

已实现的计量公式：

```text
accountedPublishBytes = payloadLength + canonicalAdapterMetadataLength + adapterEnvelopeOverhead
schedulingCost = max(accountedPublishBytes, minimumRecordCost)
storedRecordBytes = canonicalKeyLength + canonicalTypedPayloadLength + 12 + recordOverhead
outcomeWalBytes = canonicalFramedWalRecordLength + recordOverhead
```

12 是 NV 的 type/version/length header 与 CRC 总字节；typed payload 不再包含该
header。WAL 输入已经是完整 canonical frame，不能再加 NV header。方法只接受 checked
非负长度，record key/WAL frame 非空；任何加法溢出在提交前拒绝，不读 SST、文件系统、
压缩率或对象实际计费大小。除 §12 专门列出的固定投影存储预留外，调用端必须从经过 canonical 校验的冻结 bytes 取得长度，
不能将方法参数当成可由客户端声明的费用。

一个持久 NV record 只属于一个 record-byte 类：STATE→维度 3；RESULT→9/10；
SYSTEM_MUTATION outbox→11/12；EVIDENCE→14/15；独立 WAL frame→13。完整 source/Broker
writer 的共享 quota 仍受 51–55 与其权威 grant 约束，不因本地字节公式获得远端额度。
应用 payload ownership（2/6/4）、执行 envelope（8）和已编码的存储副本是不同资源事实，
不能把同一个 record 再同时塞进 STATE、RESULT、SYSTEM 或 EVIDENCE 两个类；也不能把
outcome 的已分配 record 与覆盖它的 reserve 各加一次。

本批提供 `activePayload/reservedPayload/retainedPayload/executionCharge/recordCharge/
outcomeWalCharge` 的 checked 向量。它们不自动选择某条业务 mutation 的 record 集合。
Counter/aggregate/bookkeeping 及 attempt budget 记录自身的固定预留见 §12。完整业务
reserve sizing 仍须在 B4 最终绑定中闭合，不能通过递归计算自身编码长度或默认为免费跳过。

## 8. Attempt budget 与 reserve 转实占

`TargetQuotaAttemptBudget` schema 1，预留 NV **28**，meta key
`15 01 | PublishAttemptId[32]`。它保存独立计费生命周期，不重写旧 Admission 或 Journal。

| field | exact 内容 |
|---:|---|
| 1 | schema=1 |
| 2 | 完整 TargetMessageLocator，保留 message/generation/Target/domain/accounting/binding |
| 3 | 已认证非零 tenant scope[32] |
| 4 | 非零 PublishAttemptId[32] |
| 5 | 精确已接受 Admission canonical bytes 的非零 digest[32] |
| 6 | 完整冻结 TargetQuotaAccounting |
| 7 | 冻结 accounted execution bytes，0..Long.MAX_VALUE |
| 8 | 完整已承诺 reserve CapacityVector |
| 9 | 上述 reserve 内已分配持久 records 的 CapacityVector |
| 10 | phase：ADMITTED=1、UNKNOWN=2、RESOLVED_AWAITING_FLOOR=3、RETAINED=4、RELEASED=5 |
| 11 | local raw uint64 revision，初值 1，精确 +1，不回绕 |
| 12 | 完整最后 source mutation stamp |
| 13 | 确定 resolution 的完整 mutation stamp，仅 phase 3–5 存在 |
| 14 | 释放 reserve/retained 时检查的非零 Floor digest[32]，仅 phase 4/5 存在 |
| 15 | 冻结非零 Recovery Lineage[16] |
| 16 | `nereus-delay-target-quota-attempt-budget\0` + fields 1–15 的 digest[32] |

Field 8/9 只允许维度 3/9–15，commitment 非零且逐维覆盖 allocated；active/retained payload、
reservation、Claim/attempt execution、Target cardinality 和共享控制 pool 不混进该 reserve。
Retained payload 的维度 4 始终属于 Message Identity 的唯一 payload owner，不能在多个
attempt reserve 内各预留一份。Field 12 的 Source Shard 必须与 locator 的 message routing ID 相同。Field 13 在确定 resolution 时与 field 12 精确相等；phase 3 的最后 reserved writer
可以继续在原 commitment 内 source-order 更新 allocated，field 12 随之推进，field 13
保留首次确定结果。后续 source/sequence 严格推进；phase 4/5 的 field 12 必须严格晚于 field 13。
ADMITTED revision 必须为 1；其它 phase 分别至少为 2、2、3、4。完整 envelope/key/source
和 canonical/digest/bounds 校验不代表 Admission、tenant 或 Floor 已获权威认证。

Counter 的主 owner 从完整 locator 的 Source Shard/Target/accountingIncarnation 派生，
tenant owner 添加 field 3。始终使用这组冻结身份；不会因当前 Message 已变为新
Generation、当前 queue 已换 incarnation、Profile 已升级或 channel 已关闭而改变。
首次建立预算时 C4 必须解析完整 retained Admission/Binding/tenant grant，核对该预算
与 exact attempt；field 5 的 hash 不能替代实际引用对象和 source authority。

预算投影规则：

| phase | 加到主 counter 的资源向量 |
|---|---|
| ADMITTED / UNKNOWN | commitment + 一个逻辑 attempt 的维度 7/8 |
| RESOLVED_AWAITING_FLOOR | commitment；确定 Outcome 已 source-applied 后释放维度 7/8 |
| RETAINED | allocated，未使用的 commitment 才可减去 |
| RELEASED | 全零；历史 bytes 仍按实际保护/清退流程处理 |

allocated 是 commitment 内部的实占投影，不是额外费用。写 UNKNOWN/outcome/evidence
时更新 allocated，仍须 `allocated <= commitment`，不得借 tenant pending 额度补差。
UNKNOWN/timeout 即使改变或减少 allocated，也保持完整 commitment 和 execution charge。
`resolve` 只接受 VERIFIED_PUBLISHED / VERIFIED_NOT_PUBLISHED；外部调用端仍须验证
exact attempt 的完整 evidence、Outcome 和当前 source authority，不能由 enum 自证。

Unused reserve 的释放至少要求：已 RESOLVED；同 lineage 的 Floor 同时覆盖预算最后
source 与 mutation sequence；同 offset 必须 metadata 全相同；Floor 严格早于本次
释放 mutation 的 source/sequence。然后必须调用 `ReleaseAuthority`，验证当前 catalog
ancestry、Recovery Pins、完整账本 owner、所有 reserved writer 已结束，且该权威快照
在同一 batch 提交前仍有效。Floor DTO 本身不完成这些检查。

Retained 减额只能逐维下降；还需同样的 Floor 条件和 `ReleaseAuthority` 对 actual
provider/Store 删除确认、全部 retention/读/attempt/重放保护的验证。部分删除只减相应
allocated，不能清空其它 record classes；全部清零进入 RELEASED 后不可恢复使用。
异常或 fatal Error 不产生新预算值。上述权威 seam 尚无 C4 生产实现，本批只验证纯
转换不会绕过调用或必要条件；不把允许所有请求的测试函数当作生产释放证明。

逻辑 attempt 的维度 7/8 与 Worker physical/potential-zombie pool 分开。确定 Outcome
关闭前者不会调用物理池释放；后者继续等待实际 request 完成或 certified fenced teardown。

## 9. 原 §17.3 业务 delta 表

记 `P(len)` 为 active Message/payload 的 1/2；`R(len)` 为未提交 reservation 的 5/6；
`H(len)` 为唯一 retained payload ownership 的 4；`X` 为冻结 Claim 的 7/8；`B` 为
上一节 exact attempt budget 的 effectiveCharge；`S` 为本次实际改变的分类 record charges。
以下主 counter delta 由真实 before/after ledger 产生；tenant 投影相同可归属费用，
aggregate 只加主来源。共享 records/identity 不因 Profile、bucket 或 slot 新增重复计费。

| 业务路径 | 唯一来源及 delta | 释放时点与保持义务 |
|---|---|---|
| Schedule | 首次接受的 Message payload owner：`+P(len)`；`S(after)-S(before)` | target/domain/incarnation 数只取真实 registry 分配 delta；不按每条 Schedule 分配 slot |
| Prepare reservation | 新 reservation：`+R(expectedLen)`；分类 record delta | 对象上传成功本身不改变 quota；未 source-accepted Commit 仍是 reservation |
| reservation commit | 同一 reservation `-R(len)+P(len)`；proof/record delta | exact 已提交重试为零；不同 Proof/object 不得再加一份 Message/payload |
| reservation expire/abandon | `-R(len)`；必要保留记录/对象进入对应实占或 `H` | 先由已闭合 source time/control 决定；cursor 物化不能再次减额；对象删除未确认不免除 retained |
| Cancel | 合法可逆状态 `-P(len)`，有 Claim 时 `-X`；需要保留时 `+H(len)`，分类 record delta | TOO_LATE/NOT_FOUND 不改变业务 owner 费用；旧 admitted/UNKNOWN attempt 的 `B` 不变 |
| Reschedule | 同一 payload owner 的 `P` 不变；若原 Claim 被合法撤销则 `-X`；仅真实 record/索引差额 | 不因 generation、timeline 或 sibling 改变再计 payload；不越过已经 Admission 的前置条件 |
| Claim | §18 本地 durable reversible Claim `+X`，Claim record 加入分类 `S` | timeline/READY 本身不增加 7/8；失败且没有持久 Claim 不收费 |
| revoke/Claim 失效 | §18 本地 exact durable Claim `-X`，Claim record 删除/retained 转移 | 仅扣该 Claim 首次冻结 charge；不扣任何已 Admission attempt |
| Admission | 消费 Claim 时 `-X`，建立 exact attempt `+B(ADMITTED)`；其它 record 按所属 reserve/分类更新 | 不重复加 active/payload；已有 old UNKNOWN attempt 继续独立计费；容量拒绝不创建 attempt |
| definitive failure | exact verified NOT_PUBLISHED：`B(open)→B(RESOLVED_AWAITING_FLOOR)` | 只释放该 attempt 的逻辑 7/8；retry work 仍保有 `P`，future Claim 再产生自己的 `X` |
| UNKNOWN | exact budget `B(open)→B(UNKNOWN)`，effective delta 为零；allocated 在 commitment 内更新 | 不释放 execution、reserve 或 physical/zombie；新 retry/Admission 不覆盖旧预算 |
| Outcome/evidence resolution | 已验证 PUBLISHED/NOT_PUBLISHED 关闭 exact attempt，按 budget phase delta | stale/冲突/重复结果不收费或释放；UNKNOWN 不能借 transfer 字段授权确定释放 |
| terminal/HANDED_OFF | 当前 generation `-P`，需要保留的唯一 payload owner 转 `H`；其它实际 record delta | 未决旧 attempt 的 `B` 与实际 request/zombie 保留；不因 Message aggregate 终态清空它们 |
| checkpoint-safe reserve transfer | exact budget `commitment→allocated`，减未使用部分 | 仅当 §8 Floor 与完整 ReleaseAuthority 条件都成立；不把全部 commitment 当作 free |
| retained release | exact guarded deletion：`-H` 或删除的 record charge；budget 按 allocated 逐维下降 | 实际删除、pins、Floor、重放/查询/导出窗口全部满足；logical terminal/TTL 单独不够 |
| 旧 attempt 排空 | 对冻结的旧 generation/Target/accounting/Admission/artifact 执行同样 budget delta | 新 incarnation 不接受旧 release；旧 Lane reader/mapping 与新 owner 只能有一个 aggregate 来源 |

同一实体的 payload 在 reservation、active 与 retained 三个 ownership bucket 中只占
一个；DLQ Replay/new generation 复用同一不可变 payload 时执行 `-H+P`，不保留第二份
ownership 费用。独立持久副本仍由它自己唯一的 record-byte 类计费。Old attempt 持有
payload 引用是保护条件，不新造一份应用 payload ownership。

表中的业务有效性、完整 `S` 集合、retire owner 以及 grant 准入仍须在 B4 最终绑定；
本批用独立向量和转换测试覆盖 payload/Claim/attempt 的算术守恒与阶段释放，没有
声称已把这些规则接入活动 DelayShard。逻辑 grant 下调时，已有工作 Claim/Admission/
Outcome 的继续服务与独立 outcome/physical reserve gate 必须分开；不能把
`permitsGrowth` 无区别应用于所有路径而堵住 drain。

## 10. 跨 incarnation 的总额与完整 grant artifact

### 10.1 Scope 与租户边界

主设计 §5.4 已规定：每个 Ingress Route 只属于一个 tenant Security Domain，Route
Incarnation 内的 `tenantRoutingScope[32]` 不变。新的 `TargetQuotaScope` 使用这个受认证
的 routing scope；不能拿 payload tenant、Profile、调用者任意值或另一个 tenant hash
代替它。Constructor/decoder 不提供 Route registry 认证，C4 从可信 Route binding 传入。

Schema 1 的 exact fields：1 schema=1；2 sourceShard[20]；3 非零 tenantRoutingScope[32]；
4 可选 TargetPartitionId[32]；5 `nereus-delay-target-quota-scope\0` + fields 1–4 的 digest。
无 field 4 为整个 Source Shard，有 field 4 为该 shard 内一个 Target；bound 126 bytes。
Scope **不含 accounting incarnation、Profile、bucket、channel 或 domain**。完整 scope
是 grant 的额度边界，leaf counter identity 是历史费用的所有权边界，二者不互换。

Shard grant 使用现有 primary aggregate，覆盖该 Route 上全部 Target 与无 Target 的
共享 metadata/system 费用。共享 source-local 费用保守地占用该 shard 的 tenant cut，
不从 tenant cap 中扣除后再向别处借容量。TENANT_SHARD 仍只镜像无 Target 的 SHARD
counter，绝不是所有 tenant-target 的额外 rollup。Tenant mirror 用于归属核对/投影；
不因镜像比 primary 小而放宽 primary Target/shard 上限。

不同 Source Shard 的静态 grant 总和继续受 tenant hard policy 约束。本文没有增加跨
Worker 瞬时共享额度；同一个物理 Target 跨 shard 的发送仍共用既定物理 request/byte
pool。Policy authority 必须维持主设计 §18.2 的 shrink-before-increase、donor excess
占用与 recipient placement reserve，不把本地对象合法解码当作全租户容量证明。

### 10.2 TargetQuotaTotal

为避免新 incarnation 再获得一份 full cap，每个 Target 在 Source Shard 内另存一个
跨 incarnation 的 primary total，预留 **NV type 29 / meta tag 16（十六进制）**：

```text
key = 16 01 | 02 | sourceShard[20] | tenantRoutingScope[32] | targetId[32]
```

Key 固定 87 bytes；`02` 是 Target scope 分支。Shard scope 的 suffix 分支为 `01`，但
不会为它分配 total record，Shard 总额沿用 NV 27 aggregate。完整 key、source 与 tenant
必须同时校验。Total 的 exact fields：

| field | 含义 |
|---:|---|
| 1 | schema=1 |
| 2 | 完整 TargetQuotaScope，必须含 Target |
| 3 | 完整 TargetQuotaUsage，各 accounting incarnation 的 TARGET primary usage 之和 |
| 4 | 非零 raw uint64 local total revision |
| 5 | 完整 TargetQuotaMutation |
| 6 | `nereus-delay-target-quota-total\0` + fields 1–5 的 digest |

总额是已有 primary counter 的派生视图，**不再加到 shard aggregate**；tenant mirror
不进入它的求和。旧 attempt、retained payload/result、保护中的费用保留旧 leaf identity，
同时持续占用这个稳定 scope 的上限。不会因新 generation 或新 accounting incarnation
从 grant 视图中消失。

整个 Target 的 `targets <= 1`，`executionDomains <= 64`，51–55 仍只能归无 Target 的
Shard 费用；strict-domain 与 accounting-incarnation 使用 checked 总计。Queue rotation
必须在同一个 delta 中把旧 incarnation 的 queue ownership 计数降为 0，才给新 incarnation
计 1；旧 protected 费用及 incarnation 自身仍保留。Domain 也须有独立身份保护和唯一
计数来源，不能给每个 incarnation 再分配 64 个 slot。该计数约束不替代 §6 尚待冻结的
真实 allocation/retirement 证明。

首次 total revision=1，之后每个改变该 Target primary leaf 的 mutation 精确 +1，即使
incarnation 间转移的净 usage 为零，也记录其新的 last-touch stamp。没有 primary leaf
变化时不读写 total；mirror-only 和 SHARD-only mutation 不更新它。Local total revision
不大于 aggregate revision；每个 primary leaf revision 不大于其 total revision。所有
last-touch source、raw source sequence、local ordinal 及完整 metadata/digest 须按 §3 相容。Total 还必须逐维覆盖
每个 primary leaf，且被 shard aggregate 逐维覆盖；stamp 相容不能掩盖父视图少计费用。
全零 total 可以记录
已排空状态；稳定 scope 后续再使用必须沿用已有 revision，不能将它误作可复活的旧 leaf。
Total 与最后的零 leaf tombstone 在本格式内保留，不能仅凭 zero usage 删除并重置 revision；
其最终受保护清退与 Route/F1 恢复边界一并办理。

### 10.3 同 batch 的有限 total delta 与恢复检查

`TargetQuotaTotalsDelta.prepare` 从已有 immutable `TargetQuotaDelta.changes` 派生需要
更新的 Target 集合，而不接受调用者另报一套 delta。显式 `maximumTouchedTargets > 0`；
先拒绝过量/跨 tenant，之后每个受影响 Target 恰好一次 point lookup。所有旧主贡献先减，
再加所有新主贡献，避免 Long.MAX_VALUE 附近的净零转移中间溢出。发现已有 leaf 缺少 total、
lookup scope 错误、source/revision 不符或 arithmetic 错误时拒绝，不走热路径扫描重建。

普通单 Target Schedule 的 quota 部分现在是：变化的 primary leaf、必要 tenant mirror、
一个 Target total 和 shard aggregate，均与业务/结果/source 同 batch。相比仅 leaf 的基础
规划增加一个固定 total write；不声称仍只有三条 quota 记录。旧新 incarnation 同时变化
时，可能多写 leaf，但仍只写该 Target 的一个 total；复杂度取决于 K，不取决于全集 L。
Bookkeeping 本身的费用与 mutation bytes 预算仍须按 §6 完成有限容量证明。

在相同 Store mutation guard 内运行 composite `requireCurrent`：先校验 leaf/aggregate/
Store sequence/source，再校验 total 的完整 prior bytes 或精确不存在。实际 WriteBatch
成功之后才能发布这两个 immutable plan；失败/结果不确定时遵循 §4，不能先改 Map。

`TargetQuotaTotalsDelta.audit` 仅在恢复/显式审计遍历全量 leaf 与 total，核对完整 scope 集合、
所有 incarnation primary sum、tenant/source/revision。缺失、重复、多余、漏掉旧 retained
费用均拒绝。必须先独立从真实业务账本重建并通过 `TargetQuotaDelta.audit`；从 leaf 求和
只能证明投影一致，不能证明叶子账本正确。零 total 与相应零 leaf 也必须纳入审计。

### 10.4 完整 grant artifact 与逻辑入口检查

`TargetQuotaGrant` schema 1 的 exact fields：

| field | 含义 |
|---:|---|
| 1 | schema=1 |
| 2 | 完整 TargetQuotaScope |
| 3 | 非零 grantId[32]，同 scope 的连续授权保持不变 |
| 4 | 非零 raw uint64 grant version |
| 5 | 完整 TargetQuotaAccounting |
| 6 | 完整 TargetQuotaUsage limit，包含四个新的 cardinality 上限 |
| 7 | 非零 raw uint64 tenant policy version |
| 8 | 非零 tenant policy canonical hash[32] |
| 9 | `nereus-delay-target-quota-grant\0` + fields 1–8 的 digest |

Target branch 的 limit 同样约束 targets<=1、domains<=64、51–55 为零；Shard branch
允许其完整范围。零 limit 合法，表示停止新增而保留排空。首次 version=1，后续 exact
scope/grantId 不变且 checked +1；policy version 不回退，同 version 的 policy hash
必须一致。原始 uint64 可跨 signed 边界，全一位值不能再递增。新 grant 的计量 artifact
只约束新工作，旧 ledger 按自己冻结的 artifact 保留费用，不能以新常数重算历史费用。
§16 进一步约束已有 allocation 的普通 Target grant 更新：必须保留原 accounting artifact；
更换 artifact 需要独立受控轮换配方，不能靠一次普通 grant 更新完成。

该 artifact 自身没有单独 NV/meta key，也没有接入旧 PUBLISH_QUOTA_GRANT branch；
旧 17 维 `QuotaGrantRef` 不变。§11 的新 branch 与 NV 30 source 激活投影完整携带该
artifact、prior grant、ControlRef 和 source stamp。C4 实现真实 authority 后端、可信
Route/policy 解析和 guarded apply。仅 `requireSuccessor`、digest 或 decoder 均不能发布
额度，不能证明静态 cuts 总和或授权新 cardinality。

`TargetQuotaGrantGate.evaluate` 固定以下纯逻辑策略：

- FIRST_SCHEDULE、PREPARE、DLQ_REPLAY 在去重与完整业务检查之后，按 shard primary
  aggregate 和跨 incarnation Target total 做逐维 growth 检查。两个当前 grant 的计量
  artifact 必须与新工作完整 artifact 字节一致。返回 SHARD_LIMIT/TARGET_LIMIT 后仍按
  Source Position 记录确定性拒绝；拒绝记录使用已预留的控制/结果容量。
- Reservation commit/expire、Cancel、Reschedule、Claim/revoke、Admission、definitive
  failure、UNKNOWN、Outcome、terminal、retained release、old-attempt drain 均属于已有
  工作；经过完整 scope/历史 total 检查后返回 EXISTING_WORK_DRAIN，不用下调后的逻辑
  grant 阻断它们。逻辑 execution/retained 费用的合法阶段转换可以增加某一维。
- EXISTING_WORK_DRAIN 只说明本次不被 logical grant 下调阻断。真实既有 ledger、frozen
  attempt reserve、Outcome/system-writer reserve、target execution permit、物理/zombie
  pool 与合法状态转换必须各自通过；它不是发送或删除 permit。调用端不得将 first-seen
  ingress 重标成既有工作，也不能用此纯策略代替签名、激活和 ledger ownership。

以上 codec/纯规划/逻辑分支的专项验证不宣称实际 Store 原子性、Broker quota、生产
activation 或恢复正确性；这些仍由 C4/D/E 与对应证据完成。

## 11. 认证 grant control 与 source 激活契约

### 11.1 完整前后 grant 的新 Control 分支

`PUBLISH_TARGET_QUOTA_GRANT = 18` 是独立 ControlOperationKind；旧 branch 14 的
17 维 QuotaGrantRef 和旧 reader 保持原义。RBAC 延续 quota publication 的
PLATFORM_OPERATOR 要求，仍须匹配受认证 actor、role-set、resource-scope hash 和
完整 resource scope proof；Platform 角色本身不授予任意租户资源权限。

`TargetQuotaGrantControlRequest` schema 1 的 exact fields：

| field | 含义 |
|---:|---|
| 1 | schema=1 |
| 2 | 完整 next TargetQuotaGrant |
| 3 | 可选完整 prior TargetQuotaGrant；仅首次 version=1 缺省 |
| 4 | 可选完整既有 QuotaTransferPlanRef |

Next 对 prior 执行 §10 的 exact scope/grantId/version/policy successor 规则。
不能以 prior version/hash 标量代替完整旧 artifact，也不能省略更新前值。TransferRef
的四个字段为独立 parent plan 的 operationId、requestHash、tenantPolicyVersion、planHash；
两个 hash 在此 branch 都必须非零，policy version 必须等于 next grant 的版本引用。
Parent plan operationId 不能等于本次 publication operationId，避免自引用请求。无 transfer
ref 只表示不属于已有转移计划，不表示省略 tenant cut 或 physical reservation 检查。

PreparedControlOperation 必须只有一个 SHARD target，index=0，完整 ShardSubject 与
next.scope.sourceShard 相同，expectedMutationId/hash 成对存在。Target quota scope 留在
完整 request 内，不复用旧 QUOTA_GRANT target branch，不跨多个 Source Shard 建立一个
本地原子更新的假象。多 Shard 的收缩/转移仍由受信 parent plan 分步推进。

Request 外层 oneof field=18；requestHash 延用 PreparedControlOperation 的既有域、
operation kind 与 lp32(完整 outer request) 公式。先生成无自引用的 body，再计算 mutation
ID/hash，最后将其放入 signed prepared target 并注册；canonical body 不含自身预期 ID/hash。

### 11.2 新 ApplyShardControl kind 17

`TargetQuotaGrantControlBody` exact fields：1 完整 ShardSubject；2 type=APPLY_SHARD_CONTROL=1；
3 非负 retryUntil；10 完整 ControlRef；11 controlKind=17；12 next grant 的 raw uint64
version；13 semanticHash[32]；15 ControlPayload，其唯一 oneof field=17，内容是完整
TargetQuotaGrantControlRequest。**Field 14 始终缺省**：完整 prior 及其 raw uint64 version
已在 field 15 的 signed request 内唯一编码，不改变旧外层 expected-prior scalar 的语义。

Semantic hash 为 `SHA-256("nereus-delay-target-quota-control\0" || u16be(17) ||
request.canonicalBytes)`。Logical identity 延用 `ControlRef.logicalOperationIdentity(17)`；
System Mutation hash、ID、signature domains 和 source framing 不变。ControlRef 必须
绑定此 request 的 hash、非零 operationId 和唯一 target index 0，body 的 Shard/retry
必须与外层 signed mutation 一致，semanticVersion 必须等于完整 next grant version。

ControlSystemMutationFactory 和 ControlTargetMutationBinding 已支持此独立分支并检查
request/body/ref/target/expected mutation 的逐字关联。旧 ApplyShardControlBody、默认
source semantic reader 和活动 Lane Store 仍拒绝 kind 17；C4 的 Target source reader
须从新格式 body 自行导出 logical identity 后完整验证 envelope，不能信任调用方报出的 ID。
旧 reader 的拒绝不是新 Target writer 已激活的证明。

### 11.3 有 source 的完整激活记录

`TargetQuotaGrantActivation` schema 1，预留 **NV 30 / meta tag 17（十六进制）**：

```text
17 01 | scopeKind:u8 | sourceShard[20] | tenantRoutingScope[32] | [targetId[32]]
```

ScopeKind=1 为 shard（key 55 bytes），2 为 Target（key 87 bytes）。Key/value/source/tenant
同时校验。Value exact fields：

| field | 含义 |
|---:|---|
| 1 | schema=1 |
| 2 | 完整 TargetQuotaGrantControlRequest，含 next、可选 prior 与 transfer ref |
| 3 | 完整 ControlRef |
| 4 | 完整 TargetQuotaMutation |
| 5 | accepted systemMutationId[32] |
| 6 | accepted systemMutationHash[32] |
| 7 | 可选完整 OPEN TargetQuotaIncarnation 首次分配快照；§16 规定 presence 与来源 |
| 8 | `nereus-delay-target-quota-grant-activation\0` + fields 1–7（仅存在字段）的 digest |

Field 4 的 sequence 是本次 Store mutation sequence，source 是首次实际接受的完整
SourcePosition，mutationDigest 为 `SHA-256(SystemMutation.canonicalEnvelope())`，
覆盖完整签名、author 和 signing-key version；不含外层 NDL1 frame header/CRC。
这个完整字节摘要不能被 field 6 的 semantic mutationHash 替代。同一语义 body 换 signing
key 重签可以保持 SystemMutation ID/hash，却不能重写第一次接受的 envelope/source stamp。

Field 5 还须按完整 Shard、ControlRef.logicalIdentity(17) 和 field 6 重新导出核对。Grant
version 不大于 Store sequence；全 raw uint64 范围保留。Value 只包含 prior **grant artifact**，
不递归嵌入 prior activation，因此历史长度不随更新次数增长。编码 bound 由至多两个完整
grant、有限 TransferRef/ControlRef、至多一个完整 OPEN allocation snapshot、两份完整有界
SourcePosition 与固定 hash 字段相加。Shard branch 也按相同保守 activation 槽位预留。
独立向量覆盖 Target/Shard 两个最大分支、raw version/policy 全一位值和 1 MiB Pulsar source。

### 11.4 首应用校验、权威快照与同 batch 发布

`TargetQuotaGrantControlVerifier` 的顺序固定如下：

1. 调用端先处理 source replay、SystemMutation/Control 去重，保留首次结果与 source。
   本 verifier 没有 dedupe shortcut；重复/更旧 source 或不匹配 prior 均不能生成第二次激活。
2. 检查新 operation/type、完整 source/body/request/ControlRef、signed retry window；
   source timestamp 取 Broker 已认证时间，不使用重放时 wall clock。已登记 operation 的
   registration retry deadline 不替代它自己的 source mutation retryUntil。
3. 从 source-protected key authority 解析 prepared 和 mutation 两层签名所需的 key。
   两层签名均验证；signed author 必须逐字匹配 registered author。恢复可用受保护的
   historical key，不能任意换成 current key。Unproven absence/transient error 应抛出并
   停止该位置；null 只能表示权威确认缺失的 key，不能表示网络超时。
4. 验证受认证 actor/roles/resource scope 和完整 scope proof，读取精确注册的 prepared
   bytes，核对登记的唯一 target 及 expected mutation ID/hash。仅 caller 自签对象不够。
5. Route authority 核对 immutable tenantRoutingScope 与完整物理 source resource。
   本地 View 包含 current activation、aggregate、必要 Target total、Store sequence/source
   和冻结 recovery lineage；prior origin 的 lineage 必须一致。
   完整 prior grant 必须与 current activation 逐字相等；首次申请必须确实不存在旧激活。
6. View 中各 grant/accounting stamp 不得超出 Store source/sequence；任意两条 stamp 的
   source 顺序与 source sequence 顺序必须一致；同位置完整 source metadata 一致，
   local ordinal 决定其先后，ordinal 相同时完整 mutation digest 也须一致。
   Total 必须满足 §10 的层级覆盖关系。计算 checked next Store sequence，拒绝耗尽。
7. 按 §16 检查首次 Target allocation 的 absence/费用或 existing origin 保留与 artifact，
   调用强制 CapacityAuthority，传入**完整 Control body（含 ControlRef）**、精确 View、
   实际 source 与可空首次 allocation。成功才产生 immutable Change(before, after)。

CapacityAuthority 是 C4 需要实现的受信后端契约，不是已存在的生产证明。它必须解析
完整、source-protected tenant policy（版本与 canonical hash 必须匹配 grant）以及当前
static grant/physical placement 集合，并证明：

- Shard cuts 的 `sum(max(effectiveGrant, grandfatheredUsage))` 逐维不超过 tenant hard
  policy；Target grant 始终受同一 Source Shard cut 限制，不能把 Target 与 shard grant
  重复计入静态 cut 总和。
- 初始、增加、减少、零 grant 均对应精确注册的 ControlRef/request 与 frozen scope；
  新 allocation 的 non-borrowable physical reservation 已绑定，不能在线借用其他 shard
  当时看起来空闲的资源。旧 source/key/policy 证据按恢复保护窗口保留。
- TransferRef 必须解析到完整 immutable parent plan，匹配 operation/request/plan hash、
  tenant policy、完整 old/new grant sets 及本 publication 的归属。只携一个 ref 不够。
- Donor shrink/hold markers 先 source 生效；超出新 grant 的 usage 继续占 donor 和 tenant
  envelope。源端 GRANT_SHRINK_DRAINED 须重查完整 counter digest/source/usage；所有 donor
  已排空且 recipient physical placement 已预留后才增加，维持每 tenant policy 单 plan，
  increase 后只按该 plan roll forward。未经这些证明不能释放 donor 的容量。

上列规则沿用主设计 §18.2；本批没有创建代替实际 policy/placement/transfer 后端的
无条件默认实现。测试中的允许/拒绝回调用于校验调用边界，不能作为生产 CapacityAuthority。
所有权限、Route、key、registration 和 capacity snapshot 必须在 Owner/Store/source
guarded commit 内仍有效；C4 后端需以版本/CAS/受保护 reservation 保持这个条件。

`Change.requireCurrent` 在实际 Store guard 内复核完整 before grant/aggregate/total bytes、
精确不存在、Store source/sequence。该 activation 必须与本次 quota bookkeeping、Control/
SystemMutation result 和 source 在同一个 WriteBatch 提交；成功后才发布内存当前 grant。
外部 authority 拒绝、transient exception 或 fatal Error 都不会返回可提交 Change；不能
据此推进 source 或把异常吞成成功。写结果不确定时恢复 Store，禁止先改 current grant。

下调 grant 不重写 counters、旧冻结 artifact 或历史 charges，不直接释放已有 physical/
retained obligation；新入口/既有工作仍遵循 §10.4。实际 release、完整账本 owner 与
bookkeeping 源继续由本 B4 剩余契约和 C4 的原子装配完成，不能因本地激活对象存在而提前回收。

2026-10-14实际开发输入边界：可信部署provider负责从真实完整分配域加载并认证原
policy/grant/absence/独立usage/counter cut、exclusive physical reservation及parent原
完整内容/hash/child/source证据，并保留原版本与保护。static部署清单只有确实代表
完整域、原受信版本及排他保留且可在commit证明仍有效时才能成为该来源，普通caps
文件或Source transport receipt不能替代它；不假称已有某个tenant allocator服务。

`TargetQuotaCapacitySnapshot.collect`接原Source mutation与有限shards/grants/steps/bytes，
复制freeze其认证投影，核对完整member↔Shard cuts、原prior/View/Source、Target retained
totals在Shard usage内、逐维及cardinality的sum(max(grant,usage))和原policy、Target
limit在Shard cut内、真正reservation对同grant/allocation与physical demand/旧excess的
覆盖。parent投影复用其原ref和格式，不新编一个parent wire；检查完整old/new sets、
每scope exact prior→next child链/ControlRef、本publication归属和当前grant仍在计划
内。final计划只按其最终grant检查静态总额，中间实际cut继续保留grandfathered usage；
recipient增加及已发生increase后必须持有所有donor的原source-applied shrink/hold和
drained counter/source/usage证据。Target不再次计入tenant cuts，不在线借其它Shard容量。

私有构造Verified把同一snapshot装到原GrantControlVerifier和Source GrantControl，原
registration/双签名/actor/Route等权限继续独立必需。paired commit guard绑定原Source
位置和完整Source envelope digest，保持snapshot/revision/reservation与root原Owner/Store
guard至native提交；有live guard不允许释放。collection拒绝且cleanup失败时保留原
Held cleanup handle，无伪成功/默认absence。结构化image自身和digest不是认证证明；
Provider必须来自受信composition root，其原证据认证与完整域/物理保留不能由普通DTO
替代。当前只有具体验证/组合入口与编译；bounded actual collector、provider/root接线
及集中Source/恢复/容量验证尚未完成，不提升B4或生产authority。

同日Source preparation后续：capacity的exact local View发生planning前变化时，专有
ViewChanged分支证明尚无write，由原Source loop关闭旧operation hold并重新收集；
外部policy/version/reservation失效仍是实际失败。snapshot.close仅结束本次读取保护，
不是已激活grant/actual placement ownership的释放；这些仍由原Source drain/transfer
义务结束后释放。Source内容collector只接受该private Verified作为GrantControl容量
检查，原registration/作者/role/key和Owner/Store guard保持。具体原provider与完整
root仍待装配，该组合的集中验证未执行。

## 12. Accounting projection 自身的固定存储预留

### 12.1 唯一 root owner 与不可递归的费用

Counter/aggregate/total/grant activation 是计费投影，其编码含 usage、版本或历史 grant；
不通过“编码后再把长度加回自身 usage”求固定点。每个 Source Shard 的新格式 Store
只有一个 `TargetQuotaBookkeeping` 锚点，归属固定的 SHARD primary identity；其
accountingIncarnation 必须与 aggregate 的 shard accounting incarnation 一致。对应
TENANT_SHARD mirror 使用 Route 的 immutable tenantRoutingScope。

Root identity、完整 accounting artifact 和物理 source 身份在该 Store 格式生命周期
内冻结。后续 grant 更新不重定价这些已承诺的投影槽位；新增槽位也使用该 root 已冻结
的同一计量契约。新业务和 attempt 使用各自已接受的 accounting artifact。若改变
schema bundle、root incarnation 或 root 的计量规则，必须走 B6/F1 的受控格式转换，
普通 grant、重启或缺记录不构成重置锚点的许可。

锚点只承担下表列出的 accounting projection 元数据，不承担 Target 的 Message、
Reservation、Claim、attempt execution/payload 或普通结果/evidence 费用。它不会将
这些业务费用从 Target total 隐藏到 SHARD；业务记录的 owner 仍按 §9 和后续完整账本
规则确定。Root primary 与 tenant mirror 本身是两条不同的物理记录，分别占一个槽位；
**两条记录的总预留只通过 root primary 加入 aggregate 一次**。

| 投影记录 | 固定 key 预留 bytes | canonical typed payload 上限 | 唯一费用 owner |
|---|---:|---|---|
| Bookkeeping anchor（NV 31） | 22 | 本类 schema bound，含一个完整 mutation source | root SHARD；同额 tenant mirror |
| Shard aggregate（NV 27） | 22 | aggregate schema bound，含一个 source | root SHARD |
| 每条 primary 或 mirror counter（NV 26） | 103 | counter schema bound，含一个 source | root SHARD；包括全零退休 counter |
| 每条 Target total（NV 29） | 87 | total schema bound，含一个 source | root SHARD；包括 usage=0 的 total |
| 每条 Shard/Target grant activation（NV 30） | 87 | activation schema bound，含完整 OPEN origin 和两个 source | root SHARD；同 key 更新不分配第二槽位 |
| 每条 attempt budget（NV 28） | 34 | budget schema bound，至多两个 mutation source | budget.primaryIdentity / tenantIdentity，使用 budget 自己的冻结 artifact |

表内使用每类合法 key 的固定最大值，短 key 的余量不因 branch 切换而返还。预留已包含
该记录全部编码 bytes，不再叠加它的 actual record charge；普通 STATE/RESULT/SYSTEM/
EVIDENCE/WAL 的实际字节公式仍按 §7。Attempt budget 的记录预留在其 commitment/allocated
之外单独计一次，不能把预算记录本身再次放入它所覆盖的 allocated record 集合。

### 12.2 Source 身份决定的有限上限

所有表内 schema 上限沿用各 Java codec 的固定 `MAX_CANONICAL_BYTES`，其中全局
SourcePosition 上限替换为本 Route 的固定 `S`：

```text
Kafka S = 当前完整 canonical SourcePosition 长度 + (没有 leaderEpoch 时补 4 bytes)
Pulsar S = 当前完整 canonical SourcePosition 长度
payloadBound(type) = type.MAX_CANONICAL_BYTES - sourceCopies * globalSourceMaximum + sourceCopies * S
slotBytes(type) = keyBound(type) + payloadBound(type) + 12 + frozenRecordOverhead
```

Kafka cluster UTF-8、native topic UUID、Route Incarnation 和 partition 固定；offset、
time 和 epoch 都是固定宽度，始终为可选 epoch 预留空间。Pulsar resource incarnation、
完整 physical topic、partition 固定，ledger/entry/batch/time 同样固定宽度。`S` 不取
当前数值的 varint 长度，也不取字符数代替 UTF-8 字节数；后续记录必须属于相同完整
物理 source。改 topic、UUID/resource incarnation 或 tenant 不能沿用旧预留。

Protobuf 外层及嵌套长度前缀仍使用原 schema 的保守上限；不因 source 变短而低估前缀。
因此不需要给短 Kafka source 使用全局 1 MiB Pulsar topic 上限，也不会在 offset、epoch
或 revision 增长后要求额外向自己收费。上限依赖精确 schema bundle，未知 schema 必须
拒绝，不能套用旧值；C4 激活时证明 artifact 与运行的 codec bundle 一致。

锚点持有三个非负 long 数：`counterRecords >= 2`（含固定 root primary/mirror）、
`targetTotalRecords >= 0`、`grantActivationRecords >= 0`。Anchor 与 aggregate 各一条，
故 root 预留为：

```text
rootProjectionBytes = slotBytes(anchor) + slotBytes(aggregate)
                    + counterRecords * slotBytes(counter)
                    + targetTotalRecords * slotBytes(total)
                    + grantActivationRecords * slotBytes(activation)
```

所有乘加与 inventory 增减均 checked。先减真实删除、后加真实创建，允许接近 long
上限时合法净零变化；下溢、总和/乘积溢出、移除 root 对都失败，不饱和或隐式置零。
这些只产生 LOGICAL_STATE_BYTES（维度 3），不增加任何 payload/execution/cardinality，
也不冒充 RocksDB/RSS/WAL/temp 物理池证明。后者和控制/结果预留仍由 C4/E6 同时约束。

独立 Kafka `kfk` 样本 `S=65`、recordOverhead=32 时，anchor/aggregate/counter/total/
activation/budget 槽位分别为 565/1328/1518/1482/3872/2798 bytes。初始 root 的两个
counter、anchor 和 aggregate 共 4929 bytes。它们是有限逻辑预留，不是磁盘测量值。
Counter/aggregate/total 的上限各含 11 bytes 可选 local ordinal；source-only 投影
使用 `MAX_SOURCE_CANONICAL_BYTES`，不额外保留不允许出现的 ordinal。

### 12.3 Anchor wire 与记录生命周期

`TargetQuotaBookkeeping` schema 1，预留 **NV 31 / meta tag 18（十六进制）**；key：
`18 01 | sourceShard[20]`，共 22 bytes。Value exact fields：

| field | 内容 |
|---:|---|
| 1 | schema=1 |
| 2 | 完整 SHARD TargetQuotaIdentity，冻结 root owner/incarnation |
| 3 | 非零 tenantRoutingScope[32] |
| 4 | 完整冻结 TargetQuotaAccounting |
| 5 | counterRecords，非负范围且至少 2 |
| 6 | targetTotalRecords，非负 long |
| 7 | grantActivationRecords，非负 long |
| 8 | 非零 raw uint64 local revision |
| 9 | 完整 TargetQuotaMutation |
| 10 | `nereus-delay-target-quota-bookkeeping\0` + fields 1–9 的 SHA-256 |

First allocation revision=1；只有 inventory 数量真实变化才推进本记录 revision 和 stamp。
未变更 inventory 不改写锚点。原地改 counter usage、升级同 key grant、预算 phase 变化
都不增加 projection 槽位。不同类别数量变化但总费用碰巧相等时，锚点仍更新，root
counter usage 未变则不改写 root counter；因此不要求 anchor 与 counter revision 相等。

首次格式激活必须有 source-bound authority 与足够 shard logical/physical 预留，在
同 batch 创建 anchor、root primary/mirror、aggregate 及该批其它投影。初始 inventory
按实际记录计算，不能先推进 source 后补写根。Root 对不能通过普通退休/GC 删除；
只在完整 Store 被受控停用、保护全部解除后由 B6/F1 处理。构造器不提供此权限。

退休 Target counter、usage=0 total 或 zero grant 只改变业务意义，其投影预留继续保留。
只有完整 source/Floor/catalog/pin/replay/query/retention 保护允许且实际记录删除成功，
才递减对应 inventory。更换 accounting incarnation 不覆盖旧记录或免除旧槽位。

Attempt budget 在 ADMITTED、UNKNOWN、RESOLVED_AWAITING_FLOOR、RETAINED、RELEASED
五阶段均持有同一固定记录预留。`effectiveCharge()==0` 只表示其内部 execution/reserve
已释放，不表示 NV 28 记录或所属 incarnation 可以删除。删除预算记录时必须覆盖它的
**最新** mutation（包括最后 RELEASED 更新），保证无 writer/attempt/重放/查询保护后，
与所属 Target/mirror counter 减额同批；最终删除前不向新 incarnation 转移该费用。

### 12.4 C4 原子接入与独立 inventory 审计

正常 mutation 只从实际 before/after WriteBatch 记录集计算 CREATE/DELETE。Value 更新
计数 delta=0，source replay/Command/SystemMutation 去重先返回首次结果，不能再分配。
将同类创建/删除合并后更新 anchor；root 投影预留差额进入 root primary/mirror，和其它
Target counter/total/aggregate 计划共享一次 source-ordered 原子 batch。Anchor 的完整
prior bytes、原记录存在/不存在和其它读集合须在同一 Owner/Store guard 内再验证，
外部 grant/释放权威须保持有效；成功提交后才发布内存。失败/未知提交走既有 Store 恢复。

已有 Target/incarnation 的普通 Schedule 不创建上述元数据，仍维持原四条 quota 写。
首次创建 Target counter 对与 total 时额外改变 anchor 和 root counter 对，共增加
三条 quota 元数据写；aggregate 仍共享一次，不新写第二份。这个数量由本次受影响
记录决定，与全部 Target/counter 数 L 无关。实际业务总写量和故障恢复由 C4/D/E 测量。

`requireRoot` 要求实际非 genesis aggregate 的 root incarnation、费用覆盖与 source/sequence
一致，同 source 还须完整 mutation digest 相同；允许 anchor/aggregate 各自独立更新。
`auditInventory` 仅在恢复/显式审计使用，输入该实际 aggregate 和解码的 counter、total、
activation 记录，包括退休与零 usage 记录；检查完整 source/tenant、重复 key、root 对存在、root
与 mirror 覆盖固定预留，并与锚点三个计数核对。它不能从锚点数字生成假枚举。还必须
调用独立业务 ledger 重建和 aggregate/source/sequence 审计；inventory 数相符不证明
业务 usage、source 顺序或完整 Store 恢复正确。本批没有生产 inventory reader、原子
writer 或受保护删除实现。其余业务记录 owner、payload/identity 保护与 incarnation
分配/退休仍按 B4 原验收闭合，不以本锚点代替。


## 13. 唯一 Message payload owner

`TargetQuotaPayloadOwner` schema 1，预留 **NV 32 / meta tag 19（十六进制）**，key：
`19 01 | DelayMessageId[41]`，共 43 bytes。每个 Message identity 只有一个 owner，不包含
current generation、PublishAttemptId 或 Profile。现有 DLQ replay 沿用 Message ID 并推进
generation；payload 费用不能随 replay、Claim、Admission 或每个旧 attempt 复制。

### 13.1 冻结身份与完整字段

| field | exact 内容 |
|---:|---|
| 1 | schema=1 |
| 2 | 完整 DelayMessageId[41] |
| 3 | 完整原始 TARGET primary identity，包含原 accounting incarnation/Shard/Target |
| 4 | 非零已认证 tenantRoutingScope[32] |
| 5 | 完整冻结 TargetQuotaAccounting artifact |
| 6 | 原始完整 TargetScheduleBinding 的非零 digest[32] |
| 7 | kind：INLINE=1、OBJECT=2 |
| 8 | 非负 payload length，OBJECT 上限 Long.MAX_VALUE；INLINE 上限 16 MiB |
| 9 | payload SHA-256[32]；这是内容摘要，不把全零值当成缺失标记 |
| 10 | OBJECT 必填非零 reservationId[32]；INLINE absent |
| 11 | OBJECT 必填非零 objectStoreProfileHash[32]；INLINE absent |
| 12 | 可选完整 committed PayloadReference（wire version=2），四个身份 component 各至多 1 MiB |
| 13 | phase：RESERVED=1、ACTIVE=2、RETAINED=3、RELEASED=4 |
| 14 | 非零 raw uint64 local revision；不得超过完整 mutation sequence，耗尽拒绝 |
| 15 | 完整 TargetQuotaMutation，保留 source 与精确已接受 body 的 digest |
| 16 | 非零冻结 recoveryLineage[16] |
| 17 | RELEASED 必填非零 releaseFloorDigest[32]，其它 phase absent |
| 18 | `nereus-delay-target-quota-payload-owner\0` + fields 1–17 的 SHA-256 |

字段 presence、wire type、版本/枚举、排序、digest 与重编码必须全部匹配。Owner 只能是
TARGET；Message、owner、mutation 的 Shard 相同。Store decoder 另验证完整 key 与
已认证 tenant；codec 不由 tenant hash 或 source DTO 推导授权。Kind/phase 使用显式
wire number，不依赖 Java enum ordinal。最大 schema envelope 同时包含完整有界 Source
与完整 object reference；独立 Python 的最大样本只证明结构/编码上界，不证明实际已
认证过的 binding、物理 grant 或可执行 mutation trace。

第一次 Schedule 从完整 binding 的 inline bytes 计算长度/SHA，或保留完整 committed
object identity。第一次 Prepare 从完整 Prepare body 取得预期长度/SHA/Profile；
reservationId 必须由真实已认证 Prepare/receipt authority 提供。两者必须与 allocation
stamp 的**完整 binding source bytes**相同，不能只比 offset。Factory 之前 C4 仍须执行
source/Command 去重、tenant/grant 检查、ReservationReceipt/commit proof 及 Store
存在性检查。Decoder 或 factory 返回对象不是一次已经完成的资源分配。

`requireInitialBinding` 重验原始 Message/Target/incarnation、完整 binding digest、
Prepare 意图或实际 Schedule payload；binding source 不晚于 owner 最新 source，相同
位置必须连 epoch/timestamp 等完整元数据也相同。Prepare 的 reservationId 另由实际
receipt 验证。`requireMessagePayload` 要求 Message ID/Target、长度、inline SHA 或完整
object reference 一致；RESERVED、RELEASED 和未提交 object 不可伪装成可读取 Message。
它单独验证 payload 身份，当前 generation/state/执行与 grant 权限由实际 committer 检查。

### 13.2 费用、转换与存量保护

| phase / 动作 | payload 费用 | 必须保持的条件 |
|---|---|---|
| INLINE/已提交 OBJECT Schedule → ACTIVE | 1/2：一条 active message + 冻结 bytes | 原始完整 binding/commit proof 已认证 |
| Prepare → RESERVED | 5/6：一条 reservation + 冻结 bytes | 无 committed reference，真实 reservation 归属 |
| RESERVED commit → ACTIVE | 释放 5/6，增加 1/2 | 完整 reference 的 length/SHA/reservation/Profile 精确匹配 |
| ACTIVE 或 RESERVED → RETAINED | 释放原 bucket，增加 4 | terminal/expire 的真实 source 与业务 ledger 支持；未提交对象仍按预留量保守持有 |
| RETAINED DLQ replay → ACTIVE | 释放 4，增加 1/2 | 必须存在原 inline 或完整 committed object；未提交过期 reservation 不可 replay |
| RETAINED → RELEASED | 释放 4 | 最新引用/写入者、Floor、retention 和实际删除权威全部允许 |

RELEASED 不可重入其它阶段。所有转换要求同一物理 Source 的 source position 与 raw
sequence 严格前进，并独立递增 owner revision。转换后的完整 owner 交给强制
`TransitionAuthority` 验证；异常包括 fatal Error 原样传播，不返回成功 next。生产
没有默认 allow/no-op authority。此接口要求完整已接受 source body 与真实 before/after
ledger、grant、保护状态，且检查在同一 Store guard 到 commit 期间仍有效；测试回调
不是生产 authority backend。一次恢复解码不允许跳过完整账本验证后直接使用费用。

Payload owner **不含 inline 副本**，仅持有其长度/摘要；object 持有完整不可变身份。
其 NV record 单独按 STATE 维度 3 计一次实际
`key length + canonical owner length + 12 + frozen recordOverhead`。它不嵌入 usage，
没有递归计量。Owner 每次只在 payload 生命周期转换时写入，Claim/Admission/Reschedule
不改它；attempt 的执行 7/8 和 reserve 继续由独立 budget 持有。零 bytes 的 ACTIVE
仍占一条 message；零 bytes RETAINED 仍有 owner record 费用。

原 Target/accounting incarnation、tenant 和 artifact 跨 generation 冻结，不能因
DLQ replay、Profile/grant 更新或当前 Message locator 使用新 incarnation 而重定价、
重新获得 payload cap。Tenant mirror 与原 primary 同额，aggregate/跨 incarnation
Target total 只计 primary。当前 generation 的 attempt 使用其自己的冻结预算。该 helper
不授权 retarget/migration 或免除新 DLQ ingress grant；C4/B6 必须证明合法代际关联。

### 13.3 Release、记录删除与容量边界

Payload release 的 Floor lineage 必须匹配；完整 applied Source 与 sequence 覆盖
owner **最新** mutation，两者相对顺序一致，同位置还须完整 bytes 相同。Floor 又必须
严格早于本次 release source/sequence。除此以外，真实 authority 须在提交期间证明
latest payload references、所有 generation 的旧 attempt/writer、catalog ancestry、
query/replay/retention、pins 及实际 provider/Store 删除完成或有等效权威证明。只覆盖
owner mutation 的 Floor 不能替代仍在引用 payload 的其它账本的保护证明。

RELEASED 后 owner NV record 继续计 STATE，直到其最新 RELEASED mutation 及所有身份/
重放保护也允许真实删除，再与原 owner/mirror/total/aggregate 减额同批。不能用
`payloadCharge()==0` 提前退休 accounting incarnation 或丢失 dedupe/旧 source 义务。
初始 binding 验证是现存账本核对入口，不要求已受保护删除的初始 binding 永久重建；
其删除仍须满足自身的身份/重放保护，保留 owner 的 accounting 与 release proof。

现有 Message 与原始 Schedule binding 可能保存 literal inline bytes，source/结果/
evidence 也可能保留 payload 内容。这些已编码副本继续按各自唯一 record/WAL 类计费，
不能成为 RELEASED 后未重新授权的 payload fetch/replay 来源。Release 关闭应用 payload
读取/重放权并完成实际 primary Message/provider 清理，不表示所有历史证据 bytes 已
物理抹除。不得把 Message payload 替换成伪造空 bytes 绕过身份或存储计量。

Commit 增加完整 object reference、后续 source/revision/Floor 变长，会增加 owner record
费用。首次 Schedule/Prepare 必须为已承诺后续动作保留足够 metadata/physical/outcome
容量，grant 下调不能卡死存量 commit/terminal。完整有限 reserve sizing、其它业务记录
owner/实际 before-after ledger、tenant/domain unique cardinality、incarnation 分配/退休与
legacy handover 仍在 B4 §6 中闭合。本批没有把这些设计缺口交给 C4 临时猜测；C4 负责
冻结契约后的真实 authority backend、原子写、独立恢复与受保护删除。


## 14. Message 家族的实际记录计费来源

`TargetQuotaMessageRecords` 将 §13 的冻结 payload owner 与已有完整 record decoder
连接。它不创建额外 key/NV schema，不替换活动 Lane reader；Store 适配层必须先按
预期 value type 验证完整 NV header/length/CRC，再把实际 key 和 canonical typed payload
交给对应入口。不得传入整帧后再加一次 12-byte NV overhead。

### 14.1 唯一 owner 与闭合角色

下表每条**实际持久记录**只占 STATE 维度 3，owner 为原 Message 的 TARGET primary、
原 tenant mirror 和完整冻结 accounting artifact；不由当前 locator incarnation/Profile
重新选择 artifact。共享 ORDER_STATE/queue、Claim、attempt、结果和控制记录不在本表内。

| 角色 | CF / NV | 实际 key 来源 | 完整校验来源 |
|---|---|---|---|
| PAYLOAD_OWNER | meta / 32 | `19 01 + MessageId`，43 bytes | key/Shard/tenant 与完整 owner canonical bytes 精确等于当前计费视图 |
| INITIAL_BINDING | id / 21 | `06 01 + initialBindingDigest`，34 bytes | 完整 retained Schedule/Prepare binding 及 §13 initial-binding 校验 |
| MESSAGE | id / 15 | `05 01 + MessageId`，43 bytes | 完整 key/Shard、Message/runtime、不可变 payload 与原 Target |
| DUE | timeline / 14 | 完整 ordinary work key，106/118 bytes | Message 当前 runtime 的全部 work bytes、eligibility、Source order token、locator |
| NATIVE | timeline / 14 | 完整 native work key，106/118 bytes | 与普通 work 同一完整 value，但必须确实具有 Native candidate |
| ORDERED | timeline / 14 | 完整 FIFO key，128/140 bytes | Message 的完整 FIFO work、ordering domain、原业务时间/source order |
| ORDER_HEAD | timeline / 14 | 完整 serviceable-head key，84 bytes | 实际 ORDER_STATE 的 OPEN/serviceable/no-barrier、Message/work 与未决 attempt 约束 |
| EXPIRY | timeline / 16 | 完整 expireAt/Target/Message/generation，87 bytes | 完整 locator/expireAt 与当前非终态 Message 相符 |

DUE/ORDERED 的两种长度来自 Kafka/Pulsar 的完整 source-order token，不能截断后按较小
长度计费。Native 与 ordinary 即使 value bytes 相同，两个实际 key 各占一次 record 费用；
这是两个存储副本，不再增加 payload 1/2、5/6、4 或 execution 7/8。Generation runtime
嵌在 Message value 中，不另计一条不存在的独立 runtime record；head/barrier 嵌在共享
state 中也不由本 helper 再造一条费用。

Message 与 owner 必须来自同一 Source kind/Shard/完整物理资源，相同 source position
还须包含 timestamp/epoch 在内的 canonical bytes 相同。后续合法 Reschedule 可使用
更晚的 source，不能要求每次 Reschedule 都重写 payload owner；实际 accepted source/
Command/current binding/compatibility/grant 仍由 C4 完整权威校验。本表不以 payload
身份相同证明该 Message 的所有业务状态已被授权。

### 14.2 有界记录检查与 exact before/after

各入口返回不可由外部构造的 immutable Record，持有 role、CF、valueType、完整 key/
typed bytes、完整 owner 视图与（适用时）完整 Message 的 digest。费用只从已验证实际
bytes 计算 `key.length + typedPayload.length + 12 + frozenRecordOverhead`，拒绝溢出。
`requireStored` 可再次比较实际 CF/type/key/typed bytes；其检查与 owner、Message、共享
ORDER_STATE、Source/Owner/Store read set 必须在真实原子提交的 guard 内保持有效。

`total` 只对同一个 exact owner/Message 视图下的**已提供子集**求和。固定硬上限为
6 条：owner、initial binding、Message、Expiry 各至多一条，再加 DUE+NATIVE 或
ORDERED+ORDER_HEAD 两条。调用者可以声明更小上限，不能放大为任意 list；先检查条数，
再拒绝重复 `(CF,key)`、混合 owner phase/revision/artifact 或混合前后 Message 版本。
同一个 key 只计一次；不同 key 的真实副本分别计费。空子集返回零，但**不证明 Store
不存在其它记录**。这一上限仅覆盖本表同一视图，不是全部 source mutation 的写量上限。

C4 必须从同一 Store view 的实际 before 记录和实际拟提交 after WriteBatch 取得集合，
分别验完整 bytes 后，先减全部 before 贡献，再加全部 after 贡献，与已冻结 counter/
total/aggregate delta 同批。不能把旧、新同 key 的 Record 混放在一个 total 中，也不能
因 helper 没收到某条记录而推断它已删除。Owner 相位变化但 record 未删除时，要按新的
完整 owner bytes 保留它的 STATE 费用。实际 payload ownership 由 §13 另算一次。

| 原 §9 动作 | 本表实际 before/after 来源 | 仍须另外覆盖的账本 |
|---|---|---|
| 首次 Schedule/Prepare | 新 owner/initial binding；Schedule 的 Message 与实际存在的 timeline/Expiry；Prepare 尚无 Message | source/Command 去重、Receipt、grant/registry 分配、结果及未来容量预留 |
| reservation commit/expire | owner phase/full bytes 与实际新增 Message/索引；过期未提交 reservation 不伪造 Message | commit proof/provider、reservation/GC 记录和 retained 保护 |
| Reschedule | 同一 Message key 的完整 value 差额，实际旧/新 work key 与需要变化的 Expiry | source 业务有效性、Claim 撤销、结果与控制记录 |
| Claim/revoke/Admission | Message 当前 work 分支及实际删除/重建的 work 索引；稳定 Expiry 不凭 runtime revision 重写 | exact Claim 7/8、Claim record、attempt budget/reserve/Admission/Journal |
| failure/UNKNOWN/Outcome | Message/runtime、实际 retry work 与仍存在的索引；未变化的 owner 不额外分配 | 所有旧 attempt 的预算、完整结果/evidence/WAL/physical 义务 |
| Cancel/terminal | 实际移除 timeline/Expiry、保留 terminal Message 及转换后的 owner record | Claim/旧 attempt、terminal/GC/query/source 保护与结果 |
| DLQ replay | 同一 Message key 的新 generation 与实际新 work/Expiry；原 payload owner 不重定价 | 当前新 ingress grant、完整绑定/代际来源与旧 attempt |
| retained release/record GC | RELEASED owner 仍收费；真实删除 Message/binding/owner 时才减各条 STATE | §13 完整 Floor、引用/写入者/查询保护、实际 provider/Store 删除、身份退休 |

未应用 source 的重复处理先由真实 Result/SourceAdvance 账本 dedupe；不能再次构造一套
CREATE 费用。一般原地 rewrite 按真实 canonical before/after 长度差额计量，费用没有
“每次摸到 record 再加一次”的规则。恢复时 C4 必须枚举真实记录、验证本表关联并独立
重建所有其它业务账本；本 helper 不能给 partial list 签发完整恢复或完整 quota 证明。

本批独立向量重用完整既有 record corpus，并由 Python 计算 key/typed-payload digest/
STATE 长度；这些是结构与计量证据，不声称该测试拼接已有真实 source/Route/grant 授权。
剩余共享 identity/queue/domain/control 与 Claim/result 等 owner、完整 reserve sizing、
unique cardinality、incarnation lifecycle 和 legacy handover 继续按 §6 闭合。C4 真实
读集合、原子写、完整恢复和受保护删除仍是后续必要实现，B4 保持 IN_PROGRESS。


## 15. Accounting incarnation 的来源、唯一计数与退休

`TargetQuotaIncarnation` 固定一个 source-derived primary owner 的完整 origin，以及
一次不可逆 ingress drain。预留 **NV 33 / meta tag 1a（十六进制）**，没有 tenant
副本 descriptor；tenant counter 只镜像费用和局部 queue/domain 归属，incarnation 数
始终为零。该类不自动执行分配、轮换、删除或 Store 激活；完整真实 authority 仍必需。

### 15.1 确定性 ID 与闭合记录

每次**实际首次分配**使用以下 canonical protobuf 输入：1 schema=1；2 完整不含
incarnation 的 TargetQuotaScope；3 完整 TargetQuotaAccounting；4 非零 lineage[16]；
5 完整 allocation TargetQuotaMutation（raw sequence、完整 physical SourcePosition、
精确已接受 Command/SystemMutation bytes 的 digest）。ID 是
`SHA256("nereus-delay-target-quota-incarnation-id\0" + input)` 的前 16 bytes。
全零结果失败关闭，不随机重试或增加隐式 nonce。Descriptor 的 full identity 必须能由
保留的完整输入重新计算；仅给出相同短 ID 不证明同一个 origin。

Key 沿用 primary counter identity 的完整 suffix，换为独立 tag：
`1a 01 | primaryKind[1] | sourceShard[20] | accountingIncarnation[16] | [TargetId[32]]`。
SHARD kind=3/key=39 bytes，TARGET kind=1/key=71 bytes；拒绝 mirror kind。

| field | exact 内容 |
|---:|---|
| 1 | schema=1 |
| 2 | 完整 source-derived primary TargetQuotaIdentity |
| 3 | 已认证非零 tenantRoutingScope[32] |
| 4 | 完整冻结 accounting artifact |
| 5 | 完整首次 allocation mutation |
| 6 | 非零冻结 recoveryLineage[16] |
| 7 | 可选完整 drain mutation；absent=OPEN，present=DRAINING |
| 8 | `nereus-delay-target-quota-incarnation\0` + fields 1–7 的 SHA-256 |

Drain 必须在同一物理 Source 上严格晚于 allocation（position 与 raw sequence 都前进）。
没有冗余 phase/revision 字段：该 descriptor 只分配一次、drain 一次；重复 source 先走
实际 dedupe，不能再构造 OPEN 或重复 drain。未知/缺失/重复/错序字段、key/Shard/tenant、
派生 identity、版本、digest 或非 canonical 编码均拒绝。解码同时检查可计费的固定
record envelope，溢出发生在 allocation authority 被调用之前。

正常 Schedule/Prepare/DLQ ingress 从**当前已认证 Queue/Store registry 指向的完整
existing descriptor**取得 owner；不能每来一个 Command 就用它的新 source 再派生
一个 ID。第一次分配的 StateAuthority 必须检查完整已接受 source body、实际 prior
不存在、counter tombstone 不存在、当前 grant/accounting、registry 和容量 reservation。
同 ID/full origin 已存在时按实际 Source/Result 去重；短 ID 冲突、已退休 counter 或
不同 origin 占据该 ID 时失败关闭，不能覆盖或复活。Lineage、物理 Source/tenant 与
root artifact 的变更不能由这个 factory 授权，仍走 B6/F1 的受控格式边界。

Allocation 还必须具有非循环的 source 顺序：需要新 incarnation 的 membership/channel
注册或任何已签名绑定只能引用**已在前序 source action 分配并返回的 ID**。不能用
已经包含该新 ID 的注册 body（或尚未确定的 Broker offset）反过来求自己的 ID。独立
首次 Target allocation 的前序 grant request、持久 origin 和 read-set 检查现由 §16
规定；root bootstrap、轮换/handover 与实际 Result/apply 仍由后续 B4/B6/C4 source
配方和后端完成。StateAuthority 必须检查这条真实前置关系，DTO/factory 不代替后端。

当前 `TargetQueueState.requireSuccessorOf` 不允许修改 accounting incarnation；普通
原地演进继续复用它。本批没有绕过该规则提供热轮换。原设计的 Queue/accounting
轮换 source 协议、保护中的 legacy owner handover 与新 Store bootstrap/activation
仍须在 B4/B6 剩余设计中闭合，不能把“可派生新 ID”当作允许它进入当前队列的证明。

### 15.2 记录费用与唯一 cardinality 来源

Descriptor 为自身持有固定 STATE 预留和一个 accounting incarnation，不把自身 usage
嵌入编码。令 S 为 §12 的 immutable physical Source bound（Kafka 包括可选 epoch）：

```text
descriptorPayloadBound = MAX_CANONICAL_BYTES - 2 * globalSourceMaximum + 2 * S
descriptorStateBytes = actualKeyLength + descriptorPayloadBound + 12 + frozenRecordOverhead
ownContribution = (STATE=descriptorStateBytes, targets=0, domains=0, strictDomains=0, incarnations=1)
```

两个 source 槽位覆盖 allocation 与未来 drain，OPEN/DRAINING 的承诺相同；artifact、
完整 physical Source 与 lineage 冻结。已关闭 ingress 不等于费用减少；不因改 Profile/
grant/cap 自动重定价或分配新 origin。Descriptor 的 tenant contribution 只有同额 STATE，
incarnation=0；没有新的 root inventory 类，因为此条记录由自身 primary 支付，已有
counter/total 槽位仍按 §12 由 root 付费。

| 实际记录 | 唯一 cardinality 贡献 | STATE 费用与 owner |
|---|---|---|
| Incarnation descriptor | accountingIncarnations=1；mirror=0 | 上述固定 envelope，归自身原 primary |
| 当前持久 QueueState | targets=1；executionDomains=ACTIVE+DRAINING 槽位数 | 完整实际 key/typed bytes，归 queue 指向的完整 descriptor |
| 每条持久 OrderState | strictOrderDomains=1 | 完整实际 key/typed bytes，归 state 保留的完整 descriptor |

QueueState 为 PAUSED/CLOSED 仍有 Target 身份；DRAINING 槽位仍计数，只有实际进入
VACANT 才释放该执行域计数。VACANT 保留 slot generation 历史，由 QueueState record
费用覆盖。OrderState 即使 CLOSED/empty 仍占 ordering-domain identity，不能因没有
serviceable head 或无当前 Message 而漏计；真实受保护删除后才释放。共享 state 内嵌
head/barrier 不额外造一条 domain 费用。每条 record 的 incarnation contribution 为零，
只有 descriptor 贡献那个唯一的 1，再与其它业务费用相加生成 primary counter。

Queue 入口验证完整 key/physical Target、已激活 domain 上限与 descriptor Target/inc；
严格域入口验证完整 key/Target/inc/Source Shard。CLOSED retained OrderState 可继续
独立计费，但不因此获得 live queue 服务权限。未通过完整 source/control/Store guard
不得把原 state 的 accounting 字段改成新 ID 转移费用；合法受保护替换按真实 before
全减、after 全加处理，并保留原 Target total 和 Source aggregate 的守恒。

这些是 **Source Shard 内**实际唯一 key 的贡献来源，不是按每个 Message、Profile、
channel 或 incarnation 再遍历一遍 domain。相同物理 Target 跨 Source Shard 的全租户
切分/保守计数、租户 hard policy 与任何受控 reallocation 继续由完整 grant/control
契约校验；本 helper 不伪造一个跨 Worker 实时去重总数。正常 mutation 仅处理实际变化
的 Queue/OrderState 点记录；完整恢复才枚举全部实际 key 并独立求和。

### 15.3 Ingress drain 与保留归属

`requireNewIngress` 要求 descriptor OPEN 且完整 accepted accounting artifact 一致；
DRAINING 不接受新的 Schedule/Prepare/DLQ ingress。它不替代实际 queue/control/grant
准入，也不阻断已承诺工作的 Claim/Admission/Outcome、保留写入或旧 attempt 排空。
`requirePayloadOwner`/`requireAttemptBudget` 在 OPEN/DRAINING 均验证完整 primary、
tenant、accounting、lineage 与 source 不早于 allocation；同位置须完整 mutation 一致。
另一个 origin 即使 Target、tenant、grant scope 相同，也不能承接旧费用或释放旧预算。

Drain 的强制 StateAuthority 收到完整 prior/next，须验证真实 source/control 与 Store
读集合，并持续有效到原子提交；异常和 fatal Error 原样传播。没有生产 allow/no-op
实现。Grant 下调与新 ingress 停止都不能丢弃存量 payload/attempt/record 义务。

### 15.4 最终退休与 Counter tombstone

`requireRetirable` 只允许 DRAINING，并要求实际 primary counter usage **恰好**等于
其 descriptor ownContribution、actual tenant mirror 恰好等于 tenantContribution。
因此 Queue/strict-domain、其它记录、retained payload、旧 attempt、结果/evidence 或
任何其它正费用都必须先排空。零 counter 也不能代替这个 before 状态，提前清零后再
删除 descriptor 属于错误。Counter 的完整 source/sequence 不得早于或矛盾于 allocation。

完整 bookkeeping root/aggregate 必须相容，覆盖 root 与 retiring descriptor 的最低
费用及两个 primary incarnation；counter revision/source 须属于实际 aggregate。当前
Store root 自身禁止在活动 Store 内退休，其最后清退仍是 B6/F1/F3 的整个 Store 保护
边界。不能用另造 root DTO 绕过实际 Store read-set 和 authority。

Floor lineage 必须相同，完整 applied Source/sequence 覆盖 descriptor 最新 drain 以及
primary/mirror 各自**最新** mutation，二者相对顺序一致；同位置还须完整 source metadata
一致。删除 source 必须严格晚于该 Floor 和当前 aggregate source。最后强制
RetirementAuthority 验证**独立真实 ledger**、所有零费用但仍有效的引用、旧 source
replay/dedupe、全部 writer、catalog/checkpoint ancestry、pins、查询/保留与实际删除
条件；counter 数字或 Floor DTO 单独不授权退休。检查在完整 Store guard 到 commit
期间必须持续有效，helper 不执行删除或提前发布内存。

批准后实际同批删除 descriptor、扣除其固定 STATE 与唯一 incarnation，primary/mirror
变为零并保留 §10 的 counter tombstone；Target total 和 aggregate 同批更新。Counter/
total 记录本身仍占 §12 root 槽位，不递减其 inventory、不重置 revision、也不复活已退休
identity。删除 descriptor 的完整原 bytes、实际 counters/root/aggregate、SourceAdvance
和必要 Result 必须参与该原子批次。未来 source 只能通过新的真实分配产生另一个 origin。

本批冻结上述结构、计量与受保护退休检查，并不宣称实际 Source 控制后端、完整 ledger
重建或 Store 删除已实现。B4 还需完整业务 reserve、其它共享 identity/control/Claim/
result 等 owner、轮换/legacy handover source 配方及原 §17.3 最终绑定；C4/D/E/F 的真实
原子恢复、Broker、受控迁移与旧路径清退继续保留。


## 16. 首次 Target grant 的前序分配契约

### 16.1 无循环的来源与完整持久结果

复用 §11 的已注册、已签名 `PUBLISH_TARGET_QUOTA_GRANT=18` / Apply kind 17。
Request 的完整 scope/grant/accounting 不含待分配 incarnation ID，故可在 membership/
channel 注册之前先应用。首次实际接受的 signed envelope、完整 Broker SourcePosition、
本 Store 的下一 mutation sequence 和受保护 recovery lineage 一起组成 §15 分配输入。
不从后续含该 ID 的注册请求反推 ID，也不使用随机本地值、current config 或重试时的新签名。

`TargetQuotaGrantActivation` field 7 保留完整 **OPEN 历史 allocation snapshot**，field 8
改为 activation digest。该 schema 仍处于尚未接受、未启用 Target writer 的 Draft 1；
旧七字段布局不再由此 draft decoder 接受，未增加兼容读回退，也未修改活动 Lane NV reader。
OPEN snapshot 的 bound 为 descriptor MAX 减去一个 optional drain field 的完整上限。

Snapshot 不是当前可调度状态。后续 grant 更新保留它的完整 bytes，不随 descriptor drain/
retirement 改写；实际 NV 33 descriptor、queue/control/grant/registry 共同决定新 ingress。
已退休 origin 不能因 snapshot 仍 OPEN 或 grant 恢复为正值而重建、复活。历史指针与 grant
的结果/保留保护由 C4 与后续受控轮换继续实现，不能作为本批已实现 Broker/Result 后端。

### 16.2 首次分配、零额度与更新

- SHARD grant 不携带 allocation，不在本路径创建 Store root；root bootstrap 仍归 B6/C4。
- Target 从未分配且 next.limit 全零时，记录 deny-only activation，allocation 缺省。
  不因此创建 Target total/descriptor/counter；已有未知 total 不授权后续补造 origin。
- Target 没有 prior allocation 且 next.limit 非零时，必须证明当前 Target total 缺省。
  创建一次 source-derived descriptor candidate；其固定 STATE 和 incarnation=1 必须先能
  被 next grant 逐维容纳，再调用强制 capacity authority。正 payload limit 但 STATE=0，
  或足够 STATE 但 incarnation limit=0，均不能分配。异常/算术溢出不产生成功计划。
- 后续更新逐字保留 prior allocation，包含 down-to-zero 和再次 increase；不创建新候选，
  不修改 descriptor、不转移旧费用。Next 或已知 prior 非零时 snapshot 不得缺省。
  Frozen accounting artifact 不同则在 capacity 前拒绝。
- 完整 snapshot 必须是同一 Target scope/accounting 的 OPEN origin；allocation source/
  sequence 不晚于激活，顺序一致，同位置完整 mutation 相同。首次 grant 的 origin 必须
  就是本次 mutation；prior 为非零 grant 时 origin 必须严格早于本次更新。

### 16.3 Read set、容量和实际原子义务

Verifier View 显式持有 assigned nonzero recoveryLineage[16]，防御复制并纳入提交前 exact
read-set 对比；prior allocation lineage 必须与之逐字一致。该 lineage 来自实际 Store/
Manifest 的受保护元数据，不能由调用者猜测或由 decoder 当作 authority。

原签名、角色、资源、注册、Route、exact prior 和严格 source 前进检查全部先于 capacity。
`CapacityAuthority` 收到完整 body/view/source 以及可空 proposed allocation；非空仅代表
本次首次 Target 分配，空代表本次没有 descriptor 创建。后端必须在实际 Store guard 中
证明 descriptor/primary/mirror absent、root/grant/tenant policy 和静态 cuts、物理 placement、
完整控制/结果预留，并持续有效到原子提交。已有回调失败仍原样传播，没有生产 no-op 后端。

真实首次分配同批写 activation、NV 33 descriptor、primary/mirror、Target total、root
inventory/charges、aggregate、必要 Result 与 SourceAdvance；不得先发布候选 ID 给后续
membership/channel 注册。只有完整 durable source 结果被认证读取后才能引用 ID，重试
必须返回首个结果。`Change.after().allocation()` 是待提交计划，不能当作已提交结果。
实际 Result 查询/发布、dedupe、权限保留、完整账本重建和断电恢复仍由 C4/D/E 实现。

Activation 槽位现在固定预留当前 mutation 加原 allocation mutation 两份 Route-bounded
Source；保留整个 OPEN origin 的完整 accounting/identity/lineage/hash，长度不随 grant
更新次数增长。Root 只计一条 activation 槽位；NV 33 descriptor 自己仍按 §15 两 Source
槽位付费，不将嵌入的历史快照当作第二个 descriptor 或第二次 incarnation 计数。

本批完成首次 Target grant 分配计划与持久编码的契约，不完成 root bootstrap、accounting
轮换、Queue legacy handover、其它 record owners、完整 reserve sizing 或原 §17.3 的全部
验收绑定。B4 保持 IN_PROGRESS，C4 实际 atomic apply/authority、D/E Broker 恢复和 F
受保护迁移/旧路径清退继续保留。


## 17. Target metadata 的固定归属与实际记录计费

`TargetQuotaMetadataRecords` 为下面十类现有 META 记录生成完整贡献与有限 read set。
它不新增 NV/tag/CF、重复持久 payload，也不修改活动 Lane reader/writer。费用来自通过
现有完整 decoder、物理 identity、Source Shard、tenant 与 incarnation 校验的 key/value。

### 17.1 两类不可互换的归属

没有 incarnation 字段的共享 Target metadata，固定使用 §16 **首次 Target allocation**
的 owner。入口同时要求实际当前 grant activation、完整 allocation descriptor 与 physical
identity；origin identity、allocation mutation、lineage、tenant、冻结 accounting 必须逐字
相等。允许 descriptor 已 DRAINING，禁止使用同一 Target 的另一个 incarnation。
初始 deny-only grant 没有 origin，不能为共享 metadata 指定一个未发布的 owner。

该 first allocation 是共享记录的终身来源，不是“当前 queue 的 owner”别名。普通 grant
更新、down-to-zero/up、domain/channel/profile 变化均不能搬走旧费用。未来受控 rotation
仍须保留这条历史 allocation 关联；若要退休首次 descriptor，所有归属于它的共享记录及
零费用但有效的引用也必须满足 §15 的完整 ledger/reference/writer/retention 条件。不能
改写 activation origin 或重建 identity 来跳过保护；这不提前定义 B6 的轮换控制协议。

已经携带 incarnation 的 queue/order/channel/Native scope，使用其记录中的完整 Target/
Source Shard/incarnation 对应 descriptor。Native snapshot 使用完整所引用 scope 的
incarnation，不能仅凭 snapshot digest 或 current queue 推断 owner。所有记录按各自
owner 的冻结 accounting artifact 计费，保留态与 DRAINING 不自动释放费用。

| 记录 | NV / META key | 唯一 owner | 贡献与校验 |
|---|---|---|---|
| physical identity | 13 / `0b 01 + TargetId` | first allocation | 完整 canonical physical tuple 解码并重新导出 TargetId |
| dispatch compatibility | 18 / `0c 01 + digest` | first allocation | 完整 dispatch 与 physical identity 投影一致 |
| control scope | 19 / `0d 01 + digest` | first allocation | 完整 scope key/Target/Source Shard 一致 |
| membership grant | 22 / `0f 01 + digest` | first allocation | 完整 tenant、required/offered physical 投影；实际 activation source 严格晚于 allocation、同物理 source |
| membership policy | 23 / `10 01 + digest` | first allocation | 完整 tenant、offered physical 投影和 controls Source Shard |
| first membership closure | 41 / `1e 01 + grantRef` | first allocation | 完整首个 CLOSE body、source mutation stamp、recovery lineage；反查原 grant/Target 身份，后续 CLOSE 不覆盖 |
| queue | 12 / `09 01 + TargetId` | queue incarnation | 完整 queue/physical/Shard/activated slot bound；一个 Target、ACTIVE+DRAINING 执行域数 |
| strict order state | 17 / `0a 01 + TargetId + orderingDomain` | state incarnation | 完整 key/Target/Shard；一个 strict-domain，CLOSED 仍保留 |
| channel identity | 20 / `0e 01 + digest` | channel context incarnation | 完整含 credential lease 的 channel key/Shard/Target/incarnation |
| Native scope | 24 / `11 01 + digest` | scope incarnation | 完整 scope key/Shard/Target/incarnation |
| Native snapshot | 25 / `12 01 + snapshotDigest` | referenced scope incarnation | 完整 snapshot/scope/artifacts/cap/path/key/Shard 关系 |

每条实际 META record 只计一次 `STATE = key.length + payload.length + 12 + frozenOverhead`，
checked 算术拒绝溢出；包括嵌在自己 value 内的 lease/physical/policy 字段。其它资源维度
全零，dependency 不另加费用。独立存储的其它物理副本仍应各计一次；不是由“内容相同”
免除真实记录费用。除 queue 与 strict order state 的上述 cardinality，其余记录没有
Target/domain/strict-domain/incarnation 增量；descriptor 自身唯一 incarnation 仍只计一次。

### 17.2 有限的 exact read set

Immutable Record 保存完整原 key/type/payload、owner 和贡献。所有读都是 META 单点：
本记录、owner descriptor，以及适用的 current first-allocation grant、physical identity
或 referenced Native scope。相同 key 的相同完整依赖合并，不同 type/bytes 冲突拒绝。
每个 Record 固定最多 **4** 个点读：identity 3、其它共享记录 4、queue 3、order/channel/
Native scope 2、Native snapshot 3。它不持有、扫描或复制全 Target/counter 集合。

`requireCurrent(ReadView)` 对实际已有 before 视图重新读取**所有**这些 key，比对完整
NV type 和 canonical payload；不存在、type/bytes 改变或读异常均拒绝，fatal Error 继续
传播。Key、payload、Stored 暴露防御副本，Reader 不能修改待核对的 read set。Store adapter
必须先验证 NV envelope/CRC，再在同一 Owner/Store/Source guard 下提供真实 META 读取。

对于 insert 或修改后的 proposed after，factory 只派生贡献；不能对不存在的 after 调用
`requireCurrent` 并宣称已获提交许可。C4 仍须核对真实 before/absence、实际完整触及 key
集合、owner/权限/source read set，并把 metadata、counter/mirror/total/root/aggregate、
Result 和 SourceAdvance 同批提交。相同物理 key 在一次 delta 中只计一次；记录依赖
不意味着重复创建或重复收费。独立恢复须枚举实际记录，不能从贡献对象或 counter 自抄。

四点读是单记录 attribution 的结构上限，不是 A2/E6 的完整字节/时间/RSS envelope。
长 physical topic、多个 touched records、真实 authority 查询和 Outcome/system-writer
reserve 仍必须落在激活配置的完整预算内。该 helper 不验证当前发送权限、snapshot key
trust、credential live protection 或记录删除条件；完整业务/生命周期 authority 继续保留。

本批闭合上述十类 metadata 的唯一 owner、费用/cardinality 与完整点读依赖。Claim、
Result/SystemMutation/evidence、其它共享 Shard 记录和完整 reserve sizing、真实 source
bootstrap/rotation/handover、原 B4 最终验收绑定继续实施；B4 状态保持 IN_PROGRESS。


## 18. 本地 Claim 的独立 ordinal 与有限 quota plan

现有 DelayShard 的 reversible Claim/revoke 通过本地 WriteBatch 更新 Claim、Message、
INFLIGHT/READY 与 quota，不 append source，也不推进 source mutation sequence。
Target 不能要求每个此类操作都生成新 Broker SourcePosition；同样不能为了本地记账
而推进参与 incarnation ID 派生和 Recovery Floor 的 source sequence。

`TargetQuotaDelta.prepare` 继续是严格 source 入口。`prepareLocalClaim` 必须具有
现存非零 source sequence、完整 source frontier、既有 aggregate/counters、精确
operation digest、CLAIM/REVOKE kind 和显式 `LocalClaimAuthority`。在同一 source
frontier，ordinal 从上次 aggregate ordinal 精确 +1；若 source 已前进而 aggregate
尚未触及，新 frontier 的首次 local ordinal=1。后续 source 操作 ordinal=0，并严格
推进 source sequence/position。三个量均 raw uint64，耗尽拒绝，不回绕。

Counter、Target total、aggregate 的 revision 仍按各自真正的 quota 写入递增。
本地 plan 的 read guard 绑定完整 prior aggregate、变化 counter、Store source/sequence；
随后同 source 的另一 local commit 也使旧计划失效。Total plan 继续校验完整旧 total
并纳入同一 commit。Source 派生 allocation 只能接收 ordinal=0，不能受 local revision
或本地 Claim 次数影响。Claim 冷恢复与计费重建仍须 C4 独立账本证明。

局部入口最多四个变化 counter，只能是一个完整 Target/tenant 下的 primary/mirror
配对；每个 primary 与镜像具有相同 incarnation，逐维 delta 必须相同。既有 counter
不得缺失，不创建/退休 incarnation，不修改 Target/domain/strict cardinality。
只允许 STATE（维度 3）和 Claim execution（7/8）变化：恰好一个 primary execution
owner 在 CLAIM 时增加 1 个 Claim 和其正字节 charge，REVOKE 时扣除对应 1 个及负
字节 charge。第二对可只承担冻结 Message owner 的 STATE 差额，使跨 incarnation
的 Message 与 Claim 归属不必被强行合并。维度 1/2/4–6/9–15、reserve、payload 和
Outcome 不允许变化。每个失败/读异常/fatal Error 均传播；不返回已授权 plan。

这些代数条件不能证明 Claim 合法。必须调用的 `LocalClaimAuthority` 负责在实际
Owner epoch / Store incarnation / source guard 下验证 exact durable Claim 建立或
撤销、首次冻结 charge、完整 Message/index before/after、route tenant 和完整操作
canonical digest；读集与 authority 在 atomic local commit 前持续有效。Digest 的
实际构造、Target Claim record 格式、权限后端与原子写入仍由 C4 接入，不能将任意
32-byte 摘要或测试中的空回调当作运行权威。Admission、attempt、Outcome 或 source
Control 不能借此入口绕过 source 接受/去重；内存发布仍在确定提交后，不确定写入先恢复。

RecoveryFloorRef 没有 local ordinal。仅凭同 source sequence/position 无法证明它
包含该位置之后的本地 Claim，因此 `requireCoveredByFloor` 对 local stamp 要求
Floor 的 source sequence 与位置都严格更晚；同位置 source-only stamp 仍按完整
metadata 接受。Lineage/catalog/pins、当前引用/写入者、replay/query/retention 和
实际删除权威继续由调用者证明；较晚 Floor 也不能单独授权释放。

独立 Python local 向量覆盖固定 source 的 Claim、revoke 与下一 source 操作的完整
stamp/counter/mirror/aggregate bytes；bookkeeping 向量同步增加三个槽位上限。
既有 source-only stamp 和 incarnation ID bytes 不变。该批只完善 B4 的 local
accounting 契约与有限 planner；不表示 Target Claim/Result 格式、完整 reserve、
actual Store/runtime/recovery、真实 Broker 或迁移清退已经完成。


## 19. Claim 的冻结计费投影

`TargetQuotaClaimCharge` schema 1 预留 NV **34**；META key 为
`1b 01 | sourceShard[20] | Owner epoch raw uint64be[8] | ClaimId[32]`，固定 62 bytes。
它是一个真实 reversible Claim 的计费投影，业务 Claim 继续承担完整 precondition、
materialization、current runtime branch 与 Admission/Result 的语义义务。不能将旧
Lane ClaimRecord NV 9 当作 Target 格式，也不因读到本投影取得 Claim/SEND 权限。

| field | 含义 |
|---:|---|
| 1 | schema=1 |
| 2 | 非零 ClaimId[32]，由实际 Claim 身份规则产生 |
| 3 | 完整 TargetTimelineWorkRef，含原 locator、普通/Native sibling 资格、语义与实例 digest |
| 4 | 完整 TARGET primary quota identity，与 work 的 Shard/Target/accounting incarnation 一致 |
| 5 | 非零 tenantRoutingScope[32] |
| 6 | 完整冻结 TargetQuotaAccounting artifact |
| 7 | 完整 OwnerIdentity，canonical envelope 最多 4096 bytes，沿用 durable owner envelope 上限 |
| 8 | 非零 Store incarnation[16] |
| 9 | 非零 raw uint64 Claim sequence，独立于 source sequence 和 quota ordinal |
| 10 | 非负 claim deadline epoch milliseconds，不凭到期自行释放 |
| 11 | 首次冻结 execution bytes，正数且不超过 Long.MAX_VALUE |
| 12 | 实际完整 canonical 业务 Claim typed payload 的 SHA-256[32] |
| 13 | 建立本投影的完整 local TargetQuotaMutation，必须具有非零 local ordinal |
| 14 | 非零 recovery lineage[16] |
| 15 | `nereus-delay-target-quota-claim-charge\0` + fields 1–14 的 digest |

本地操作 digest 的 canonical 输入是实际完整业务 Claim/Message/index before/after
和旧 Owner/Store/source guard；不包含由它派生的新 quota stamp/projection bytes。
业务 Claim 也不嵌入本投影 digest，防止 claim digest 与 quota digest 相互递归。
字段 12 的真实格式解码、key/type/业务身份检查由实际 Claim authority 完成，不能用
任意摘要代替。完整 payload、work、accounting 和 source 的 codec 上限仍逐层检查，
外层未知字段、非 canonical、digest mismatch、超界/零身份均拒绝。

创建入口从实际 source-derived incarnation descriptor 取得完整 identity、tenant、
accounting 和 lineage；创建时 descriptor 最新 allocation/drain stamp 不得晚于 local
creation。核对历史投影时仅要求 allocation 不晚于创建，允许 descriptor 后来 drain。Work
必须保留相同 accounting incarnation。Descriptor 已 DRAINING 不自动禁止已承诺
工作的 Claim，但也不因此允许新的 ingress；真实业务与容量许可由强制 `Authority`
检查。`create` 在返回前调用 authority，要求同一个 Store guard 下 exact Claim/
projection key 不存在、Claim 原始执行 charge、Message/index before/after、grant、
当前 Owner/Store/source 以及业务 Claim 成立。没有 production 默认回调。

费用分为两个互不递归的向量：executionCharge 只占 7=1 与 8=冻结 bytes；recordCharge
只占 3=`key.length + canonicalPayload.length + 12 + frozenRecordOverhead`。
贡献是两者相加；tenant mirror 逐维相同但不再加入 aggregate primary sum。投影中
嵌入的 work/accounting/source 是本条实际 bytes，不再作为独立实体收费；实际业务
Claim 自己的物理 record 另计一次 STATE，不能漏掉或按摘要长度代替。该投影不增加
payload、attempt/reserve、Target/domain/strict cardinality 或另一份 Message owner。

本投影建立后不更新、不 reprice。它持续关联首次 Claim，即使 policy、grant、Owner
或当前 Message generation 已变化也不按新值扣账。`requireStored` 要求 actual key、
NV type 与完整 old payload 相同；实际读取以及 Claim/Message/index/descriptor 等
完整读集由 C4 在同一 view 捕获并于 commit 前校验。

本地撤销必须仍是相同完整 OwnerIdentity 和 Store incarnation，并使用严格后续
local stamp；实际业务只能在 reversible Claim 尚存且未 Admission 的条件下撤销。
Owner takeover 不能冒用普通本地 revoke，另走明确的恢复业务证明。Source consumption
（REVOKE、ADMISSION、SOURCE_RESULT）必须是 source-only 严格后续 stamp；它可以处理
旧 Owner 的 Claim，但仍须通过已接受 source、去重与 actual business authority。
两类路径都强制回调检查首次 charge、实际 Claim 消费/删除与其它义务。校验函数本身
不改变投影、不删除记录，也不立即释放逻辑或物理容量。

在确定同一 batch 删除 projection 与实际 Claim、更新 Message/索引/attempt 及
counter/mirror/total/aggregate 后，才能扣除该原始贡献；若有保留义务则继续持有或
按完整保留配方转移，deadline、Owner loss、UNKNOWN 或较晚 Floor 单独都不授权释放。
Admission 的新 attempt reserve/原 Claim execution 交接须同一 source commit，不能
走 local shortcut。未确定写入结果时先恢复，不能提前发布可用容量。

独立 Python 向量覆盖 ordinary、Native、strict-order 三种完整 work 的投影 bytes、
key、execution 与 STATE 费用。测试同时验证 source-derived owner、draining 处理、
Owner/Store/source 消费门槛、完整旧 bytes、authority/fatal 传播、编码与边界，以及
本投影贡献接入 §18 Claim/revoke delta 的守恒。该批冻结计费投影；完整业务 Target
Claim/Result 格式、authority 后端、所有业务 record owner/reserve sizing、实际
atomic Store/recovery 与原 B4 验收仍继续实施。


## 20. 首次逻辑结果与物理 POSITION 审计

`TargetResultRecord` schema 1 预留 NV **35**，存于 DEDUPE；旧 Lane DEDUPE tags 01–05
与 NV 1–4 不变。新格式复用完整 canonical CommandResult/SystemMutationResult 和
CommandDedupeRecord payload version 2，但将其冻结 owner 与首次 source 明确纳入外层。

| Kind / wire | 新 DEDUPE key | 唯一 record-byte 类 |
|---|---|---|
| COMMAND / 1 | `06 01 + CommandId[41]` | EVIDENCE，14/15 |
| RESULT / 2 | `07 01 + CommandId[41]` | RESULT，9/10 |
| SYSTEM / 3 | `08 01 + SystemMutationId[32]` | RESULT，9/10 |
| POSITION_COMMAND / 4 | `09 01 + 完整 canonical SourcePosition` | EVIDENCE，14/15 |
| POSITION_SYSTEM / 5 | 同上 | EVIDENCE，14/15 |
| POSITION_COMMAND_EXPIRED / 6 | 同上；无首结果的过期物理拒绝，见 §33 | EVIDENCE，14/15 |

表中 key 的加号表示字节拼接。三种 POSITION 使用同一物理 key，是闭合三选一；不能在
同一 source 位置同时接受 Command 和 System 分支。它不是第二份逻辑结果，也不
因名字包含 SystemMutation 就归 SYSTEM_MUTATION outbox（11/12）。COMMAND 虽保留
首次紧凑结果，整条实际记录只计 EVIDENCE 一次；单独 RESULT 记录再计自己的实际 bytes。

| field | 含义 |
|---:|---|
| 1 | schema=1 |
| 2 | 闭合 Kind 1–6 |
| 3 | 完整自路由 CommandId[41] 或非零 SystemMutationId[32] |
| 4 | 完整 primary quota identity，TARGET 或 SHARD；POSITION 必须 SHARD |
| 5 | 非零 tenantRoutingScope[32] |
| 6 | 完整冻结 TargetQuotaAccounting |
| 7 | 非零 recovery lineage[16] |
| 8 | 首次写入本条记录的完整 source-only TargetQuotaMutation，拒绝 local ordinal |
| 9 | 对应完整 canonical typed payload |
| 10 | RESULT/POSITION_COMMAND/POSITION_SYSTEM 必填原始逻辑记录的域 digest[32]；Kind 6 等其它分支 absent |
| 11 | 可选完整 OPEN allocation origin，仅成功分配控制的 SYSTEM 结果允许 |
| 12 | `nereus-delay-target-result-record\0` + fields 1–11（按实际存在）的 digest |

COMMAND payload 必须为 CommandDedupeRecord payload version 2，含完整 Client protocol tuple、非零
commandHash 与 CommandResult；Target reader 不接受其 legacy payload version 1。RESULT payload 为
CommandResult；SYSTEM payload 为 SystemMutationResult，ID 必须与外层相同，author
必须是其 mutation type 对应的闭合 AuthorIdentity。上述逻辑结果的原始 SourcePosition
必须与 field 8 完整相等，包括同 offset 的 metadata。Kind 4/5 POSITION payload 是 field 3
对应的原始 ID；Kind 6 使用 CommandDedupeRecord v2 与固定过期物理结果，详见 §33。

外层最多 12 fields；protocol tuple 最多 30 canonical bytes。Command evidence payload
最多 `100 + TargetSourcePosition.MAX_CANONICAL_BYTES`；SYSTEM author 上限为 1 MiB，
先限制外层单一 author branch 和最多四个内层字段，再调用闭合 decoder。完整 payload
有独立有限上限，外层还保守容纳 source stamp、accounting/owner 和一份完整 allocation。
这些是 schema ceiling；激活后的 whole-operation bytes/time/RSS/physical 预算可以且
通常需要更小。不存在、未知字段、非 canonical、超界或 digest mismatch 都拒绝。

### 20.1 冻结归属与真实 source 权威

创建从实际 source-derived descriptor 提取完整 identity/tenant/accounting/lineage；
其最新 allocation/drain stamp 不得领先本次 creation。读取历史结果只要求 allocation
不晚于首次创建，后续 descriptor drain 不改变费用。RESULT 完全沿用 COMMAND owner、
artifact 与 creation；不能在查询或重试时重新选择 current Target/owner。

CreationAuthority 必须根据实际已接受 source 与完整业务账本选择归属，不能按调用者
提供的 counter 数字猜测：关联已冻结 Claim/attempt 的 System 结果沿用对应 execution
owner；关联已有 Message 的命令结果沿用 payload owner；成功初次 Schedule/Prepare
沿用本批新建的 payload owner。未建立可归属业务身份的拒绝、共享 source/control
结果与物理 POSITION 使用受控的 Shard owner。相同逻辑 ID 的重复记录直接返回首个
结果，不执行一次新的 owner 选择；RESULT 的 owner 不独立变化。上述选择仍需 C4
的实际 source/body/budget/权限后端证明，构造器本身不授予该权威。

强制 CreationAuthority 同时验证 source signature/tuple/hash/route、CommandId 冲突
或 SystemMutation 去重、首次结果、精确 key absence/before、完整 read set，以及
必要的 Result/evidence/writer reserve。COMMAND 与 RESULT 可以在同一原子 proposal
建立，其 reference 由本批 exact proposal 和实际 absence 共同证明；不能把内存中
构造成功的记录视为已提交查询结果。所有检查在 Owner/Store/source guard 下持续至 commit。

### 20.2 后续物理重复仍有独立审计

RESULT field 10 精确引用 COMMAND；两者 ID、tenant、lineage、owner/artifact、mutation
与首次 outcome 全部一致。POSITION_COMMAND 引用 COMMAND，POSITION_SYSTEM 引用
SYSTEM；拒绝引用可较早 GC 的 RESULT 副本。完整首记录 digest、ID、Shard、tenant、
lineage 都要一致，首记录 source sequence/position 不晚于本次物理位置；相同位置
要求完整 mutation/digest 一致。跨位置时 source sequence 与位置顺序一致。

后续物理重复只追加新的 POSITION key 及其 Shard evidence 费用，保留首次逻辑记录
的 bytes/source/owner/费用。重放同一已应用物理位置只核对 existing POSITION 和原始
逻辑记录，不重复追加或收费。`requireFirst` 和 `requireStored` 分别校验引用与实际
key/NV type/full payload；完整 source/Command 去重、counter delta 与 SourceAdvance
原子写入仍由 C4 完成。本批的 50-position 测试验证格式与引用不改写首记录，不声称
已实现 Broker 重复处理或业务副作用的 exactly-once。

### 20.3 首次分配的可持久返回值

成功 APPLY_SHARD_CONTROL 的 SYSTEM 结果可以携带 field 11。它必须 APPLIED/OK、
origin OPEN、scope Shard/tenant/lineage 匹配，allocation mutation 与本结果首次 mutation
完全相等；后续 drain、其它 System 类型、拒绝结果或另一个 source 的 origin 都拒绝。
实际 quota grant kind、授权 scope、first nonzero allocation、完整原始 origin 与 signed
request 的关联仍由 CreationAuthority 对 §16 的实际 source proposal 校验。

因此，实际存储的首次分配结果可返回完整 source-derived origin，不依赖查询时当前
可变 descriptor 或重算 ID。Attachment 的 bytes 在本条 RESULT 费用内计算一次；
它不是第二条 descriptor，不新增 incarnation cardinality，也不重复 descriptor 的
独立存储 charge。必须等原子提交确定并经受保护 Result 读取后，才能将 origin 作为
后续 membership/channel 注册输入。当前 codec/返回值测试不替代这一 runtime 门槛。

### 20.4 计费、保留与删除

每条记录费用为该唯一类别的一个 count 和
`key.length + canonical outer payload.length + 12 + frozenRecordOverhead` bytes；
不再将嵌套结果、source 或 allocation 当成额外独立记录收费，不增加 payload、execution
或 Target/domain/incarnation 数。Tenant mirror 逐维映射同一事实，不加入第二次 primary sum。

记录不可变，没有定时自动释放或 reprice。删除检查要求同 lineage 的 Floor 覆盖该
记录的首次 source/stamp，并且 deletion 是严格晚于该 Floor 的 source-only mutation；
随后强制 DeletionAuthority 验证 retry/query/replay 窗口、closed fences、catalog/pins、
所有 surviving RESULT/POSITION/allocation 引用及实际删除。任何剩余引用、写入者或
未知写入状态都不能通过仅比较 Floor DTO 释放费用。验证函数不删除、不提前公布容量；
只有同一 protected batch 实际删记录并更新计费账本后才能减原 charge。

六组独立向量是不同合法结构场景（同位置 Command/System POSITION 为备选场景，
不是同一 ledger 的同时记录）。测试覆盖所有 Kind、allocation 返回值、50 次物理
位置推进、首记录不变、归属/引用/source 错误、失败/fatal 传播、编码边界和删除保护。
B4 继续完成其它 shared Shard/outbox/evidence record owners、完整 reserve/交接配方与
原验收；C4 真实 source authority、写集、查询/去重、独立恢复，以及 D/E/F 仍须实施。


## 21. 结果账本的独立恢复核对

`TargetResultLedgerAudit` 是完整 Target DEDUPE 06–09 namespace 的有限恢复 fold，
不在普通 source mutation、Claim 或 scheduler poll 中扫描。它从实际 canonical
结果记录和 META 1a descriptor 读取费用，不接受持久 counter 的 usage 作为重建输入。
输出仅为结果账本的各 primary/tenant contribution 与 primary 小计；其它 Message、
Claim、payload、descriptor、outbox 等账本仍需各自重建后参与最终 counter/total/
aggregate 全量相等核对。结果小计与 counter 部分相符不等于整库恢复通过。

调用输入包含已验证的 Shard/tenant scope、recovery lineage、Store source sequence
与完整 frontier，以及三个显式正上限：结果记录数、唯一 owner 数、结果与 descriptor
的 encoded bytes 总额。预算应在调用前由实际已激活恢复/资源契约验证；不能在耗尽后
丢弃剩余行或自行提高上限。encoded bytes 每条按 key + typed payload + 12 计入，
每个唯一 descriptor 只点读/计入一次；它不包含 SST、Java 对象或 RSS 放大证明。

扫描每条结果时验证完整 key/NV type/payload、Shard/tenant/lineage 与 source frontier；
任何重复 physical key 都拒绝。Owner 通过完整 identity 推导 META descriptor key，
最多点读一次，检查实际 key/type/canonical descriptor、冻结 accounting/tenant/
lineage，以及 allocation 和 latest drain 对 source frontier 的一致性。

记录及 owner 的 allocation/latest stamps 进入同一个 raw unsigned source sequence
历史表：相同 sequence 必须完整 stamp/digest 相同；按 sequence 排序后 SourcePosition
也须严格同向推进，不能在同一 offset 使用不同 sequence 或 metadata。结果事件另以
sequence 关联闭合 Command/System + logical ID：一个物理 source 不能同时归两个
逻辑事件；COMMAND/RESULT/首 POSITION 可以共同描述同一个事件。

扫描完成后，RESULT 与两个 POSITION 分支按实际 key 查找本次完整集合中的 COMMAND/
SYSTEM 首记录，再调用 §20 的 exact first-reference 校验；不因扫描顺序先后而拒绝
合法记录，也不因为少提供首记录而接受孤立引用。没有查询副本或已受控清理的 POSITION
本身不被强行补写；实际 namespace 完整性和保留合法性仍须完整 Store 权威证明。

费用从每条完整 record 的 frozen accounting 和唯一 record class 计算，checked
累加到 primary 与 tenant identity；primary 小计只加一次。Descriptor 是 attribution
依赖，其自身费用由 descriptor 账本计入，不在本 fold 重复收费。所有计数/字节限额、
算术、解码、引用、读取失败和 fatal Error 均在返回 Summary 前失败，不返回部分 PASS。

最后必须调用显式 `CompletenessAuthority`，证明四个 Target namespace 已在同一
实际 Store snapshot 中遍历完毕，META 依赖来自同一视图，且 Route/tenant/lineage/
source、Owner 与 Store incarnation 的 guard 有效。调用者给出的集合、空结果或一个
no-op 回调均不是这个权威的生产实现。发布恢复小计或合并全账本时仍须保持实际 guard；
当前没有通过本 helper 自动创建 Store scanner、恢复 aggregate 或放行 production。

独立向量新增四项：Target contribution、Shard contribution、primary subtotal 与
实际 encoded bytes；原六组 record bytes/key/charge 不变。测试覆盖反序遍历、缺失/
变更首记录、重复 key、同 source 事件冲突、descriptor/source/tenant/lineage 错误、
精确预算边界、读/完整性/fatal 失败和不可变输出。独立解码同时揭示并修正了 accounting
artifact 的对象同一性误用：相同 canonical artifact 现在按值比较，Claim 和结果的
冷读 owner 核对不再因解码创建不同对象而失败。

本批完善 B4 的结果账本重建契约，并修复已存在的 decoded-owner 比较缺陷。C4 仍须
实现实际完整 snapshot traversal/guard、跨所有账本的精确相等、恢复发布和故障验证；
B4 其它 owners/reserves/交接配方与原验收、A2/E6 资源证明及 D/E/F 均继续保留。


## 22. 实际 Store 提交后端与独立遍历

TargetStoreBackend 已将 quota/total 的精确 prior 校验接到真实 ShardStore 读取。
prepare 在同一 ReadView 和 BoundedReadBudget 内完成所有依赖读取、完整 business
before 比较及写集计量；不存在运行时全 counter 扫描。源 Shard/tenant 与 aggregate
accounting incarnation 精确绑定，非空 source 缺少 aggregate 必须失败。

普通 Edit 只能修改已注册 Target namespace/type，不能重写固定 Store metadata 或
由后端统一生成的 leaf/total/aggregate。完整 canonical 业务语义及费用来源仍须由
实际 mutation planner 与 CommitAuthority 证明，NV/type 校验本身不承担该证明。
每个 batch 精确累加 key + 完整 NV after（delete 只计 key）；这是 encoded-write
预算，RocksDB WAL/SST 放大、RSS 和总操作成本仍属 A2/E6。

commit 一次性消费绑定该 backend 的 Prepared，取得跨 native commit 有效的实际
CommitGuard，在同一 Store view 下写业务 + touched counter/mirror + affected
Target totals + aggregate。source 变更追加 META fixed 3/5；local Claim/revoke 不
改 source/sequence。失败不发布 in-memory 状态；native uncertain write 沿用 Store
已有重开 fence。调用者不得在 exception 后猜测成功或重试旧 Prepared。

实际结果审计遍历完整 DEDUPE [06,0a) 并要求 RANGE_END，同视图读取精确 owner。
结果数、结果/descriptor bytes 与共享读取 record/bytes/time 均有限。返回的
AuditedResults 是 backend 私有绑定对象；后续发布必须再次校验 ReadView/authority。
该实现完成 §21 的实际结果 traversal 子项，不能替代其它账本独立重建、全部精确
counter equality、Owner/Store 激活及故障恢复证明。首次 root/bootstrap 与完整 Claim/
outbox/shared owners、其它 mutation、C5 Worker 装配和 F 工具仍须继续实现。


## 23. Message 投影生成先于业务计费规划

TargetMessageStore 先从同一 Store view 的完整 Message before/after 自动生成
Message、live Expiry 和当前 ordinary/native/ORDERED work 的差集，再根据严格
OrderState/barrier 计算 serviceable head，最后更新受影响 TargetQueue heads。
AccountingPlanner 接收的是这份完整最终 business Edit 集合，包含各条完整 NV
before/after 和自动生成 queue/order/head 的实际 bytes。不能先按调用者原始 subset
计算费用，再由后端追加未计入的索引或 queue bytes。

固定 read/write/domain/message 上限共同约束规划；同 key 替换、删除再插入、跨
前缀工作变化均按 full before 精确合并。Claim/source 计费 stamp 的选择仍由实际
业务 planner 决定，source-only/local ordinal 规则不变。所有结果仍通过同一
TargetStoreBackend 原子提交；没有单独的 head 写或公平性写。

本批实现的是实际投影生成和提交连接，不是完整费用来源、grant/resource reserve、
root、Claim/attempt/outbox/共享账本和生产 authority 的完成。上述完整 planner 与
Worker 装配继续推进；开发 smoke 的空 quota updates/no-op guard 只验证投影事务
机制，禁止用它作为生产计费或授权实现。旧证据不认证新增路径。


## 24. 实际 before/after 计费装配与固定 inventory

TargetRecordAccounting 将本契约各 record helper 连接到实际 Store 双视图，逐条
验证 key/type/value 与完整冻结 attribution 依赖。它覆盖当前可写的 Message、
binding、timeline/Expiry、queue/order、共享 metadata、channel/native、descriptor、
payload owner、Claim charge、attempt budget、首次结果/physical audit。Grant
activation 的实际 type/key/source/first origin 会验证，其存储费用由 root fixed
inventory 承担；bookkeeping 本身由装配器生成，调用者不能自己提交未计费 root。

每条 primary contribution 的 cardinality 只进入 primary；tenant mirror 仅保留
相同资源量。Result 的 class、payload phase 的活跃/保留/已释放费用、Claim execution
和 attempt reserve/allocated/retained 费用继续遵守原契约，不能按最新 grant 重定价。
source assembler 使用实际 counter prior 减原贡献再加新贡献，不接受 caller 提供
任意 nextUsage 替代记录推导。同 key 替换必须保持冻结 owner/artifact，首次结果和
POSITION 不可变 bytes 不允许更新。真正创建/转态/删除权威仍属于业务 source 处理。

新增 leaf counter、Target total、grant activation 的记录数从实际存在/不存在读取
得出，变化同批进入 root inventory。首次 bootstrap 要求空 source、实际 root
descriptor 和无既有 touched business/counter；这只是有限局部检查，首次安装还须
完整受控 bootstrap/Store 权威。保留零 counter/total，当前 assembler 不提供这些
账本的物理退休。已有 root 或 total 缺失、费用不足、inventory 下溢/溢出均失败。

本地 Claim assembler 使用实际差集、恰好一条 Claim charge 与原四-counter上限；
新 charge 的 creation 必须等于本次 local stamp，revoke 必须删除原 charge 且
operation 是其严格后继。它不修改 bookkeeping inventory，不推进 source。实际
Claim 业务 record 与 Owner/Store 证明仍须接入 LocalClaimAuthority/CommitGuard，
不能以 charge projection 的存在替代 Claim 或 SEND 授权。

本批 source 真实 Store smoke 核对 bootstrap 的 4 counters/1 total、首次
COMMAND/RESULT/POSITION 后的 primary/mirror/aggregate 资源与 cardinality、无
inventory 变化时 root bytes 不变。测试 guard 是开发替身，不是 grant/签名/retire
证明。完整全类型/local/缺失/错配/故障/恢复、业务和 Worker 装配仍待实现或集中验证。


## 25. 持久业务 Claim 与费用原子对应

TargetClaimStore 通过 TargetMessageStore accounted 入口实际创建/删除业务 Claim，
TargetRecordAccounting 新增 INFLIGHT/NV36 STATE record charge。费用从同视图 META
ClaimCharge 的冻结 Target descriptor 取得；Claim ID/work/Owner/Store/sequence/
deadline/execution bytes/local stamp/业务 Claim SHA-256 全部相等。ClaimCharge 反向
点查业务 Claim 并检查同视图 Message.currentWork，费用不能作为孤立 ownership。

TargetLocalClaimAccounting 现在要求恰好一个业务 Claim 和一个 charge，CLAIM 只创建，
REVOKE 只删除；仍限制原四 counters、既有 allocation、不变 source/cardinality，以及
原允许的 STATE/execution 维度。实际头/Message/索引投影的 bytes 差额继续计费，root
inventory 不变。TargetClaimStore 拒绝改工作/Owner/Store 的本地撤销；source 消费
业务决策、物化后的 AttemptBudget 转移、生产 grant/permit 权威及全账本恢复仍未完成。

NV36/INFLIGHT04 的独立 vectors 和完整负例留待集中验证；本轮只做最小记录转态开发
检查，不把源码结构或一项检查作为真实 Store Claim、生产授权或恢复证明。


## 26. 实际 activation/total 的有界逻辑检查

TargetQuotaStoreGate 接收真实 assembler 的完整 Mutation，并从同一 Reader 读取
实际 root、Shard/Target activations 与 first allocation descriptors。再以实际
prior/next primary aggregate 和跨 incarnation Target total 运行原逻辑 grant 策略。
不读调用者 Map 代替 activation，不以单 leaf counter 绕过历史占用；镜像不重复计费。
普通业务不能同批改变其 grant，grant 更新必须经过单独的完整认证控制路径。

增长型拒绝区分 SHARD_LIMIT/TARGET_LIMIT 并保留准确 scope；new ingress 必须显式
传递实际已接受的计量 artifact，现有工作不因额度下降或变更当前 artifact 而重价。
Claim/revoke 自动使用 gate；有界 targets/business 数和所有额外点读共享原预算，
任何 grant/Store 变化均使 Prepared 失效。此 gate 不替代 source 业务角色校验、
first-seen/dedupe、费用所有权/原 reserve、签名/完整 grant 分配保护或物理权限。

Source 操作上界按实际调用分开计量，所有点读仍共享同一次操作的预算。

- 每轮组装读取两次固定 META 5 序号、一次 META 3 Source。只有最终进入
  backend.prepare 的投影再读一对前沿和复核当前账本。中间投影不预收这次复核。
  初始化时还须核空 bookkeeping 和每次缺失 aggregate 对应的空前沿，按未命中的
  实际键计费。固定前沿与 DEDUPE 的 POSITION 分开计算。
- 每次逻辑额度检查独立复读一对前沿、aggregate、变动 counter 和 Target total，
  再读 root descriptor 和 Shard、各受影响 Target 的 activation。命中时各复核一次
  aggregate，Target 还可能读首次分配 descriptor。未命中仍计一条记录及其键字节。
  上界覆盖命中情况、实际键值解码、规范比较与临时数组，不给本地 Claim 重加 Source 费用。
- 首次命令按实际提议、额度拒绝后的结果重组和有样本的 SLO 重组分别检查。拒绝
  新入口后的替代结果只归 Shard。命中原预约、严格拒绝、已有终态及 RELEASED
  等仅写结果的命令仍可能由一个 Target 支付 COMMAND 和 RESULT，无需新增队首。
  实际改变的到期、Admission、Outcome 及证据结算按各自检查计。未改变的到期、
  控制与重放仅按实有组装或最终复核计，不附加逻辑额度门。

已激活的导入存量可能有原 C 分配和完整 total，却没有普通 grant。此时只有相应 Store
已核实的本次业务可以按 EXISTING_WORK_DRAIN 结算。凭据只在本次有界 Reader 内生效，
绑定原 A 和 first/POS、实际绑定与 Native66、适用的 Native68、物理目标、dispatch、
控制、付款方及原 C 分配。最终计费仍须匹配本次操作和完整 stamp、原 Shard descriptor、
唯一原 Target 的 prior/next total、两级 aggregate 及对应 counter 和镜像。已存在的
grant 和首次分配沿原门校验。损坏、缺少实体、无原 total 或仅有操作标签均不授予资格。

- 对 A 后首次 Commit，只有命中真实导入的 RESERVED 预约并验证原分配、四份投影、
  绑定、原回执和全部关闭依据，才能按 RESERVATION_COMMIT 结算。成功与确定性
  证明拒绝均由原 Target 支付 COMMAND 和 RESULT，Shard 支付 POSITION。拒绝时
  预约和对象占用保持，外部授权读取不完整仍中止。未命中、历史 COMMITTED 及
  非迁移命令不能借此获得资格。
- Cancel 的适用范围见 §32。普通 Claim 先核实际可发送的 Message、队首、控制与域、
  费用及原授权。撤销从实库 Claim 和原 charge 重新取证，接管撤销另需原恢复授权。
  两者保留 LocalClaimAuthority，只递增同一 Source 前沿的本地 ordinal。
- 普通物化 v4 Admission 以实际 current Claim、slot、凭据、时窗及其签名决定为准。
  对应当前代的首次 Outcome 依实际 Admission first/POS、attempt budget、原发布义务、
  历史和对象付款方结算。UNKNOWN 仍受原保留义务和费用约束。原本地读取共用实际预算，
  Source 读取包络含原 C 付款依据和 Outcome 的新增历史读取。
- EXPIRE_GENERATION 使用独立的历史 Owner 签名与时间证据。初始 schema 2 绑定的
  导入对象按原 C 分配和完整计划摘要核对，后继对象按其实际变更位置核对。只有
  本次真实改变的合法终态能结算原存量。若仍持有可逆 Claim，同批去掉原执行费用。
  已关闭队列、在途义务等不改变消息的结果保留原判定及实际前置读预算。
- 该凭据不能替代物理准入、Owner、签发和 Source 保护。它不授予新入口、补发额度、
  未物化发送、Native、独立证据结算或提前释放资格。

一项实际 RocksDB 开发检查使用真实计费 bootstrap 和 activation/descriptor records，
证明 Target limit 拒绝不写结果、existing-work 策略分支可准备、后续 grant 变更使旧
计划拒绝且未写结果。activation/operation label/CommitGuard 是明确测试输入，该
检查不证明真实签名激活、Schedule/Outcome 语义、Claim 运行或生产 authority。
完整拒绝结果与 source 的原子提交，以及全部下调/迁移/多 Target/异常场景保留在集中
清单；新 gate 没有授予认证或完整实施状态。


## 27. 首次 grant/control 结果与 activation 同批计费

TargetQuotaGrantStore 使用实际 source/Store View 调用 grant control verifier，成功
时同时写新 allocation（仅首次非零 Target 分配）、activation、Shard-owned SYSTEM
及 POSITION。新 origin 完整附于首次成功结果，费用由原 RESULT/EVIDENCE 分类和
真实 record/accounting assembler 推导；固定 inventory 新槽位仍由 root 计费。
明确 verifier 拒绝只写 Shard-owned 首结果/physical audit 和对应账本/source，不能
留下 allocation 或 activation。更新 grant 不经普通 ingress gate 自我授权，完整
父级/tenant/transfer/physical reserve 权威由控制 provider 与 commit guard 证明。

内部语义拒绝使用私有标记和 typed Decision 分离；外部 authority 即使抛出相同
CommandResolutionException 类型也不持久化拒绝。损坏、无 root/原 descriptor、
重复逻辑/物理键、source 回退、预算/I/O 或 native write 失败不被吞掉。只在实际
commit 成功后返回结果，失败/UNKNOWN 不提前发布 grant 或容量。

最小开发检查执行真实 Ed25519 Prepared/Mutation 签名与内存精确注册、实际 RocksDB
root/bootstrap 和后续 grant batch，核对 allocation、SYSTEM/POSITION 引用和 source
stamp；验证外部容量失败无写、已有逻辑拒绝重执行、过期首次请求仅写拒绝结果。
容量和 CommitGuard 仍为测试替身，未证明生产保留/迁移/授权。物理重复审计、完整
root bootstrap/Source dispatcher/Worker、容量 provider 和 crash/recovery 留待实现
或集中验证；原 29 切片及 B4/C1/C4 状态保持未完成。


## 28. 物理重复的实际 POSITION-only 费用

TargetSystemReplayStore 使用真实 SYSTEM/POSITION 与 frozen descriptors 验证原结果，
后续物理位置仅写新 POSITION_SYSTEM，其 EVIDENCE bytes/record charge 进入原 Shard
owner/mirror/aggregate，source 同批推进。首 SYSTEM 的 RESULT 费用、allocation
attachment、Target total 和 activation 不重复写或收费；root inventory 保持原计数。
同一物理 source 的只读完成不推进 source/aggregate/revision，不产生 native batch。

源序、完整 metadata、sequence、envelope digest 和 first digest 都按实际 Store
检查。过期重复只派生该物理位置的拒绝响应，原 logical result 仍不可变；下一次同
位置重放验证相同 audit。缺 first/position/owner、未来 position、旧 source、错
lineage、分支竞争或 guard/view 失效均不能变成重复成功。Prepare 不返回发送权限。

最小 RocksDB 开发检查核对 native sequence 零增长、后续一次 exact POSITION fee、
首次 result/activation bytes 不变、过期重复/再放、陈旧只读 plan 和重复完成拒绝、
同位置重签 envelope 拒绝。guard/capacity 仍为测试替身，完整错误/故障/Broker 与生产
read/write authority 的证明留待集中验证，B4/C1/C4 继续 IN_PROGRESS。


## 29. 首条 SHARD grant 为完整 root 批次付费

空态初始化使用首条已认证 SHARD grant 的 source-derived root incarnation，与该
activation、SYSTEM/POSITION、root inventory、两个 root counters、aggregate、source
一批写入。初始 inventory 为 counters=2、totals=0、activations=1；只含一个 SHARD
incarnation 的 primary cardinality，tenant mirror 不重复计入 aggregate。SHARD
activation 及 SYSTEM 无 Target allocation attachment，原 NV/key/摘要格式不改变。

完整 batch 的实际费用必须被初始 SHARD grant 覆盖，包括 descriptor 的固定预留、
RESULT/EVIDENCE 费用与 root projection/activation 槽位。外部 StartAuthority 还须
批准同一 Store/lineage/source 起点和完整 logical/physical 资源；原 grant parent/
tenant/transfer 权威继续执行，构造 root 或看到空 Store 均不提供部署/容量权限。

只有六项精确空态 META open markers 可存在，其他业务/未知 META/source/recovery
历史一律阻止初始化。全 CF/默认 CF 的完整空态读取共享预算并绑定 commit ReadView。
无合法首 grant 或费用不足时不创建用于记录拒绝的 root、不推进 source；必须修复
启动前提或走相应受控流程，不能跳过历史。非空迁移/恢复与生产 provider 不由此实现
自动完成，B4/C4/C5 保持 IN_PROGRESS 和 PENDING_CENTRAL_VALIDATION。


## 30. Source 消费层复用完整 grant 与重放计费

TargetSourceApplyRuntime 首次 grant 走真实 TargetQuotaGrantStore，duplicate 走
TargetSystemReplayStore，不能通过 Worker source 入口回退到旧格式计费。整个 read
prepare 共用预算，实际 mutation stamp/source/envelope、Store、Owner lease 和
adapter successor 在 commit guard 内复核。逻辑/物理资源和 Control snapshots 的
实际 provider 仍必须注入并持有至 native commit，Oxia lease 本身不授权容量。

ACK 缓存只保存已完成的物理 SourceReplayOutcome；后续 ACK 不再写结果或收费，
持久 SYSTEM 保留首次 source。Owner loss 阻止再次 native ACK 并保留原记录，不因此
释放费用、root、allocation 或任何 obligation。仅 prepare 的可证明零写预算耗尽
允许新一轮准备，UNKNOWN/guard/外部解析失败按 fence 处理。

最小开发检查贯通 signed grant→WorkClass→RocksDB→ACK UNKNOWN/重试，核对一次
poll/一次业务 authority 解析和不重复写；后续 duplicate 不解析首次权限，lease 转
DRAINING 后不再 ACK。Oxia backend/物理资源/Control commit guard 是测试替身，
真实 Broker、多业务、恢复/迁移和全部账本验证仍留待集中阶段。


## 31. 保留 Command 的物理重放与 ingress deadline

TargetCommandReplayStore 使用实际 COMMAND 作为不可变首结果，RESULT 存在时验证
精确引用；owner descriptor、tenant、lineage、aggregate/source stamp 来自同一
有界 ReadView。同位置必须有精确 POSITION_COMMAND 和完整 Command frame digest，
只读完成不收费；后续重复只创建 Shard-owned POSITION，并通过真实 SourceAccounting
原子更新费用与 source。冲突与过期返回不改写逻辑首记录或既有费用。

Command/System 重放与首次 grant 读取实际 META fixed 04 ingress fence；deadline
覆盖或物理 persistence time 超窗的重复不能恢复业务执行。首次 grant 的 fence
拒绝只建立 SYSTEM/POSITION 与计费，不创建 grant activation/allocation。本批没有
新增 wire/NV/key，也不改变 fence 的 source-ordered 写入义务。

最小开发检查使用真实 RocksDB 和 WorkerSourceApplyLoop，但首次 COMMAND/RESULT
是显式 fixture，Owner/consumer/容量 guard 是替身，fence 也由 fixture 写入。核对
同位置零写、后续 POSITION 实际费用、冲突/过期、原首记录不变和篡改 frame 后保留
pending/fence。它不证明首次 Cancel、正式 Fence control、完整恢复或实际 Broker。


## 32. Source Cancel 的完整原子计费

TargetCommandStore 将可逆 Message/Claim Cancel 接入真实 TargetMessageStore 和
SourceAccounting。成功从 ACTIVE payload 转 RETAINED，保留原 Target owner/accounting；
删除实际 timeline/expiry/Claim/charge，并增加 terminal NV37 与首 COMMAND/RESULT 和
Shard-owned POSITION。所有实际 before/after 费用、primary/mirror/total/aggregate 与
source 一批提交；不因取消释放对象、不删除已存在 attempt，也不重选冻结 owner。

terminal key 为 TERMINAL `03 01 + DelayMessageId[41] + generation[u32]`；完整 locator/
runtime/source/lineage 关联到原 payload owner。其 STATE charge 从真实 key 和 canonical
payload 长度重建。逻辑首结果沿已有 Message 的 payload owner，NOT_FOUND 和业务解析前
拒绝沿 Shard root；RESULT 沿 COMMAND，物理 POSITION 沿 root。CANCEL grant 策略允许
已有工作收敛，完整 first-command physical/Route/closure commit provider 仍是必要输入。

仅当实际 Cancel 命中已持久的导入 Message 时，才可按 §26 验证其原 C 分配与
当前付款方。此项凭据只适用于该次 Cancel 及其结果，初次与 SLO 计费
均核同一 Source stamp、原 Target total 和 Shard/Target 及对应镜像的实际变动。
CANCEL 操作标签、缺 grant 或仅有 A 均不足以取得资格。普通拒绝、未绑定实体、新
ingress、首次正授权及物理权限仍按原门处理。

开发检查使用实际 signed bootstrap/grant、RocksDB、真实 Source/LocalClaim accounting
和 Worker loop；初始 Schedule graph 是显式 fixture，Route/closure/capacity 与 Oxia
backend 仍为替身。覆盖直接 TIMELINE 和真实可逆 Claim 两种取消，禁止据此宣告完整
Cancel reservation、首次 Schedule、生产 closure 或跨账本恢复验证完成。


## 33. 无逻辑首结果的过期 POSITION

NV35/schema1 增加闭合 Kind 6 POSITION_COMMAND_EXPIRED，与 Kind 4/5 共享 DEDUPE
`09 01 + 完整 SourcePosition` 互斥 key。保留的 COMMAND 存在时仍用 Kind 4 精确引用；
只有实际 COMMAND/RESULT 同时缺失且已超 Broker retry window 或实际 ingress fence
覆盖 deadline，才建立 Kind 6。结果不可写入逻辑 ID 命名空间，避免 GC 后重新占用 ID。

Kind 6 primary 必须 SHARD，沿当前实际 root descriptor/artifact/tenant/lineage；
field 10/11 必须 absent。field 9 是规范 CommandDedupeRecord v2，保留 tuple/hash，
CommandResult 固定 REJECTED/COMMAND_RETRY_WINDOW_EXPIRED、generation=-1、stateVersion=0、
无 MessageStatus，完整 source 与 stamp 相同。stamp.mutationDigest 是完整 incoming
CommandCodec frame SHA256；相同物理位置必须逐项匹配，不能只凭 CommandId 重放。

一条记录仅按真实 key + canonical payload + NV/冻结 overhead 计 EVIDENCE 14/15，
不新增 RESULT 9/10、payload 或 Target cardinality。真实 SourceAccounting 与 source
同批提交；同位置只读完成不收费，后续重复每个物理位置独立收费。实际物理容量 guard
仍必须持有至 native commit，expired 不能绕过 Store/Owner/source/ACK 保护。

完整 DEDUPE fold 为 Kind 6 校验 owner/stamp/唯一事件与真实 bytes，不要求首结果引用；
若同一 source sequence 又出现逻辑结果则拒绝矛盾账本。删除仍需原 Floor/retention/
fence/catalog/pin 和实际删除 authority，独立物理拒绝本身不授权任何 GC 或 payload 释放。
开发检查覆盖 Broker 超窗和 fixture ingress fence 两分支、拒绝提交零写、原子计费、
同位置重放、后续位置、完整结果 fold 与同位置换 frame 后 fence；不提供生产恢复认证。


## 34. 首次 Reschedule 的旧代历史与同 owner 转换

TargetCommandStore 使用 RESCHEDULE operation gate，将可逆 Message 变为新 generation。
实际 ACTIVE payload owner、primary/accounting incarnation、初始 binding 与 payload bytes
保持，不写 owner，不迁移费用；旧 generation 的 NV37 SUPERSEDED 记录按 STATE 实际费用
计入该 owner。新 Message 与 ordinary/Native/Expiry 的旧删新建按真实 before/after 计量，
exact Claim/charge 删除释放执行与记录费用，head/order revision 变化按实际记录差额计费。
COMMAND/RESULT 继续归该 Target owner，POSITION 归 SHARD；source 与全部 delta 同批提交。

DeliveryWindow 是必填的 source 生效 Route policy 输入：deliver <= broker+maxDelay，
expire >= max(deliver,broker)+minWindow，expire <= broker+maxLifetime，溢出拒绝。
窗口或 ADMISSION_WATERMARK 排序前置条件失败仅持久首拒绝结果及对应费用/source，不改
Message/Claim/history/payload。generation successor 禁止 uint32 wrap。旧 FIFO contract
保留原规则；新 contract 只接受完整 ORDERED 键严格高于水位的改期，稳定码为 0x111c。

开发覆盖实际 Worker 下 Timeline/Claim 改期、原 owner 字节不变、旧索引/Claim 清除、
新索引、旧代历史、payload 维度、同位置零写以及随后 Cancel 新 generation。strict 水位、
窗口拒绝、generation 耗尽、完整跨账本恢复、实际 Route/native fallback 和 Broker
时序矩阵仍由集中交接覆盖；这不是 B4/C1/C2/C4/C5 完整实现或认证通过声明。


## 35. 首次绑定记录的同视图准备边界

TargetScheduleRegistration 在同一 Store ReadView 读取实际 membership grant 和首次
closure，再读取 Target quota activation 和
frozen incarnation descriptor，再从 queue 各非 VACANT domain 读取完整 dispatch/control/
Native scope。新 ingress 不得引用 draining owner、不同 artifact/lineage 或未来 activation。
它只返回 before/after edits，未生成费用、更未提交；调用者必须将所有共享记录、queue、
binding 与新 payload owner/业务/结果一次交给真实 SourceAccounting，不能分批落库。

immutable shared key 已有且字节相同则不重复写；不同则拒绝。required/offered 相同只
生成一条 dispatch 编辑。没有 queue 时从空 domain 规划 initial revision 1；已有 queue
新增 domain 时只增加一个 revision，后续 TargetQueueHeadUpdater 统一完成同一 revision
的 heads。实际 grant gate 仍须同时执行 SHARD/Target limit 检查，不能因本 planner 返回
OK 就跳过新 ingress 的逻辑/物理容量约束。完整 source handler 与集中验证尚未完成。


## 36. 首次 Schedule 与仅拒绝结果的同视图转换

真实首次 Schedule 将 registration edits、generation 0 Message、唯一 ACTIVE payload
owner、全部索引/head/order、COMMAND/RESULT/POSITION 和 SourceAccounting/source 组合为
一个 native batch。FIRST_SCHEDULE 使用实际 owner accounting 及 SHARD/Target 当前 grants，
新增 payload 和每条真实 record 差额只计一次；已有 shared metadata 不重复计费。

TargetQuotaStoreGate.Rejected 只表示逻辑 grant growth 拒绝，不等于物理容量许可或
未知提交结果。TargetMessageStore.prepareAccountedWithQuotaRejection 在同一 Reader/
ReadView 中丢弃整个 ingress projection，以 HARD_QUOTA_EXCEEDED 结果重新投影/计费。
不重新解析外部 Schedule authority，不写新 binding/Message/payload/head，不分批写 source；
结果本身仍需要全部物理容量、Owner/Store/source guard。除精确逻辑拒绝外，其它异常
继续 fail closed。预算未完成只能无写退出，任何 native UNKNOWN 仍保留原 pending。

纯 SHARD 结果没有 affected Target：仅现有 CANCEL/RESCHEDULE 的拒绝/NOT_FOUND 计费
分支允许该空集合，仍解析真实 SHARD grant/owner 并要求完整 counter/frontier 一致。
新 ingress 及 Claim 仍要求受影响 Target，不得借结果 drain 路径计入新 payload。

必要开发检查覆盖真实首次 Schedule 创建队列、再经 Worker 复用域接纳新 Message、
Target ACTIVE_MESSAGES 限制触发持久拒绝、无 Message/payload/binding 残留、零写重放、
当前 MessageId 冲突投影，以及已有 Cancel/Reschedule/Claim/replay 路径。对象证明、strict
watermark、真实 authority/provider 与全账本恢复仍未验证，不构成完整 B4/C1/C2 验收。


## 37. Prepare 与 reservation Cancel 的实际配额迁移

Prepare 共用首次 ingress 的实际 registration、freshness/window/authorization 和同视图
quota rejection；使用 PREPARE gate 与真实冻结 Target owner/grant。写入 NV38 双 ID、expiry、
唯一 RESERVED payload owner、binding/必要共享记录和首结果/source；不创建 Message、
ordinary/Native/ORDERED work 或推进 Admission watermark。已有 strict order gate 必须 OPEN，
冻结 contract 不得改变。TTL 从本次 broker persistence time checked 相加；生产 Schedules
provider 必须提供 source-pinned size/TTL/trust-set/Route/retry/object/control 权限。

RESERVED 三条实际 NV38 记录分别计 STATE；payload owner 仅增加一次 RESERVATION_MESSAGES
和 RESERVATION_PAYLOAD_BYTES。双 ID/expiry/完整 Prepare anchor 与实际 owner 必须相符，
逻辑 quota 拒绝丢弃所有新业务投影并在同一 Reader/预算内重建 HARD_QUOTA_EXCEEDED，
结果本身仍接受 source/accounting/commit guards，不能残留 reservation 或 payload owner。

无 Message 的 Cancel 读取实际 reservation 与 owner，先核对前置 generation=0/stateVersion，
再核对原 binding/queue 和 source-ordered closure；RESERVED 成功后 stateVersion+1，保留
prepareAnchor/orderingContract，将两条 ID 更新为 ABANDONED、删除 expiry、owner 转 RETAINED。
reservation 消息数/字节归零，字节转入 RETAINED_PAYLOAD_BYTES；对象与历史仍保留。
同位置重放零写，新 Cancel 返回 ALREADY_ABANDONED；不能取消已 committed Message 的
reservation 来绕过其已有 Message/attempt 义务。COMMITTED 缺 Message 为不一致而 fail closed。

对已在 C 冻结并保持 RESERVED 到 A 的预约，首次新域 Cancel 由同一 Reader 复核原
付款方及完整四份投影。初始费用及签证分别绑定原分配和原 Prepare 的实际凭据。
版本冲突只支付真实结果和位置费用，不查外部关闭依据。版本匹配后仍须核实适用的
队列与关闭历史。成功时还要删除 Target 本地预约索引并扣除其原 STATE 费用。
各自结算沿用 §26，未命中、已终态和 Reschedule 不能借用该授权。对象保留期从
实际 Cancel 的 Source 持久时间算起，未提交对象候选本身不证明已满足保留期或可删除。

必要九项开发检查包含实际 Worker Prepare、双 ID/expiry、无 Message、reservation grant
拒绝、同位置重放和 Cancel 后配额转移。生产认证、strict/损坏/溢出边界、Commit、签名
receipt/query/upload、正式 expiry WorkClass/source writer、Floor/GC 与完整恢复矩阵仍待实现或
集中验证；不将 codec 的终态枚举认定为相应业务路径已经完成。


## 38. 未提交 reservation 的 Reschedule 结果

已有 payload owner/reservation 的 Reschedule 是原 Target 的业务结果，不是 SHARD-only
NOT_FOUND。版本不符为 VERSION_CONFLICT；有效 RESERVED 为 RESERVATION_NOT_COMMITTED，
ABANDONED 为 ALREADY_ABANDONED。只增加实际 COMMAND/RESULT/POSITION 及 source 费用，
双 ID、expiry、payload owner、reservation 消息数/字节及 retained 字节不变；没有 Message
或新的投递工作。同位置重放不写，闭合结果仍不得绕过 Store/source/Owner 提交屏障。


## 39. Commit 的 reservation 兑现与历史重试

成功 Commit 的实际计费操作为 RESERVATION_COMMIT；它兑现既有 reservation，不是新
FIRST_SCHEDULE/PREPARE ingress。唯一 owner 将 reservation 消息数/字节转为 ACTIVE，
保留原 accounting incarnation/artifact、binding digest、Object Store/长度/hash；不得重价。
当前 ACTIVE_MESSAGES 逻辑限额即使已达上限也不能借新 ingress gate 丢掉已有 reservation
义务，实际完整 batch 的物理容量与 Owner/Store/source guard 仍必须满足。

NV38 双 ID 现在携完整 committed reference，其真实增长、reservation expiry 删除、Message
及 ordinary/Native/strict/Message expiry、owner、COMMAND/RESULT/POSITION 均由同一
TargetSourceAccounting 精确计费。Schedule 与 Commit 共用 Message projection，strict gate/
watermark 拒绝会丢弃整个业务编辑；不同 Object/ProofId 不覆盖已 COMMITTED 的身份。
仅结果的拒绝/ALREADY_COMMITTED 复用已有 result-drain 计费，不移动 payload 维度；同位置
首结果重放仍零写且不重查 proof provider。不会由 Commit 新建/重定价 binding/shared records。

必要开发检查覆盖实际 Worker 的错误 Ed25519 签名拒绝、有效 Commit、双 ID/expiry、
RESERVATION→ACTIVE、ACTIVE_MESSAGES 超过新 ingress 限额仍兑现、同位置重放、proof
期限后的历史重试、对象冲突以及 Message Cancel 后保持 RETAINED 的重试。密钥窗口与
issuance closure 全矩阵、strict/超限损坏、全部物理容量/Owner failure 和完整恢复仍待集中验证。


## 40. reservation 查询与 receipt 重建不产生新费用

QueryStore 只在有界同视图内读取 root/Target owner、NV38、binding 和 source；返回前
以当前 ReadAuthority 核验 Store view。没有 source 分配、mutation、counter/head/fairness
写入。未知 ID 的空结果也必须通过实际 root 与 guard。查询结果中的 payload phase 来自
实际 owner，不把 COMMITTED 恒等为 ACTIVE，也不把 receipt 重建算作新 ingress。

receipt 只重建不可变 Prepare 内容，不登记对象、不签发 upload handle、不释放 retained
bytes。后续服务必须重验控制 overlay、upload deadline/quiescence 和 adapter authority。
本批四个开发场景核对读前后 native sequence 不变、Owner failure、预算耗尽、stale view、
RESERVED/ABANDONED/COMMITTED+RETAINED 和 receipt 恒定；完整 Query/GC/Broker 权威仍未完成。


## 41. QUERY 排队费用与读取权限边界

Target reservation QUERY 任务按完整 canonical request/预算 identity 和 maximumReadBytes
计入同一 Worker WorkClass pool；record/byte/elapsed 三项均有显式正数上限，费用相加禁止
溢出。队列满/重复 identity/本地 eligibility 拒绝不读取 Store、不获取外部 Owner 权限。
执行时 ReadAuthority 持有实际 Owner/Store/lease 权威，从首次读取之前覆盖到最终 view 检查。

预算耗尽为 READ_INCOMPLETE，不生成部分快照；外部权限或时钟失败为 FAILED，即使其
异常恰好使用 ReadIncompleteException。成功、Owner loss、预算不足与拒绝均不分配 source、
不写业务/计费/fairness；registry 的队列/action 与费用仅为进程内状态。生产 limits 仍须证明
最大合法查询/记录与 WorkClass pool 配置相容，开发 fixture 的 100 KB 不作为生产默认。

## 42. TIME_FENCE 认证前置与固定元数据费用边界

TargetTimeFenceVerifier 当前仅验证首次 signed body/source/历史 writer 和时间证据，不读写
Store，不生成 quota delta，也不推进 expiry/counter。调用者不得把认证通过视为持久
watermark，不得用 wall clock 提前释放 reservation bytes。原始 body/evidence/source/author
均有显式边界；proof/key/config 验证必须来自 source-protected 历史权威。

实际 writer 仍须设计并实现固定 ingress deadline 与 last proof 的有界保存/重放，证明
root owner、before/after、全部业务及 META 投影的真实费用、有限最大写入与物理容量。
不能假设当前 fixed bookkeeping reserve 已覆盖新增 fence 元数据，也不能绕过 Backend
业务 key 白名单直写。source、first SYSTEM/POSITION、单调 fence/proof 与费用必须同批；
失败无部分投影，原位置重放先取 immutable first result。reservation effective expiry
及之后的有界物化/配额转移仍未接入，未声明任何释放或 GC 权威。

## 43. 持久 TIME_FENCE 的固定项按实际字节计费

正式首次 writer 通过 TargetSourceAccounting.assemble(reader, business, fence) 计入
既有 META fixed ingress fence。收费使用实际 root descriptor 的冻结 accounting：每个
存在的 before/after 分别计算 STATE(key bytes + typed payload bytes + 12-byte NV +
record overhead)，做移除/加入差额。root 与 tenant mirror同步，aggregate只累加 primary；
bookkeeping inventory 没有新 counter/total/grant条目，因而不改其格式或隐含 reserve。

Backend 度量该 fixed record的实际 key+encoded after bytes及一条写记录；同批 SYSTEM/
POSITION、counter、aggregate、source/sequence仍逐项计量。专用变更禁止 local Claim、
水位回退与无 proof；普通 business Edit继续禁止写 fixed META。首次结果仅在全部 native
batch 成功后交付，physical capacity/source/Owner历史 authority仍须由强制 commit provider
保护，不用逻辑新 ingress限额阻断已有 source维护义务。

必要真实 Store 场景确认首次固定费用只加入一次；较低 cutoff保留现水位、更换 last proof，
同长度替换净 fixed费用为零；原位置重放完全零写，后续重复/签名拒绝不动 fixed projection。
7-record budget拒绝，完整合法场景恰写8条（SYSTEM/POSITION、两root counters、aggregate、
source/sequence、fence）。同批 fixed元数据计费已实现，reservation effective expiry及其
之后的 retained/counter物化仍未实现，不能将本批当作payload释放权威。

## 44. TIME_FENCE 有效 expiry 不提前释放配额

reservation 的物理 RESERVED 可因已提交水位显示 effective EXPIRED。只读 Query 和
Snapshot 不产生 mutation/counter/byte 变化；Commit/Cancel/Reschedule 只提交原有
result/source accounting，不生成 Message，也不把 RESERVED owner 转为 ACTIVE/RETAINED。
因此物化前 reservation count/bytes 仍保守占用，payload 与 expiry index 均保留。

实际 Worker 检查确认 watermark=expiry-1 不到期、=expiry 到期；后续 Broker 时间仍在
原有效窗口时，Commit 返回 RESERVATION_EXPIRED且不调用 proof resolver。Cancel 和
正确 CAS 的 Reschedule 返回同码，错误 CAS 仍返回 VERSION_CONFLICT；原位置重放零写。
查询保留原 Prepare receipt/版本，先前 COMMITTED/ABANDONED 保留结果，历史 Commit 仍
返回 ALREADY_COMMITTED。完整额度转移必须由后续有界 expiry materializer 与物理容量
权威共同完成，本批不提供 payload GC/release authority。

## 45. 本地 expiry 物化的序号与守恒

TargetReservationExpiryStore以单个已fenced reservation为上界，同一预算内完成受保护
候选读取和提交视图重验。mutation field5标识本地到期物化，与field4 Claim共享ordinal，
保持source sequence/position；Backend仅写四业务投影、两原owner counters、一个total和
aggregate，不改source META。same-source Floor仍不能覆盖后续local写，必须推进source。

TargetRecordAccounting从实际三份RESERVED投影与owner移除费用，加回两份EXPIRED与
RETAINED owner的真实费用。quota delta仅允许同一TARGET/tenant mirror，两者变化相等；
reservation count恰减1，reservation bytes全转retained，STATE按实际encoded record差额，
其余资源和基数不变。禁止新counter、owner重分配、payload Commit/replay/release、普通
Claim或source操作冒用此分支。外部quota/物理容量/Owner/fence权限仍为强制provider。

field4旧bytes未改变；field5与它互斥，最大stamp宽度不变，因此bookkeeping固定counter/
total/aggregate reserve不重新计价。原独立向量检查通过。NV38/payload owner仅扩大其
current stamp reader边界并接受特定expiry终态，Prepare anchor与receipt source/版本不改。
重复调用在当前读权限下识别已物化状态，零写且不二次转移额度。GC扫描/WorkClass/完整
Close和recovery激活、retained释放及外部对象删除仍待后续实现与集中验证。

## 46. GC 扫描与任务预算不改变配额权威

每次 Target reservation GC action 使用一个 BoundedReadBudget，覆盖持久 fence/范围
候选、完整 reservation 点查和物化所需 accounting；不能在候选发现后重置预算。Backend
既有 finite write record/byte 上限与 commit provider 继续约束最终8条正常物化写入。
队列占用按 task identity bytes + 最大读取 bytes 计，不充当持久 quota grant。

空扫描、未达到 cutoff、实际 budget 耗尽、Owner/外部权限失败均不因调度本身产生业务
写入。物化保留 §45 的原 owner 两 counter/total/aggregate 守恒；公平游标、结果通知
与完整回卷纯进程态。CLOSED Target 延期保留全部占用，GC 不获得 payload 释放/对象删除
权限。失败重新发现，未知 native 写结果仍必须服从 Store fence 与正式 recovery。

## 47. Close/fence 顺序不能提前转移 reservation 费用

逻辑 ABANDONED/EXPIRED 判断由当前视图与历史 Close watermark 合并得到。Close-first
仍物理 RESERVED 的候选保留双ID/expiry与原owner占用，GC只延期，不借后来的fence转换
为EXPIRED或释放配额。expiry-first即使后来Close仍可按§45物化，完整提交前重验强制
历史控制响应、实际binding/queue/fence与current source；新增closure digest绑定物化决定。

Query、旧snapshot和receipt没有quota副作用；关闭命令只写既有result/source计费。Close
ABANDONED本地物化、关闭汇总计费、guarded对象GC与Recovery Floor保护尚未实现，不能
用这项overlay取代它们。四项开发场景使用历史Close provider fixture，不是生产权限证据。

## 48. 首次持久 Target Close 的实际 STATE 费用

TargetCloseStore 在原 ReadView 获取 root、队列、首次 marker absence 和 META4 水位，
校验完整冻结控制后，同批保存 NV39/队列/首结果与 SourceAccounting。marker 为 Target
owner 的 STATE，按完整 key+payload+NV envelope 收费；队列按真实 before/after 差额，
SYSTEM/POSITION 仍属 Shard root。counter/tenant mirror、Target total、aggregate 和固定
source META3/5同批，不能单独提交 marker 后补账，也不引入固定 bookkeeping重定价。

当前关闭不转移 ACTIVE_MESSAGES、RESERVATION_MESSAGES、RESERVATION_PAYLOAD_BYTES、
RETAINED_BYTES，不删除物理候选或 payload owner；保留原义务直至后续有界物化/收尾。
关闭汇总计费仍未完成。四个 Worker 场景核对这些维度不变、12条原子写、物理容量拒绝
零写及同位置 replay零写；STATE 的实际增量走现有精确计费器，完整独立恢复fold和跨账本
核对留待集中验证。后续物化不得重复收费或把逻辑 ABANDONED 直接当作已释放对象。

## 49. reservation Close 单条终态物化费用

新增ReservationClosureAuthority与prepareReservationClosure，明确区别于expiry/Claim/
新ingress授权。只接受原Target及tenant mirror两个已有counter，禁止增减cardinality；
允许实际STATE变化、reservation count减1、reservation payload转入等量retained。
TargetQuotaMutation field6与field4/5共享ordinal宽度，所以固定bookkeeping费用不变。
普通TargetQuotaStoreGate显式拒绝这种local维护stamp。

TargetReservationClosureStore在一个batch更新NV38双ID（含field16证据）、删expiry、
owner保留对象，再按实际before/after收费。四个场景当时验证8条写；新增活跃索引后为9条写，source sequence/position
不变、receipt保持、物理准入失败零写、重复零写，reservation减少1/100bytes且retained
增加100bytes。对象仍可能受upload deadline/late PUT等约束，当前没有删除或释放授权。
完整closed aggregate/counterTransferredByCloseVersion与持久扫描尚待实现，不能据此
声称已有整Target O(1)配额转移或自动关闭清理。

## 50. Target活跃reservation索引的费用与批次

id_cf/0x09/schema1/Target/MessageId复制当前NV38 RESERVED字节，另计完整STATE；
它不另占一份reservation payload，仍只有唯一owner占RESERVATION_MESSAGES/BYTES。
Prepare原子增加索引；Commit/Cancel/本地expiry/Close原子删除索引并收回实际STATE。
TargetRecordAccounting对每个相关编辑核对原双ID、expiry、活跃索引的最终一致性，
终态必须没有两类活动索引。无Close游标更新的物化为5条业务+2counter+total+aggregate，即9条native写；删除当前首项并同批推进NV40时增为10条。物理容量/有限预算必须据此重算，不能沿用先前8条批次声明。

现有format2持久reservation若无新增索引，新reader不能假定其为已迁移，亦不得
据空发现结果宣布Close完成。受控迁移须重建每个仍RESERVED的对应索引、更新原Target/
mirror/total/aggregate真实STATE并验证全部ID/expiry/owner/lineage以及Store fence，
再允许激活新的发现/物化入口；不能绕过双账本守恒。

### 2026-09-23 NV40 Close cursor 计费

首次 Close 在源操作中把 NV40 初始值的实际 key、payload、envelope STATE 收到原 Target 与 tenant mirror。field7 是与 Claim field4、expiry field5、closure field6 互斥的同一 raw uint64 本地 ordinal，不推进 source META3/5。Close/expiry 首候选终态批次把游标 before/after 差额和 NV38/expiry/owner 转移一起计入原两 counter、total、aggregate；即使净 STATE 字节为零也持久推进这些账本 revision。空扫描完成只允许 cursor 的 STATE 变化与原 owner/mirror 对称，禁止 payload、target/domain/incarnation cardinality 转移。当前完整关闭汇总及受控迁移计费仍未完成。

### 2026-10-08 META6 seed 的实际STATE费用

空bootstrap cursor array延续零charge。非空META6按root冻结accounting的完整实际
key+payload+NV+artifact STATE收费，root/tenant mirror同量，before/after差额同Source batch
更新counter/aggregate，backend另计编码写字节/记录；完整ledger fold同样重建。不能假定
旧fixed bookkeeping reserve覆盖，也不能通过初始化后普通metadata API改seed。旧非空
未计费/旧accepted未seed状态需受控protected history/backfill/计费闭合，不静默reprice/
replay补账或提前释放Floor。局部61/Oxia12范围见[执行记录](04-执行记录.md)。


### §19 恢复权限补充（2026-10-12）

新 Owner takeover revoke 由实际 startup/recovery 保护流程产生权限，普通同 Owner/
Store revoke 不放宽。先 Source replay 到 accepted activation barrier、完整 root/lineage/
账本审计和真实旧 writer fencing，再核对当前持久 openedOwnerEpoch/lease/token/session；
epoch 必须 unsigned 严格高于候选 Claim Owner。候选 exact Claim/charge/Message、派生
Admission/AttemptBudget/obligation 与 Journal ownership/未决 append 保护必须在完整覆盖
下成立，单条 DB absence 不是恢复授权。只恢复尚未 Admission 的 reversible work。

撤销沿现有 REVOKE/新 local ordinal，同批扣首次冻结 Claim execution/STATE、实际 NV36/
Message/index/head/order delta，更新原 counter/mirror/total/aggregate；不动其他 attempt/
payload/reserve/physical-zombie、不重定价。跨 Store 必须证明来自受认证恢复 lineage，
提交 guard 保护当前 Store/read cut 与完整恢复依据，不删除原普通 commit Store 检查。
入正常 Host 前收敛；扫描有界、未知保留、commit UNKNOWN fence/reopen 精读、完成后
必要审计，不以最初 audited.view 对后续 ordinal 冒充当前证明。完整边界见既有
[决策记录](decision-record.md#2026-10-12独立受保护-claim-takeover-revoke)，源码入口已接入，真实恢复场景仍待集中验证。


### 2026-10-12 实际 takeover 撤销入口

`TargetClaimStore.prepareTakeoverRevoke` 是与普通 local revoke 分开的受恢复权限路径。
逐项重读完整 NV36、首次 NV34 charge、Message/current projection 与 original work，
拒绝不严格更高的 Owner epoch、wrong lineage、存在派生 AttemptBudget/obligation 的
矛盾状态。复用 claim.revoked 和 REVOKE assembler，原 source/sequence 上递增 local
ordinal；原子删 exact Claim/charge、更新 Message/timeline/head/order 与 counter/mirror/
total/aggregate，只使用冻结费用和实际记录差额。普通 commit 继续绑定原 Store；
takeover 的私有 Prepared 由 actual recovery view 绑定当前 commit Store，未放宽其他调用。

`TargetClaimTakeoverCoordinator` 只由 startup recovery 在 barrier、完整审计、实际 ACTIVE
Owner/openedEpoch 和 held fencing/session/lineage 保护成立后构造；每 turn 至多撤销一个
Claim。digest 覆盖完整 Claim/charge/Message before/after、physical、当前 Store/cut、
恢复 Owner/lineage/assignment barrier/session。实际 Journal 观察在 Store monitor 外取得；
其私有 absence observation 只参与完整 Source-before-Journal 因果一致性校验，commit
内只检 volatile revision/writeUncertain 和 held rights，不等外部 Journal I/O。

Pulsar 候选必须有受保护、完整重放的真实 Target Journal；发现任何 exact attempt
mapping（包括 OWNERSHIP_STARTED）即与 CLAIMED 矛盾，失败关闭。Kafka 不构造 Pulsar
namespace。跨 Store 要求原首次 charge 的 authenticated recovery lineage 对应当前
installed lineage，不能靠不同 Store incarnation 放行。native UNKNOWN 沿原 fence/reopen，
成功才推进扫描/容量；已删行的崩溃重入不会重复扣 charge。

同 DB 重开和 installed checkpoint 均经 `TargetOwnerRecoveryCoordinator`，Source barrier
后才完成 activation、逐项撤销和最终必要审计；有合法 local batch 后不复用旧 audited.view。
无 batch 时复用仍当前的初始完整 audit。`completedRoot/activeRuntime` 及 factory
`createRecovered` 只在完成时返回实际最终切点。普通 active Source 构造器检查实际 Claim
范围为空，不能以 ACTIVE lease 提前暴露遗留 CLAIMED。配置缺恢复 identity/Journal/history/
fencing 权限、预算不完整或失权，都不形成 READY。


### 2026-10-13 Source negative / Journal settlement 费用与保护

Source attempt Budget.resolve 仍是唯一相应计费转换。新的 Journal kind5 只在 actual
RESOLVED_AWAITING_FLOOR、原 APPLIED Admission/negative 首结果/POSITION/source/digest
齐全时建立私有 proof，再取得独立认证及真实 writer/physical/retention/pin 权利。它只
解除该 Producer 的单未决 sequence slot，不重复扣 Budget、改变冻结 accounting、回收
sequence 或释放 physical/zombie/evidence/receipt/Journal 权利。closed record 整体 bytes
包含两份 Source frames/positions/first results 与完整 template，计入原有限 Journal
retained record/byte limits；新增 reader/Artifact 机制覆盖后才启用 writer。

后续实际 Floor/release writer 必须取得该 exact managed negative mapping 的真实 durable
kind5 完成依据及相应 pins/祖先覆盖，不得仅凭 Budget 已 resolved 或 aggregate 终态清除
Admission/首结果/证据。当前新分支保持 readNegativeOutcome 对已 Floor/released 的拒绝，
保护解除与实际删除将在包 2 同原契约装配；不以接口或 callback 代替实际门禁。


2026-10-13 开发补充：独立 Target BASELINE K1/P1 SDK、完整业务/reserved metadata、
最终 ownership gate 和实际 Source Admission/Outcome 单 flight 已连接原 Host driver/drain；
详见 07 的“Target BASELINE 实际 SDK 与 Source 单 flight”。本批三个相关 compile 通过，
全部测试继续后置；K2、完整启动 provider/resource 及跨进程恢复仍未完成，不提升验收权威。


2026-10-13 K2 开发补充：Source v6、NV45 immutable mapping/NV46 stable pending slot、
actual APPLIED proof、正负 exact Source 结算和 checkpoint/accounting/history 关联已实现；
actual K1 reader 可从原 frozen 起点有限找回 committed receipt。规范与界限见 07 的
“K2 Source Admission v6 与 receipt 恢复域”。本批仅 compileJava/compileRealKafka 通过；
K2 transaction/factory/driver、empty anchor/完整否定、生产保护及新 Owner 组装仍开放。
下一依赖为主会话批准的 K1 空 Fetch/logStartOffset client 扩展；Broker/测试/质量检查仍
集中后置，保留 Kafka AGENTS.md 原必要检查与新的边界验证，不标本轮 PASS。


2026-10-13 K2 外部实物计费开发补充：NV47 唯一 owner 的 full frozen Target incarnation、
original CONTROL/Source/domain 与完整外部 key/raw value SHA/实际 canonical length 同实际
Admission 批次写入。保护归原 APPLIED Channel Control Target；anchor 归首 Admission 的
冻结 Attempt owner。相同摘要引用不重复复制实物费、不因 Owner/renewal 改价；不同 scope
不隐式借用。每个实际外部对象一次 EVIDENCE_RECORDS=1，EVIDENCE_BYTES=完整 UTF8 key+
raw signed canonical value+原 recordOverheadBytes；没有额外 NV envelope 或依赖重复费。
本地 NV47、每条 NV48 mapping ref 和实际 anchor alias 分别一次 STATE。Attempt reserve
扣除已由唯一 owner 接管的 anchor 实物份额，原对象继续独立计费，不双算 reservation。

publication staging root 为独立配置的 CONTROL deployment 物理预算，先 reserve 再 put；
并非 Target 逻辑计费/51–55 append writer reserve。管理整 topic 的物理 image 在 root
reserve 内，slot 实际 artifact 内嵌 management/CONTROL bytes 已随对象计费。ADOPTED 只转换
逻辑 staging 状态，不释放物理占用。未知写、BROKEN 或 Source 对账不确定保持原责任。
Source prepared ID/hash/retry 在 enqueue 前绑定；无当前 ref 不足以证明从未 adopted。

独立 ledger fold 重建 native owner/ref/alias 与 mapping/Attempt/原 Control/adoption 关系，
schema4 companion 加入完整实际外部对象；Store 锁外重新读取、验签并对照完整 key/value
bytes，实际长度不由 counter/total/aggregate 宣称。已保留对象的 Floor/retirement、旧 writer
闭合和真实 external deletion 尚在包2/4，当前拒绝无证据释放。字段和签名域见
PROTOCOL-REGISTRY，具体调用链见07。当前只通过 main/locked K1 SDK编译，验收统一后置。


2026-10-13 SDK physical envelope开发：TargetDestinationSdkBudget是独立Worker SDK费用
窗口，不加入Target logical aggregate。窗口作为fixed cost与其它fixed SDK（包括system
writer generations）及actual Shard committed envelopes共同对hard caps检查；同WorkClass
图唯一实例。client分配前预留完整finite vector，other-native部分复用native ledger；
排队已证实no-start可退回，SDK构造/close后失败保留原handle与窗口直到actual close。
producer、sampler/receipt/cold reader分别计其实际独立客户端，不以Future取消、Source
Outcome resolved或Owner退出抵消费用。physical request/zombie与SDK client generation
不是同一费用：单请求退出不等于客户端关闭，客户端关闭不等于原durable义务释放。
配置额度未实测为容量/性能结论；原EVIDENCE/STATE与51–55归属不改。


2026-10-13 Target SDK费用开发补充：通道资源owner和full-channel mux接原唯一Worker SDK
window；SDK前预留、失败opening/discard和重复Host drain保留同generation及native ledger
reservation。K1 BASELINE在实际producer.close返回后才释放；P1保存首次close future，
有限等待超时及终态失败不释放。P1 typed failure允许其明确的共享backend owner在全部
用户quiesce后关闭原client，首次client失败后的实际shutdown使用原有限I/O池；仍要求
原Producer close完成。严格executor termination失败保留费用，后续同owner可观察晚到
termination。独立SDK generation费用、physical request/zombie和Source logical obligation
仍分别结清，backend清理不产生NOT_PUBLISHED或解除retention。多通道完整服务与实际
P1 shared-client envelope配置继续在包1/3完成；本批编译不认证资源上限。


2026-10-13 owned P1 group 费用：一个实际 client generation 预留 finite threads/
connections/FD/memory，多个 Target producer 使用同一 client 并各保留原 leaf 费用；
NativeUse 先于实际 SDK create/subscribe，失败及晚到资源保持原注册。private Host
permit 下 SDK 结束后仍等待本地 read/seek 与创建交接退出，再结清 group 费用。
Source logical、SDK generation、physical request/zombie 三类账各自完成；quarantine
或 backend terminated 不解除 UNKNOWN/checkpoint/retention，也不释放未结束的其它
SDK client。maximumConnections 是当前配置预留，尚未由实际 Broker topology 证明，
完整 config/resource envelope 继续在包1/3，编译结果不认证容量或性能。


2026-10-13 K1 Source SDK费用：self-created source consumer使用同Worker SDKwindow，
构造前reserve，原partial handle/第一次close失败保持原allocation；本地调用计数、
真实SDK组件以及owner I/O结束后才释放。仅SASL自己的引用递减，最后引用的实际login
清理保留receipt；P1/其它Source或Target结束不授权释放此client。configured connections/
fetch与最低费用是预留及结构检查，实际最大batch/拓扑/threads/RSS仍须包3闭合和测量。

2026-10-14 Source collector接capacity：private Verified暴露的retainedBytes是原freeze逻辑
已核对的canonical-input计数，供Source完整snapshot合并边界；不是实际JVM/native分配
或RSS。原冻结/计数校验使用同一Image，Source material bytes含原provider材料及新冻结
Control注册/key和capacity输入。父计划/完整域/physical reservation与paired commit合同
保持；operation read保护cleanup和durable allocation release继续独立。


2026-10-16已裁定、待实现的RECOVERY_PROOF归属：原Catalog物理capacity先有限
reserve完整不可变对象、索引和intent，未知写只重读exact bytes；ADOPTED仍占物理
额度。Source原首次APPLIED把proof owner/ref、结算/slot/attempt、首结果/POSITION、
Source推进与账本放同一native batch。REJECTED/UNKNOWN/重复/失败batch不新收费。
归原Attempt冻结TargetQuotaIncarnation/tenant/lineage/accounting policy，单对象
EVIDENCE_RECORDS=1，EVIDENCE_BYTES=UTF8 key+完整raw signed canonical value+原
recordOverheadBytes，本地owner/ref/真实index或alias按实际记录计STATE。已内嵌同
一份auth/attestation不重复计依赖，另存实物才另计。remainingAttemptCharge/独立
ledger fold只从reserve扣除已被原Attempt唯一owner接管的实物，不双算；执行reserve
释放后proof/ref独立费用保留。新Admission预算须覆盖有限恢复证明上界，旧冻结
allocated/commitment实际不足时归档/提交前拒绝并保留UNKNOWN，不隐瞒到SDK/deploy
窗口、不超扣/重定价/自动改旧预算，不另造补差CONTROL。

新增持久记录须准确表达Admission/观察与Outcome adoption provenance，不假填
originalControlDigest。NV48子标记3已用于anchor-by-attempt alias，不能作为新的
kind3直接复用相同key形状。新Source body携exact key/digest/value digest/length/
mappingId/evidenceId等有界ref；同evidenceId多proof只能认证已选对象后复用或明确
冲突，不能覆盖。未采用intent要证明prepared use永不可能首次采用才可退役。所有
attempt/Source replay/query/history/shared refs都纳入既有ResourceRetireIntent、
Source/Checkpoint/Floor/ProtectionSet及实际删除确认；确认不再引用且实际删除后才
去owner/ref及费用。SDK退出、凭据过期、Owner变化、Outcome APPLIED或单个checkpoint
均不是删除证明。本次只是同步裁决，尚未实施此持久/计费扩展，不执行真实删除。


2026-10-16 TargetRecoveryProofRef提供完整key与raw signed canonical length，
静态上限key2048 UTF8 bytes/proof4MiB，作为后续Source精确实物收费和新Admission
有限预算推导输入。静态ref不证明实物或容量：必须锁外取回完整对象、核原签名/
历史公共输入/bytes和exact key，再按原Attempt冻结policy在首次APPLIED同batch
写owner/ref/alias和费用。当前v7 Source采用被明确拒绝，未新增任何owner/ref、
账本或reserve释放行为；ledger/remainingAttemptCharge/Source batch及Checkpoint/
Floor接线仍待实施。不能将本次4MiB上限当作旧Attempt已预留或用SDK窗口顶账。


2026-10-16 Catalog Root schema2的RecoveryIntent共享原physicalBytes/physicalRecords/
maximumPublications，预留ref+冻结owner+完整未来prepared-use/adoption窗口后才写blob；
预留量不随当前引用数减少，staging/published不退款，UNKNOWN也不退款。物理对象
按UTF8 key+完整raw signed value占用，Root容量增量独立加入原有限预算，Root仍不
超过16MiB。未更改旧capacitySourceDigest/limits或把新对象塞进CONTROL kind。

归档前检查原Attempt冻结accounting/allocated至少覆盖原anchor与恢复proof实际
EVIDENCE实物；这是blob费用下限，不是完整Source采用准入。精确owner/ref/index
STATE收费、唯一实物reserve转移、remainingAttemptCharge/独立ledger和新Admission
有限上界尚待接线，未增加原冻结allocated/commitment、SDK顶账或自动补差。用途
签名proof保存原Attempt及TargetQuotaIncarnation，后续不得借当前Owner重定价。
当前Source仍拒绝v7，Catalog没有recovery ADOPTED/删除/退款入口；所有Source/
Checkpoint/Floor/shared refs和prepared use确定终止后的实际删除义务保持。


2026-10-16 Native恢复归属/费用代码：NV49 owner/meta42独立保留原Admission与
实际Outcome provenance；NV50 ref/meta43 subtag1(mapping+evidence)、subtag2
(Attempt alias)逐实际记录STATE，不与NV48 anchor alias冲突。owner唯一实物按
UTF8 key+full raw signed canonical value+原overhead计EVIDENCE_RECORDS1；owner
另计实际STATE，ref与alias各计STATE。adoptedCharge为这三条实际STATE及blob，
从同原Attempt reserve移出后由独立记录收取，不重复计费；只能由实际Native
owner/ref/alias/原已resolved Attempt关联消耗，Catalog flag不算采用。RELEASED
预算为零，独立proof/ref仍收费；部分retained allocation不得低于尚参与减除的
owned share，否则拒绝而非超退。无自动删除/refund或因SDK退出免账。

新K2 SDK preparation与fresh Source Admission检查actual anchor+恢复key2048/
proof4MiB及三条Native STATE codec有限最大值。只验证调用方提供的冻结allocated/
commitment，不自动增加。旧已APPLIED Admission/mapping/allocated不重写；归档
前须实际anchor+proof+完整future STATE最大窗口，Source采用再核精确actual share，
不足保持UNKNOWN，不挪SDK/deploy费、不增补CONTROL。独立TargetRecordAccounting
和checkpoint ledger fold增加新类型/完整原mapping/anchor/Attempt/first/POSITION/
引用闭合检查；新owner计入semantic dependency digest。checkpoint proof伴随和
全链历史验签仍未接，旧snapshot遇新owner拒绝发布、v7采用仍封闭，不能以必要
编译宣称计费/恢复已验收。


2026-10-16 checkpoint schema5完整保存每个已采用恢复proof的实际raw signed值，
不以owner长度/digest或counter替代外部实物。有限semantic record/byte窗口包含
proof images，单proof<=4MiB/key<=2048，读取前按exact声明长度核read/time/protection
预算，不自动扩大配置；原Admission frame窗口独立。collector与Root Manifest/
candidate/restore校验Native owner/ref/alias与APPLIED原signed Outcome/first/
Admission/evidence/cursor关联，完整对象审计必须原Catalog历史认证及prepared seal。
普通CONTROL-only审计不能越过恢复proof。伴随材料复制不创建新的逻辑Native
EVIDENCE owner，不重复收原blob或嵌入的auth依赖费；checkpoint文件自身按既有
物理保留预算，原owner/ref与staging/adopted charge不因checkpoint而解除。
Source核心v7只接受完整私有snapshot及显式tuple7，实际Root配置/服务链与保护
Floor到真实删除的费用解除仍开放，SDK退出/单checkpoint不代替退役证明。


2026-10-16归档Source准备沿用原SDK producer/reader预算和原有限IO池：实际archive
或复用selected proof前均核BUFFERED复制窗口，不新增未计费IO线程/队列。原Root
provider和scan turn bound固定，finite scan/memory不足保持UNKNOWN。successful
signed image/durable seal保留到原Source handoff结清，不因receipt取消、排队失败
或逻辑Stop伪造实际IO退出/SDK退款；close等待原archive操作与同池continuation
计数归零。Worker结果只留私有已sealed Source/proof snapshot，无SERVICE signer，
不能以任意DTO绕过原proof物理/逻辑计费。实际Source APPLIED自动Catalog adoption/
重启reconcile和完整释放/退役继续，prepared use仍可能首次采用，不允许提前GC。


2026-10-16 Catalog completion由真实Native APPLIED owner/ref/alias/Attempt/first/
POSITION/slot产生的私有Adoption推动，actual Root I/O/当前读Owner权限保持，不
以SDK内存Observation或bool替代。标ADOPTED不改变staging/adopted物理charge，也
不释放proof/ref逻辑费。Source明确REJECTED只使原signed image可重备，原实物/
prepared uses继续收费保留；不宣称全部uses永不能首次采用，更不授GC权限。
maintenance不再为已见first重复handoff，完成/失败/cancel均须原IO退出；normal
reopen与显式关闭先等adoption实际句柄，再退原SDK/material窗口。重启live
checkpoint provider在有限读预算内补记真实Native owners，不新建SDK或另计嵌入
材料依赖。孤儿、所有Source/Checkpoint/Floor/共享引用到实际delete才退费的
完整义务保持，集中状态不提升。

2026-10-16 Root签发配置占用原management.cost.BUFFERED_BYTES中的独立输入份额：
在原CONTROL history/current policy/configuration之外加recovery.maximumInputBytes，
不足时在新key/identity文件读取前拒绝。引用文件最多1024 bytes，manifest的最低
窗口覆盖编码/解析副本、路径和有界issuer/SDK/history索引；实际加载/签发沿原
有限I/O池，不增加client或线程。停止禁新签名，原Worker/SDK与owned I/O退出、
管理native close实际完成后清新私钥引用并退原allocation。该进程输入内存份额
不支付EVIDENCE/STATE或Catalog物理费，不改变原冻结Target reserve和退费契约。

2026-10-16清理任务被活I/O池暂满拒绝不构成实际close/no-start原生退出证明：
保持原cleanup句柄和SDK/material费用，下一轮再投。原生退出条件未满足时仍不
注销physical/mux或开normal successor。OwnedCheckpointIo只在新cleanup task实际
接受后换句柄；shutdown仍报错。没有新增队列/线程/费用项，也不改变外部proof/
Native owner/ref、prepared uses、共享保护或实际delete后退费义务。

2026-10-16共享P1关闭hint/teardown提交被活池暂满拒绝，仍由原Root/Host有界轮次
推进原owner，不创建新client或allocation，不提前释放旧client/users费用。Host
replay-exit只复用实际barrier后已颁的原close permit，actual SDK termination和
所有user/participant静默条件保持；shutdown/真实SDK失败仍可观察。无新容量项、
线程或队列，也不改变外部proof/引用/Floor/实际delete的收费与退费契约。

2026-10-16退役裁定：kind8已采用身份保留原不可变NV47/NV49 Target owner及完整
accounting，不按当前executor/Owner/session改价。staging独立原publication intent/
deployment physical owner来源，不虚构Target EVIDENCE退款。closure/retire intent
均保留blob/owner/ref/alias费；须真实exact delete且Source confirmation首次APPLIED
后才同批移闭合行/精确退款，重复/拒绝/不确定不退。Floor base须保留仍计费owner/
ref与retire/closure并在原blob已删后独立恢复，不能提前退费打破循环。closure/
uses结论/墓碑继续占实际STATE/物理费，原Floor/保护退出后才压缩；本轮仅身份
codec，原子writer/独立fold/checkpoint/实际delete仍待接，无退款或权威提升。

2026-10-16 Root schema3的closure额外占用原Catalog physicalBytes预算：schema3
overhead64加每条实际encoded closure长度+16，连同既有全部blob/intent预留，在
CAS前核总bytes/records、publication/uses数量与16MiB Root上限。uses与完整候选
publication cut继续保留，phase/adoption补记不退款；预算不足拒绝封闭，不移行或
假设原blob已删。后续Native Source intent/confirm及closure墓碑的STATE/独立ledger
仍须实施，现有physical reserve不是Target EVIDENCE/STATE结算证明。

原management allocation还须在投closure I/O前覆盖保留配置/history/recovery输入
加320MiB保守输入窗口，显式有限read budget逐次先收费再读；不放大默认budget。
这仅约束该输入路径，不是测得的RSS/时间或完整最大合法mutation包络。Stop等实际
owned I/O退出后才退原窗口，不因future取消/超时/closure持久化便提前释放。旧远端
put、per-use永久结论、全共享引用及Floor/Pin/no-recreate继续保留原付费义务。

2026-10-16迟到publication帧的Source fence拒绝复用TargetSourceAccounting：新first/
POSITION和SourceAdvance在原native批精确计入Shard root，fence/read-set受原有限
预算约束；不分配Attempt、不改变Message/evidence cursor，不退原外部blob/owner/
ref费。旧first走既有重复POSITION收费，不重写或双收first。此拒绝可避免退役后
读取旧blob的依赖，但不支付或证明尚未实现的逐use结论/retire/confirmation/GC。

2026-10-16完整closed uses的Native读是原management owner的额外输入操作：原
allocation须显式覆盖retained inputs+320MiB保守Catalog窗口+Native reads.maxBytes，
两组read bytes拒绝无限sentinel；复用原池、与closure I/O互斥，不加client/thread。
Native point read先按预算计费，不复制保存全部大first payload；输出仍保留完整
有序集合及Store/cut/fence/first摘要。Stop/cancel不伪造实际退出，actual I/O退出
后才清句柄/原输入并退allocation。此为编码/读取输入预留，不是已测RSS或全包
资源证明；不删blob/owner/ref/alias/first或退EVIDENCE/STATE/物理费，后续durable
uses/Source/ledger/GC费用仍需按实际记录实施。

2026-10-16批准的NV51离线公共副本须首次intent同Native批按实际STATE收费，原
NV47/48或NV49/50及EVIDENCE继续保留；adopted归原冻结Target，staging本地STATE
绑定真实冻结SHARD，外部物理费仍原deployment。确认首次APPLIED才允许紧凑NV52
替NV51并退实际差额/闭合owner/ref/EVIDENCE，NV52仍同原归属收费并保留防复活。
当前context codec已显式携fee owner，拒绝与adopted provenance不符或staging伪
Target；实际NV/独立fold/退款还未实施。格式有128 uses、16MiB closure、64MiB
copy manifest/body及4096/16MiB protections硬界限，仍须Source frame/单行整批/
I/O/空间配置核完整实际峰值，不能把硬界限当已有allocation/default或RSS证据。

2026-10-16 NV51实际表示/费用代码：整份signed intent、实际Source stamp和full
public-copy manifest按完整native key+payload+原overhead计STATE；由context原
fee owner归属，不以“重复字节”免除，不加EVIDENCE或退原blob/NV47..50/refs。
accounting核原冻结accounting及仍在的adopted owner（proof还核exact ref/alias），
独立fold核actual APPLIED intent first/POSITION；NV52/refund还未实施。

Root准备预先核retained inputs+320MiB Catalog窗口+有限Native reads，再加4倍
完整copy估算（actual identity/raw/closure、2MiB公有历史上界与encoding开销），
沿原池串行占用，不涨默认预算或新建线程/client。原I/O退出后才释放Root窗口；
后续服务中的Source prepared input保留/结算还须随原子writer接通。Source frame/
Native单行整批/heap/RSS/空间的完整最大合法包络及真实性能仍待集中验证。


2026-10-16 Native intent store组件沿原TargetSourceAccounting同批计算完整NV51、
first/POSITION/Source/root/Target及tenant费用，不做独立写或原EVIDENCE退款。
Source批准方须先保护完整capacity与copy输入直到commit；实际配置化provider/
writer生命周期仍待接通。独立计费遇NV51逐sealed use核原first/POSITION或永久
fence，缺记录/错Root/改摘要不能靠计费subtotal相等通过；所有point reads沿原
有限read/audit budget，无退役行时无新增该成本。不声称最大合法包络/RSS已测。


2026-10-16 Source held输入现显式计完整退役copy manifest与冻结44-byte key，
在任何完整copy编码前先核actual内部长度的保守上界+基础held bytes是否落在原
maximumBytes。若基础provider已计copy则保守重复，不自动涨默认值或把估算当RSS。
一个原look-ahead持snapshot直至原owned close实际完成，失败保留并阻止ACK/推进；
具体Root准备到Source的持有/预算移交仍待provider/签发接线。过期first的本地分支
只费原SHARD first/POSITION/Source，不产生NV51或退EVIDENCE；counter不足的新intent
不能成功，不改变旧runtime startup所需界限。


2026-10-16 Root preparation的copy不因I/O退出而释放/替换；Source借用及cached
signed image在原Root选择内保留。签发前额外预核4份有界protection/context/
resource/author编码窗口，manifest/key input预算单列入原retainedInputBytes，
私钥文件读取只在allocation之后。Source原输入budget仍显式计copy/key，保守重叠
不自动缩减；整个物理heap/RSS/full-frame/Native/空间最大包络仍未测证。

Source借用只有original.close实际成功才退出；UNKNOWN signed输入须实际Native
first才能本地释放，错误/池拒绝/未退出保留同一窗口。Root最终关闭还等原sign/
release I/O与borrow后才退allocation/清私钥。未发生外部对象/NV退费。实际Source
append/reconcile的所有权及冷恢复历史copy/provider生命周期仍是必做开放项。


2026-10-16 Source retirement task沿原shared OUTCOME_AND_CONTROL实际frame bytes
计费与可服务性门禁，一个pending image，队列失败不退原signed/prepared窗口或
覆盖早先UNKNOWN。Root在排队前持actual handle，正常释放等Native first/action/
registration退出；Stop仅取消未启动I/O，运行者真退出，已停queued task仍由原
共享队列计费直到消费。没有新client/thread/queue；全最大合法包络/RSS仍未证。

state1迟到候选本地STALE拒绝只费新增SHARD first/POSITION/Source/root，不修改
原NV51/owner/ref或退EVIDENCE。Source新批准必须显式tuple，不从签名/副本数据
制造权限；只有必要编译，真实Native计费/恢复/transport与全Source容量仍待集中验。

2026-10-16 历史Source公共copy由原Root allocation覆盖：decode前以原body长度
预核frame窗口，copy读取前再核完整raw/公共输入/closure上界，沿原有限Catalog
读取窗口；原Source loader仍独立计copy/key，未降低其预算。Root单loan与本地
prepared/sourceBorrowed互斥，original.close失败保留窗口，最终关闭等实际读取和
Source借用退出。busy重试沿原Source turn/池且共享首次deadline，不新增调度层。
本轮没有Native状态变化或退费；最大合法包络、RSS及真实恢复计费留待集中验证。

2026-10-16 NV52不保留NV51 raw copy，仅保留完整signed确认及原intent/confirmation
stamp；其原context冻结fee owner/accounting不换成当前Owner。严格record/整帧上界
与decode前body预核已实施，默认Source/Native预算不变。独立fold只按actual STATE
key/payload/overhead收费，核两阶段first/POSITION及原owner/ref/alias/NV51已不存在；
实际NV51差额与EVIDENCE退款尚无确认handler，未声称已完成。同view invariants不是
外部delete许可；真实最大包络/RSS/Native原子退款及恢复仍留集中验证。

2026-10-16 history输入并入原Root retainedInputBytes，独立预留baseline/current/
incoming ancestry及完整parse/verify窗口：minimum=4*(baselineCount+32)*256KiB+
1MiB+4*configuredPathBytes，显式maximum64MiB；不抬默认配置。每snapshot256KiB/
64区间/128总grants，head最多16更新、最多4基线，路径/key/条目均沿原bounded
parser。Source frame窗口另预核，history/copy只允许配对同一原frame/Source proof。
Source hold显式计完整公共proof，original.close失败保留loan/预算，Root最后关闭
等待真实读取/borrow退出；无额外线程/队列/client。当前没有Native写入/退款，
最大合法包络/RSS及Source证明持久空间收费仍未测证或闭合。

同轮补实际body+author长度无复制frame预核，Source hold原计数为负直接拒绝；超
1024作者不为历史匹配复制/反复编码，但须先确认完整coverage才作确定deny。新增
Target引用字段仍受原256KiB snapshot/8192 grant/完整Root窗口限制，不抬默认预算。


2026-10-16 NV53/meta46按完整key/payload/overhead计入实际Source SHARD STATE，
与原Control marker APPLIED first/POSITION、Source推进同Native batch；不转移原
Target EVIDENCE/owner/ref/alias费用。Activation公共材料包含完整prepared/marker/
reader declarations及原actor/keys/reset，Source owned hold显式计保留字节，reader
集合在收集时预核<=64/1MiB，默认预算不抬高。依赖库存/semanticInputsDigest新增
activation inventory（field11），空inventory旧bytes保持；独立fold核真实first/
POSITION及SHARD owner/lineage，并核NV51/NV52原intent严格晚于activation。
companion1..5明确拒NV53，descriptor要求6，因此当前有效marker在写APPLIED前
pending；尚无companion6或完整离线原Root证明/restore。最大合法包络/RSS/原子失败
仍待集中验证；history证明持久空间和确认handler的NV51/owner/ref/EVIDENCE原子
退费及protected GC继续开放，无实际新增Native记录或删除/退款操作。


2026-10-16 companion6将完整NV53/NV51/NV52及原retirement first帧/Source授权链纳
同一个snapshot record/byte界限；公有proof最多33*256KiB+2048。捕获和认证读取均
扣原BoundedReadBudget并核guard/time，不新增线程/队列、配置上限或Native类型。
Native库存逐条bytes比对，避免对大raw-copy行作全量hex临时展开。旧companion1..5
bytes不变；retirement first inventory进入semanticInputsDigest12，旧空库存不变。
实际Source proof的Native原子持久保护及空间收费、restart tip、确认handler中
NV51/owner/ref/EVIDENCE原子退款/GC仍未完成；companion file纳既有Manifest/对象
保护并不证明完整生产包络/RSS或退款正确性。仅必要编译，最大合法输入/失败/恢复
与实际空间账验证仍交后续模型，未执行删除/退款或保护解除。


2026-10-16 NV54真实key/payload/overhead计入原Source SHARD STATE，与first/POSITION/
Source和成功NV51同Native batch，含确定拒绝所用完整history。独立/增量fold逐一核
原first/stamp/owner/lineage/position；descriptor2正向和UNAUTHORIZED first须留proof，
51/52还核intent/confirmation原history。既有EVIDENCE/owner/ref/alias无退款或转移。
Source hold另计完整PublicProof+独立Pin/公钥保留字节，原owned读/close/Stop生命期
不变，默认预算不抬高；Source/Native/Checkpoint最大合法包络与RSS尚未测证。
Dependencies新增完整54库存/digest13，companion6复用其原frame/proof，仍计原全量
record/byte/read/time窗口。无新线程/client/队列，无history GC/delete/退款操作；
proof接受tip重启整合和确认handler原子退款及完整GC仍开放，不能提前释放保护。


2026-10-16 NV55每个精确历史scope一个accepted chain，实际key/payload/overhead及
后继替换差额计原Source SHARD STATE，随54/first/POSITION/Source原子更新；完整
PublicProof上界+bounded stamp+256为有限行界，不抬配置。点读tip及其原54/first/
POSITION避免每次扫描全部历史；不增加线程/client/队列。增量/独立fold核tip当前
原决定及对所有旧54的Source/ancestry覆盖，避免只保留旧pointer伪装恢复进度。
Dependencies新增55库存/digest14，companion6同原HistoryImage比较，Native55和其
原54/first/position仍是保护义务，未新增GC/delete/退费路径。最大包络/RSS/实际
原子失败与恢复尚待集中验证，完整Root资源组合及确认GC继续开放。


2026-10-16 具体Recovery Source hold计frame/history/pin/copy/key真实字节，原Content
maximumBytes与Root allocation分别核完整保留输入和parse/reread窗口。已签exact
copy manifest length+有限开销用于保留输入预核，实际copy后仍核length/digest和大小。
原prepared候选继续占有reservedWindow；Source history/frame以及不同帧copy/closure
须在它之外显式覆盖重叠，不抬默认配置或把旧候选当可释放缓存。匹配帧复用同对象，
关闭保留copy/history独立成功进度；Source commit已有Native54/55和51费用不改。
此轮无新wire/线程/client/队列/删除退款；最大真实包络/RSS、完整进程资源组合及
close/UNKNOWN/真实恢复的测证继续后置，四包/flags未完成。

2026-10-16 CONTROL closure/copy复用原Root allocation、closure有限工作窗口和既有
Source frame/history/pin/copy/key保留计费，adopt补记也接同一有界读预算；未增加
默认预算或线程/client/队列。原CONTROL公共历史export上界沿copy既有2MiB界限，
缺exporter/超界为未知，实际copy/context及Root工作窗口分别预核。Source具体hold
复用copy/history独立关闭进度，正向CONTROL不加载Recovery archive，deny不取blob。
无Native CONTROL投影、owner/ref移除、EVIDENCE退费或GC；完整共享引用收费与
CONTROL签名准备/确认退款闭环仍待实施，最大真实包络/RSS/故障恢复集中验证后置。

2026-10-16 CONTROL NV51新增copy STATE仍按原context冻结Target owner/accounting
收费，Native47/48与alias及原EVIDENCE收费保留。增量与独立ledger从同一selected
View有限遍历该kind全部ref keys，相关digest逐个实际mapping/adoption/Attempt
核对，applied uses双向齐全；预算耗尽不能当range end或无共享引用。不新增索引/
格式或抬默认额度，冷退役路径的大scope预算/RSS仍须集中验证。
关闭前Root allocation现覆盖原retained inputs+Catalog closure窗口+Native read
上界；预检凭真实Native结果/永久Source fence与终态Attempt，Root cut CAS不符则
重试，无额外线程/队列。只补记选中对象phase并冻结引用，不移动owner/ref/alias，
无confirmation/EVIDENCE退款/GC。CONTROL原子故障、差额收费和恢复仍未测证。

2026-10-16 CONTROL Native ClosedUses与copy/context进入原Root preparation slot，
不增并行候选或缓存。Native read预算、Catalog closure窗口、完整resource identity/
copy parse/reread窗口在读取前覆盖；creator未知时用已有codec有限identity上界，
不生成临时mapping身份，原默认额度不变。签名另覆盖原signingWindow，Stop/Source
borrow/signed UNKNOWN仍保留原责任，真实first及append退出前不可release。两类
证明只在实际releaseLocal时清空；原copy Native STATE/owner/ref/EVIDENCE收费路径
不改，无退款/GC/新线程。全进程最大包络/RSS、故障原子性及真实恢复仍待集中验证。

2026-10-16 staging物理reservation仍归原持久Catalog capacity root，新ref精确绑定
原namespace/root key/storage binding/capacitySourceDigest，独立派生owner digest；
不建新预算owner/UUID，也不改Root1..3或原originDigest。Actual managed SDK只多留
固定32-byte binding，ref/新provenance沿已有有限codec/Source/copy界限；不抬默认
预算、不加时间服务/线程。借入SDK缺原binding保持未知。
Native staging copy/墓碑STATE只能选该Source实际冻结SHARD allocation/accounting，
不伪造Target/EVIDENCE owner；同exact对象有owner/ref/alias或任一APPLIED use拒绝。
完整range/first/fence预算不足不能当空集，相同digest的另一exact key费用保留。
Stage2需原intent前descriptor4，增量/独立ledger同核；actual Root staging copy及
物理确认/原capacity-root退账、Native退款/GC仍未实施，最大包络/RSS验证后置。

2026-10-16 ReservedStaging copy/Source输入复用原完整byte预核与loan/owned-I/O，
实际capacity/closure/phase/raw/version多次读取均受同一finite Catalog读预算；失败/
Stop不虚构成功或释放未退出的原SDK责任。Proof original authorization accessor仅
返回既有公开material摘要，不新建历史root/证书/Target费用。原planned Recovery
frozen owner只验来源；实际staging STATE仍由Native核真实Source SHARD，物理费仍
归原capacity root。无默认额度/线程/队列/Native格式变化，最大包络/RSS和关闭/
确认退款/GC仍待集中实施/验证。

2026-10-16 staging准备从实际Native SHARD incarnation冻结STATE费用归属，不伪造Target。
完整uses/owner/ref/alias读均受finite native budget，Catalog原capacity/reservation与
public copy读受同一finite catalog budget；INCOMPLETE不可作为无引用。Root在I/O前预留
原closure/native和完整resource/copy窗口，再复用单slot/signing/borrow/UNKNOWN/release
责任；Recovery subtype仍须原archive。物理预算仍归原capacity root，准备/签名不返还
payload或record费用，也不构成关闭/no-recreate/确认/退款/GC；最大包络/RSS集中验证后置。

2026-10-16 marker费用裁定：替换前须原capacity root预留actual marker及新增Root元数据
有限峰值；marker可能因完整Source metadata比旧value大，不得假定只减bytes。旧publication
origin/hash/bytes不改写，用新投影记录实际marker。首次有效Source APPLIED确认才沿原规则
结算逻辑EVIDENCE和STATE，物理确认未apply时NV51/逻辑费用保守保留。物理账只返真实消失
payload差额，key+marker+闭合防复活元数据继续原root bytes/records/publication容量，不
压力逐出/超额写。新codec固定有限上界并保actual payload/marker长度，但真实Root峰值/
projection/退账和确认apply尚未实施；无server fencing最终record/key回收仍不具权限。

2026-10-16 确认业务编辑按原before/after设计：NV51替NV52，已adopted owner47/49
及全部闭合ref48/50和alias删除，拟由同一SourceAccounting精确计算唯一EVIDENCE与
STATE差额及相应owner/tenant counters；staging仅实际SHARD STATE。此静态入口尚无
live确认Source/Root provider，未发生或实测退款。CONTROL shared refs全部有限扫描，
同一anchor alias不重复业务删除，孤立alias/仍存proof依赖/预算耗尽拒绝。原counter/
record/byte额度不默认提高，实际多incarnation费用和峰值须集中验证。marker物理bytes/
records与Root元数据继续原capacity root，Native编辑不授物理退账/marker GC。

2026-10-16 Root4 marker预留与原publication物理账分列：原Intent/RecoveryIntent bytes/
hash/origin不改，原key+payload+record/publication槽继续计费。额外预留marker value
超过旧payload的正增量，以及marker reservation完整meta、未来observed evidence/time
与同Source family确认引用窗口，均受原limits/16MiB Root/physicalBytes/records约束；
pending不退payload差额、不释放record、不产生Target费用。实际read/CAS受finite Catalog
预算，Native read受finite Source预算；Root4实际读还核原SDK namespace/root key绑定。
原Root-owned task与buffer/UNKNOWN退场接线、actual payload操作/Source确认与物理结算
仍未实现；元数据reread只证明pending存在，不能证明旧SDK put已退出或借此归还额度。

2026-10-16 marker metadata窗口在原Root allocation内预核完整Source frame/Native/Root
峰值，单slot持有直至原success handle释放或fault cleanup；其它retirement/Source loans
不借用该窗口。无Catalog-start失败只释放新局部输入，不替Source SDK退出自证。进入
Catalog后的未知请求即使数据matching也不退额；Admin已关闭仍不能当Oxia终止。原Client
经原backend转给实际Oxia owner，要求同Worker resources和同预算池，max holds来自既有
maximumClients，无新默认额度。Oxia actual termination/cleanup task退出才闭原Client；
关闭失败仍持charge/firstFailure，Process由既有顺序继续清理。此本地费用交接不动Root4
持久bytes/records/publications，不授payload差额/Target账本退款或root/marker GC。
最大RSS/并发普通业务窗口和故障恢复尚待集中验证。
managed Catalog正常及构造失败关闭也保原Client Registry输入费用到实际SDK termination；已released费用不得重新登记为活的hold。该保留不改原额度，borrowed backing不准入marker但保旧close。

2026-10-22 Root5与guard费用：关联reserve为完整binding编码+16字节，guard永久预留为
完整policy bytes+128字节及exact guard key bytes，另计一个物理record；Root自身原reserve/
publication/raw/marker bytes保持。initial与LIVE固定宽度version/hash保证同峰值，guard
PENDING→READY不再临时借额度；fresh首guard put前验证原root+guard全部峰值，legacy先在
实际Root CAS reserve再put guard。容量不足无put，unknown不退，曾READY/guard/关联不能GC。
原allocation/limits/source不能随签名或nonce重定价。Root5空closure原地保64字节窗口。
Root opening先核retained inputs+原完整closure/root window；真实Registry owner在Catalog
构造前捕获，metadata/guard或更早session/history失败的Client也保至实际SDK termination。
外部allocation authority须自己承担有界transport/输入责任，不由此新建服务或借Root预算。
物理退款、Target账本结算与完整RSS/并发/故障恢复验收仍未闭合。

2026-10-22 Source confirmation同批费用：实际opaque provider observation与原完整Source
grant/history/activation批准后，NV51→NV52、闭合owner/ref/alias与history/tip/first/
POSITION同TargetSourceAccounting批次。仅首次APPLIED沿冻结fee-owner/counters结算，
拒绝保原NV51/费用，UNKNOWN不写成功，重复first不再业务转换。Source snapshot预核完整
observation/history/public-key有限保留字节，仍共用原单pending queue/SDK/window，不新
增预算/线程或队列。当前没有实际receipt producer/物理操作，因此未发生这类实际结算。
物理Root账独立待接：真实payload差额只能在原可恢复capacity Root幂等结算，重复观察
不得双退，marker/key/Root关联/guard/records/publication额度保留；新观察不退旧SDK仍
持有的inputs。显式条件拒绝/SDK退出均不授最终GC，完整资源/并发/恢复验收继续后置。

2026-10-22 Recovery事实采集沿调用方原预算：publication完整输入上限64MiB及exact
key、Pin上限4KiB及exact key在实际SDK读前计入共享有限read budget；全image认证按原
physical/quota/ledger/semantic限额计算checked输入窗口，原Root须在I/O前reserve。
同时保留publication decode与1..3份认证输入窗口，范围是输入/解码估算，不声称RSS。
原SDK/image实际held责任不转移、不以本地proof构造或close退费；无默认预算/新队列。
capture及重读检查elapsed，预算耗尽/投影变化不生成可用事实。尚未物理操作或结算差额。

2026-10-22 actual physical producer费用：原Root在首个物理任务前核retained inputs+
原Root closure window+完整publication/1..3 image认证窗口+有界Native与实际frame/marker
编码窗口，无默认额度或新pool。GET前按原payload/marker两者较大的上限收费，拒绝读回
也可能返回原payload，不以期望marker小值漏算。原pending marker metadata预留保持，
物理替换后尚不结算差额，原bytes/record/publication及marker/key/guard继续保护。
私有observed receipt不证明任何旧UNKNOWN已退出，也不释放旧SDK inputs。Root停止/
失败/方法返回后的actual admission随同一个原Client预算项交原Registry SDK owner，
复用有界identity map（每Client至多一个hold），SDK真实terminated后才转发close并释放
input；失败保同handle/费用重试。SDK终止可先释放其native资源，未关的admission/input
仍使cleanup未完成。原Source/image外部责任保持原owner。完整Source确认与可恢复幂等
physical difference结算继续开放，未发生实际退款或生产容量结论。

2026-10-22 Root6计费转移：旧publication/recovery的raw valueBytes/key/记录/原指纹
保持。每个pending marker的blob delta为max(0, markerBytes-payloadBytes)，防实际替换
先超预算；保存actual Native confirmation引用后delta为markerBytes-payloadBytes。
Root总量始终从每个唯一reservation的状态重新求和，不累减balance，所以重复/并发/
丢响应/重启不会二退。更大的marker保持正差额，相同大小为零，较小marker仅在首个
APPLIED Source后释放真实payload差额。原Root/guard、原publication/record额度、closure、
marker/key及整份metadataReserve都保留，Native账的NV51→NV52仍由原Source批次独立结算。
metadataReserve始终按原pending wire1及已预留的future Source reference窗口计算，Root6
消耗该窗口不再次加价/退款，不改allocation/limits/capacity source或默认预算。新Root6
只有actual原Native52/full first/POSITION/history/uses/actual5、current Root资格/目的及
exact persistent marker version/bytes才可第一次转换。REJECTED不转换，UNKNOWN不清旧
SDK/slot/input，新Root已结算引用只读幂等无新退款。费用核验仍需集中真实恢复验证。
局部操作预留原Root输入+完整Root读写窗口+bounded Native输入和frame编码重叠，Source
本身first/POSITION与Sdk输入不随物理差额一并回收；无新增池、后台扫描或预算放大。


2026-10-22 冷确认输入：历史credential仅认证原Source帧，不产生新物理条件操作或直接
credit。完整Source窗口包含原frame/history/Ed25519 key和actual Native51 canonical bytes；
Root事先核完整closure、显式maxRecoveryInputBytes、actual Native read窗口与frame余量，
实际1..3份已持有image认证窗口超界即拒绝，资源仍由原image owner保持。Cold仅释放本次
实际取得的admission，不误关热payload或无grant分支的外部hold；失败/stop保同Root SDK
termination handoff责任。NV52成功及Root6 strict settlement仍分别必需，旧Source hash/
time/marker version不改；历史证明本身不能退款/重签/热转换或消除旧UNKNOWN SDK责任。


2026-10-22 启动资格预算修正：原Root scope读取与完整lifecycle文件读取/解码/验签
共用调用方同一BoundedReadBudget，不在中途重置deadline。文件读取前按canonical路径
bytes和MAX_HISTORY_BYTES=32768预扣一个record/输入上界，读取后与验签后各复核原
elapsed/current；不足或已超时不得创建Admin或发布可用资格。独立Inputs.load入口也
必须取得显式有限预算。普通有界文件/不跟随symlink/前后身份校验、原SDK费用和失败
owner责任保持，不因deadline拒绝认定尚未退出的I/O已终止。


2026-10-23 原生回收请求采用type14/body9。UnusedAttemptReserve只冻结完整预期Budget
和Floor；不能由codec、phase或Floor DTO减额度。实际retainAfterCheckpoint仍须全部
reserved writer已结束、最新相关写入受Floor覆盖且本次Source/sequence严格晚于Floor，
与新history/first/POSITION和真实before/after charge同批。ADMITTED/UNKNOWN不动；
后续retained实占只按真实已删分类/费用减少，独立SDK/zombie/外部provider责任不释放。
当前无Native写者/减费实现，本批不改变任何存量账本。


2026-10-23 新原生回收后态的计费必须保实际Source决定：tuple9 activation之后的
RETAINED Budget，从其精确mutation定位POSITION、APPLIED first、Native54v2和原
UnusedAttemptReserve，固定revision+1、owner/accounting/commitment/allocated/原
resolvedAt及Floor digest；Source严格晚于被核Floor。完整恢复反向检查APPLIED组内
Budget不可遗漏，不能把已删Budget当零账。原早期状态/收费不改，本只读关联不减少
commitment或SDK/zombie费；实际Source批次与真正reserved-writer结束证明仍未接通。


2026-10-23 BASELINE逻辑预留写者闭合采用主会话明确裁定：已认证materialized ordinary
BASELINE Admission与同历史完整Owner的definitive初始Outcome，实际APPLIED first/
POSITION，完整expected Budget且mutation==resolvedAt，无open/不明Attempt别名，
已提交Source ingress fence覆盖两帧原deadline。无K2/native/P1 Journal/后置proof
义务；不要求当前Owner等于历史Owner。逻辑写者限定Admission首次预算创建、原
Outcome首次预算转换及同完整帧callback/handoff重试；新增resolved-allocation写者
必须扩展本规则，不默默继承。后续重复POSITION属SHARD独立费用，不借已退Attempt
reserve；不据此释放SDK/physical/zombie，也不证明payload被删或remote不可重放。
TargetResourceReclaimStore已将上述实际Native校验与原Source私有上下文、独立history/
activation、真实Catalog/Floor/Pin/full-image和原held未来准入保护接至首次batch。
成功只调用retainAfterCheckpoint保持allocated/原记录、转RETAINED；新history/first/
POSITION仍收费，与预算before/after的primary/tenant/total/aggregate同批。整组任何
expected改变只持久STALE、零phase/退款；保护改变则不提交。非此子集仍Unavailable。
该Native写者代码不等于部署provider/自动签发/全部回收完成，且尚无运行验证。


2026-10-23 请求端的有界候选/配置签发/Prepared/原Source提交不产生账本减费。
准备中的配置、key、签名及完整镜像窗口必须由原I/O/资源owner保留到真实阶段退出；
有限maximumInputBytes/heap上界或future.done不构成实际额度或释放证明。原外部
future-reader/Pin/image held保护需持续到exact Source first和handoff action均结清。
Source仍于实际first前独立采集原用途/实际Source与动态保护并同批核全值/phase/账务；
GC opaque Prepared不能用作Source Protection。新请求只接受仍为当前的实际Floor，
不借历史回收决定签发新GC请求；签发/重验失败不写Native、不退款。


2026-10-23 自动请求端的实际本地输入额度：原 process 按每个 Source 一个原 GC owner
登记有限窗口，与原 channel input 预留合计不超过 certifiedJvmHeapBytes；冲突/超界
在 I/O/签名前拒绝，原 owner 的真实 cleanup 与 Source handoff 未结清时保留窗口，
进程资源关闭也必须等这些原窗口归零。这不是新的 SDK client、Target commitment
退款或物理释放。原 InputProvider 必须在该窗口内加载/保留完整稳定镜像和准入保护，
数值配置本身不提供 external admission。normal drain 由原 writer-entry 互斥门证明
no-start 或由实际 Source first + action/registry exit 证明结算后才能 close；provider
partial cleanup、失败 close、queued/running/UNKNOWN 均不得被 future.done 代替。
已进 writer 的未知请求仍未知。按主会话后续裁定，原 GC 准备借用可在实际隔离与
所有原 I/O/Source authority/action/backend 退出后关闭并仅退本地 input reservation；
不需要 durable handoff 日志，不把 backend termination 单独视作退款/删持久保护
的依据。Source 未来出现原帧时仍须独立重新取得完整实际权限/保护。


2026-10-23 GC-local 不跨池退款：STOPPED_FOR_REPLAY 仅表示原 GC 准备借用和本地
输入窗口已真实退出，UNKNOWN/no-first 保持原义；原 Source frame 若稍后才出现，
业务/账务决定只由新 Owner 的实际 Source apply 执行。独立 apply hold 与全部持久
保护不由旧 Prepared 转交或删除。queued withdrawal 仅从原有界队列精确减本地
record/bytes，不减 Target commitment/allocated、SDK/native/physical/zombie；active
Turn 的原资源 lease 仍由其真实退出机制结算。失败 close/cleanup 时本地额度仍保留。


2026-10-23 旧 Pin 镜像内保守 commitment 的存在，不阻止当前 unused commitment 在
完整当前 Floor/actual Native/held 资格下释放，也不使旧副本再次取得全局资源额度。
当前 Floor 仍提供原 logical writer closure，旧严格祖先按其真实 Source cut 做全
前态一致性认证；原记录/allocated 与 Pin/恢复保留责任完全不减。后续 record/payload/
terminal/result 的实际删除不能继承本规则。Floor 已含回收决定时，原 mutation stamp
与新实际 Source 批次分配的 stamp 全值相符才调用 retainAfterCheckpoint，费用变化仍
由原 first/POSITION/history/primary-mirror-total-aggregate 同批结算，任何不符不部分退费。


2026-10-23 TerminalPolicySemantic1/原 Retry publication2 只提供未来 inline release
所需的冻结语义与原 Source use 内容，静态摘要、deadline 算术或配置值均不减
RETAINED payload、Message STATE、owner STATE、allocated、SDK/读 buffer/历史费用。
原 retained Source/time/fence、全部实际引用与 held reader/Pin/恢复安全 cut 未闭合时
保留原费用。后续 kind2 只能在真实 Source 原子删除 exact primary Message 并转换
owner RELEASED 后，由原 frozen before/after 同批结算；本步没有该 writer，没有退款。
旧 binding/checkpoint 中 inline 副本仍保留原历史费用，不由 terminal policy 授新读取权。


2026-10-23 body10读路径计费约束：INLINE RELEASED owner的STATE继续按原frozen
accounting计费；phase不再足以自证合法。只读账务需实际APPLIED tuple10/descriptor7
first/POSITION/Native54v3及exact retained owner→RELEASED、primary缺失、原terminal
metadata hash/version/closed-runtime和Floor关系；完整ledger也反查每个APPLIED kind2
不能遗漏owner。companion9原策略/历史认证仍独立必要，纯codec或声明grant不能授权。
本步未接positive删除writer，未减少payload/Message/SDK/reader/历史费用；后续仅真实
同Source原子批次删除并转换owner时，才能由原before-after计费链结算。

2026-10-23 body11实际Source writer已接入上述同批删除/转换；计费仍只由原精确记录
before/after重建，不接受调用方refund。完整signed请求及SourceFacts由Native54v4的
STATE承担原费用，first/POSITION、owner STATE、terminal/binding/history和物理checkpoint
副本仍各计自身费用；释放payload不抵消证据、SDK或read buffer费用。lifecycle4/companion10
持续携带同一原body11，不额外建立旁路日志。账务、独立ledger和查询会核capsule原
APPLIED first/POSITION依赖，后继Floor不能因Message消失丢弃。实际动态reader/Pin准入
保护尚待具体provider装配，缺失仍不可回收；编译不构成已发生退款或实际恢复验证。


2026-10-23 kind3：Native记录删除只退该实际记录的frozen贡献，不关联猜测Attempt分配。
RETAINED allocation首批从实际已确认删除的Recovery owner推导adoptedCharge：在独立
owner/ref存在时，Budget contribution原已抵扣这份消费；确认移除它们后，剩余reserve
恢复承担该份费用，kind3一次性减少对应allocated才真正结束该付费义务。原Source/
Native54结算链按Budget+confirmation key去重，不对同一旧receipt反复减额。没有精确
归属/完整性/一次性依据的余额继续收费，不能因表里缺行归零。0余额转RELEASED仍保NV28
槽位；新Source/capsule/Native历史、first/POS/SDK/物理副本仍各自计费。所有实际delta
仅由原同批before/after计算；完整协议/窗口/Root/Pin/读者责任见Registry，不由纯DTO授予。


2026-10-23 OBJECT Source核心：Native56 pending intent按原冻结owner/accounting独立收取
STATE记录费；原RETAINED owner、primary引用和payload retained bytes在intent/物理操作
未获Source确认期间全部保留。type14 kind4/action2必须核exact intent与实际hot或独立历史
provider见证、真实reader/writer/Pin保护，才同Source原子删除primary/NV56并owner RELEASED。
TargetRecordAccounting与full ledger/Source history局部投影辨识pending和确认后态，保留
原reservation、terminal、first/POSITION、Native54/55与相应费用；既不退款Attempt allocated，
也不把记录费等同payload byte费。writer/activation尚未开放，不构成实际回收/退费授权。


2026-10-23 D接受事实边界：OBJECT intent schema2仅复用实际已接受的Native38/first/POS/
binding等完整事实，不新增接受ledger或退款通道；COMMAND first冻结Target归属，POSITION
按原Source SHARD归属核验。原依赖仍保留并各计自身费用，D opaque收据不等于新当前删除权。
Native56/primary/owner与独立Source确认的精确before-after结算规则不变；真实provider历史
或动态保护未提供时仍保费用。descriptor10登记能力不意味着已激活或实际完成退费。


2026-10-23 未提交OBJECT回收：原EXPIRED/ABANDONED RETAINED owner持续按预约预留量保留
payload charge；local expiry/closure不是新Source成功帧。body14 action3只新增实际Native56v2
STATE及原Source first/POS/54v7/55的精确费用，不退原payload/reservation费用。完整上传关闭/
inventory与所有实际删除终态经独立Source认证后，action4原批次删pending、owner RELEASED，
按原冻结accounting重建counter/tenant mirror/total/aggregate。没有Message primary可删，
不动Attempt.allocated、不以空表猜零；NV38/binding/原first/POS/因果/history仍各自收费。
最大32版本/4MiB清单及未来删除凭据需先容纳；shared held/hot/镜像/签名额度不足在DELETE前
拒绝，不提高默认预算。持久provider关闭/未知远端操作责任不因local loan退出或Source减额
消失，RELEASED后不可重开原上传generation。真实部署资格与全部集中验收继续OPEN。


2026-10-23 Anchor allocation：原Admission已预留并由NV47独占实际blob份额；kind8确认
移除owner/refs/Attempt alias后，该份额仍留在Budget.allocated，不能仅凭缺行退款。
body15 kind3/action3/schema2以实际NV52完整Anchor provenance、creator Admission/NV45及
原APPLIED删除first/POS作为结算basis，Source只减原owner.blobCharge。独立Native行费
仍按kind8实际删除和type14新写分别计费，不混作allocated。原Recovery adoptedCharge规则
保持，Protection/共享引用者/staging不借此退款；其它无不可变归属/终态basis余额保留。
每个原owner share只能在实际APPLIED Native54 before/after链结算一次，保后继部分/最终
释放与RELEASED Budget槽位费用。默认资源窗口不提高，真实准入/历史和全部运行验收后置。


2026-10-23 §15实际Source接线：body16 action4只消费原APPLIED Target Close及actual first/
POSITION作为不可逆drain原因；zero grant不是生命周期意图。DRAINING保持原费用/身份，
不影响已承诺Claim/Admission/Outcome/旧Attempt排空。晚到新binding据真实drain/退休历史
有序TARGET_CLOSED拒绝；后来grant扩大不复活旧owner。

独立完整fold除重算费用还统计每个owner的实际业务行数，含零贡献；action5在原§15.4
全部保护成立时只删除真实descriptor与exact零grant有效引用。固定descriptor STATE/
incarnation-cardinality及grant inventory slot按实际before/after减额，counter tombstone/
Target total与其root槽位费保留，Source新增history/first/POS费用不归已删身份。旧Control
first的不可变allocation快照仍是历史事实并归原Source收费，不伪造新current owner。
账务装配时只验证原真实descriptor-only counters及exact typed删除投影，真正持久/冷读
继续要求原retire Source的真实双零counter；不以投影或数值单独授权删除。其它实际记录/
零费用引用存在、原writer/读者/Pin能力未提供或closed-group尚未实施时都继续保费用。


2026-10-23 后续COMMAND POSITION叶子：body17 action6只删严格晚于实际first的独立
physical audit；原first/首次来源POSITION及其它业务/history依赖保持。其原SHARD owner/
accounting/tenant/lineage和EVIDENCE bytes/records按实际before减额，新GC Source first/
POSITION/Native54/55按各自真实类别另计，不能把EVIDENCE退款解释为全局净空间减少或
allocated结清。原signed Route/TimeFence关闭完整physical-query保留窗，完整实际保护
和Source原子账本仍必需。COMMAND（包括REJECTED）与SYSTEM first的防重义务继续收费；
本次不把完整ID事实换成另一套永久收据或缺行证书，整域关闭仍由原包4承担。
