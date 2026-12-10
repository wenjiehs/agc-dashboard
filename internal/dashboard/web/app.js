"use strict";

const q = selector => document.querySelector(selector);
const text = (tag, value, className) => {
  const node = document.createElement(tag);
  if (className) node.className = className;
  node.textContent = value ?? "";
  return node;
};
const append = (parent, ...items) => {
  parent.append(...items);
  return parent;
};
const group = (title, parent) => {
  const section = append(text("section", "", "region"), text("h3", title, "section-title"));
  parent.append(section);
  return section;
};
const button = (label, action) => {
  const control = text("button", label);
  control.type = "button";
  control.addEventListener("click", action);
  return control;
};
const badge = (label, warning = false) => text("span", label, warning ? "status warning" : "status");
const row = (label, value) => append(text("div", "", "row"), text("span", label), text("code", value));

const views = {
  agents: ["Agent 总览", "从 Agent 查看版本、会话和运行实例。"],
  issues: ["异常队列", "按对象聚合当前仍可读取的 Kubernetes 警告。"],
  catalog: ["能力目录", "查看模型、工具、Skills 和 MCP 版本，以及已发现的 Agent 使用方。"],
  instances: ["运行实例", "查看 Sandbox、Cube Pod 和关联的 Kubernetes 对象。"],
  pools: ["模板与沙箱池", "查看集群报告的模板、沙箱池和副本就绪状态。"],
  recovery: ["快照与工作区", "沿快照、恢复目标和持久卷查阅对象状态。"],
  capacity: ["容量与放置", "比较节点可分配量、实际指标与 Pod 申请量。"],
  performance: ["启动性能", "根据对象时间戳比较不同版本的 Pod 启动耗时。"],
  network: ["网络与接入", "查看 Service、EndpointSlice、网络策略及 Pod 身份关联。"],
  acceptance: ["验收与操作", "提交隔离的 Cube 测试任务，查看实际快照与恢复反馈。"],
  resources: ["资源与权限", "检查 API 已发现的资源、可读范围和原始对象状态。"],
  history: ["观察记录", "回看 Dashboard 连接后实际观察到的变化。"],
};
const router = { view: "agents", selection: "", object: null };
let data;
let previousResponse = "";
let refreshing = false;
let refreshError = "";
let plannedChange = null;
let changePending = false;

function label(ref) {
  return [ref.namespace, ref.name].filter(Boolean).join("/") || ref.uid || "未知对象";
}

function scoped(items) {
  const ns = q("#namespace").value;
  const query = q("#search").value.trim().toLowerCase();
  return items.filter(entry => (!ns || !entry.namespace || entry.namespace === ns)
    && (!query || entry.search.toLowerCase().includes(query)));
}

function matchingEvents(ref) {
  return data.events.filter(event => ref.uid ? event.object.uid === ref.uid :
    event.object.kind === ref.kind && event.object.namespace === ref.namespace && event.object.name === ref.name);
}

function byRef(ref) {
  const pool = Object.values(data.resources).flat();
  if (ref.uid) return pool.find(obj => obj.uid === ref.uid);
  return pool.find(obj => obj.kind === ref.kind && obj.namespace === ref.namespace && obj.name === ref.name);
}

function openObject(object) {
  router.object = object;
  draw();
}

function objectLink(ref) {
  const match = byRef(ref);
  return match ? button(label(ref), () => openObject(match)) : text("code", label(ref));
}

function record(key, title, sub, namespace, search, show) {
  return { key, title, sub, namespace, search: [title, sub, namespace, search].filter(Boolean).join(" "), show };
}

function recordForObject(obj) {
  return record(obj.uid || (obj.resource + "/" + label(obj)), label(obj),
    [obj.kind, obj.phase, obj.attributes?.session].filter(Boolean).join(" · "),
    obj.namespace, Object.values(obj.attributes ?? {}).join(" "), target => showObject(obj, target));
}

function showEvents(events, target) {
  const section = group("原始事件", target);
  if (!events.length) {
    section.append(text("p", "当前观察范围没有关联事件。", "empty"));
    return;
  }
  const list = text("ol", "", "trail");
  for (const event of events.slice(0, 30)) {
    list.append(append(text("li"), text("strong", event.reason), text("p", event.message),
      text("small", [event.time, event.type, event.count + " 次"].filter(Boolean).join(" · "))));
  }
  section.append(list);
}

function showObject(obj, target) {
  append(target, text("h2", label(obj)), text("small", [obj.kind, obj.created].filter(Boolean).join(" · ")));
  if (obj.phase || obj.reason) target.append(row("当前状态", [obj.phase, obj.reason].filter(Boolean).join(" · ")));
  for (const [key, value] of Object.entries(obj.attributes ?? {})) target.append(row(key, value));
  if (obj.references?.length) {
    const section = group("关联对象", target);
    for (const ref of obj.references) section.append(append(text("div", "", "row"), text("span", ref.kind), objectLink(ref)));
  }
  if (obj.conditions?.length) {
    const section = group("对象条件", target);
    for (const condition of obj.conditions) {
      const details = text("details");
      const summary = text("summary", [condition.type, condition.status, condition.reason].filter(Boolean).join(" · "));
      section.append(append(details, summary, text("p", condition.message || "没有附加说明"), text("small", condition.time)));
    }
  }
  if (obj.kind === "Service") showServiceUsage(obj, target);
  if (obj.attributes?.acceptanceProbe === "true") {
    const actions = group("验收操作", target);
    const request = {namespace: obj.namespace, source: obj.name, sourceUID: obj.uid};
    if (obj.kind === "Pod") actions.append(button("预览暂停快照", () => openChange("为验收实例创建暂停快照", {
      ...request, action: "snapshot-probe", name: "pause-" + Date.now().toString(36),
    })));
    if (obj.kind === "PodSnapshot") actions.append(button("预览恢复", () => openChange("恢复验收实例", {
      ...request, action: "restore-probe", name: "restored-" + Date.now().toString(36),
    })));
  }
  showEvents(matchingEvents(obj), target);
  if (obj.kind !== "Pod") return;
  const logs = group("Pod 日志", target);
  const log = text("pre", "", "evidence");
  log.hidden = true;
  const names = Object.keys(obj.attributes ?? {}).filter(key => key.startsWith("image/")).map(key => key.split("/")[1]);
  const containers = text("select");
  containers.setAttribute("aria-label", "容器");
  for (const name of names) containers.append(text("option", name));
  logs.append(containers, button("查看最近日志", async () => {
    log.hidden = false;
    log.textContent = "正在读取";
    try {
      const query = new URLSearchParams({namespace: obj.namespace, pod: obj.name, uid: obj.uid, container: containers.value});
      const response = await fetch("/api/logs?" + query);
      const content = await response.text();
      log.textContent = content || "日志为空";
    } catch {
      log.textContent = "日志请求失败，请重试。";
    }
  }), log);
}

function showServiceUsage(service, target) {
  const section = group("声明依赖此 Service 的共享能力", target);
  const fullName = label(service);
  for (const asset of data.catalog.assets) {
    if (!(asset.serviceRef === fullName || (asset.namespace === service.namespace && asset.serviceRef === service.name))) continue;
    const users = Array.from(new Set(asset.references.map(ref => ref.namespace + "/" + ref.agent)));
    section.append(row(capabilityType(asset.kind) + " · " + asset.name + " " + asset.version,
      users.join("、") || "在当前范围未发现 Agent 引用"));
  }
  if (section.children.length === 1) section.append(text("small", "当前范围未发现声明引用。"));
}

function showNode(node, target) {
  showObject(node, target);
  const metric = (data.resources["nodes.metrics.k8s.io"] ?? []).find(item => item.name === node.name);
  const sample = group("实际资源使用", target);
  if (metric) {
    sample.append(row("CPU", metric.attributes.cpuUsed), row("内存", metric.attributes.memoryUsed), row("采样", metric.attributes.sampleTime));
  } else {
    sample.append(text("p", "未读取到该节点的 Metrics API 样本。", "empty"));
  }
  const children = group("已观察到的调度结果", target);
  for (const pod of (data.resources.pods ?? []).filter(item => item.attributes.node === node.name)) {
    children.append(append(text("div", "", "row"), objectLink(pod),
      text("code", [pod.attributes.applicationCPURequested, pod.attributes.applicationMemoryRequested].join(" / "))));
  }
  children.append(text("small", "申请量仅包含已读取 Pod 的普通应用容器。"));
}

function performanceRecords() {
  const cohorts = new Map();
  for (const pod of data.resources.pods ?? []) {
    const { runtimeClass, agentVersion, PodScheduledAt, ReadyAt } = pod.attributes;
    const created = Date.parse(pod.created);
    const scheduled = Date.parse(PodScheduledAt);
    const ready = Date.parse(ReadyAt);
    if (!runtimeClass || !Number.isFinite(created) || !Number.isFinite(scheduled) || !Number.isFinite(ready) ||
        created > scheduled || scheduled > ready) continue;
    const runtime = runtimeClass + " / " + (agentVersion || "版本未声明");
    const key = pod.namespace + "/" + runtime;
    const items = cohorts.get(key) ?? [];
    items.push({pod, created, scheduled, ready});
    cohorts.set(key, items);
  }
  const p95 = series => {
    const sorted = [...series].sort((x, y) => x - y);
    return (sorted[Math.ceil(sorted.length * .95) - 1] / 1000).toFixed(2) + " s";
  };
  return Array.from(cohorts, ([key, items]) => record(key, key, items.length + " 个完整 Pod 样本", items[0].pod.namespace, "", target => {
    append(target, text("h2", key), text("small", "样本使用当前 Pod 条件时间戳，三段分别计算 P95。"));
    target.append(
      row("创建 → 最近就绪", p95(items.map(item => item.ready - item.created))),
      row("创建 → 调度", p95(items.map(item => item.scheduled - item.created))),
      row("调度 → 最近就绪", p95(items.map(item => item.ready - item.scheduled))),
    );
    const samples = group("进入样本", target);
    for (const item of items) samples.append(append(text("div", "", "row"), objectLink(item.pod),
      text("code", ((item.ready - item.created) / 1000).toFixed(2) + " s")));
  }));
}

function showAgent(agent, target) {
  target.append(text("h2", agent.name), text("small", agent.namespace));
  target.append(row("已观察版本", agent.versions.join("、") || "未声明"));
  const configs = group("能力配置", target);
  const bindings = data.catalog.bindings.filter(item => item.agent === agent.id && item.source.namespace === agent.namespace);
  if (!bindings.length) {
    configs.append(text("p", "当前范围没有已声明的能力绑定。", "empty"));
  }
  for (const binding of bindings) {
    configs.append(append(text("div", "", "row"), text("strong", label(binding.source)), badge("期望配置 " + binding.revision)));
    for (const item of binding.resolved) {
      const entry = text("div", "", "row");
      entry.append(text("span", capabilityType(item.asset.kind) + " · " + item.alias),
        text("code", item.asset.name + " · " + (item.version || item.state)));
      configs.append(entry);
    }
    for (const report of binding.reported ?? []) {
      configs.append(row("副本 " + report.replica, "加载配置 " + report.revision + (report.time ? " · " + report.time : "")));
    }
    for (const problem of binding.problems ?? []) {
      configs.append(row("依赖需要确认", problem.alias + " → " + problem.asset.name + " · " + problem.state));
    }
    if (!binding.reported?.length) configs.append(text("small", "加载状态未知"));
    const actions = text("div", "", "toolbar region");
    actions.append(button("编辑能力绑定", () => openChange("编辑能力绑定", {
      action: "update-binding", namespace: binding.source.namespace, name: binding.source.name, sourceUID: binding.source.uid, items: binding.items,
    })));
    if (binding.previous) actions.append(button("预览回退", () => openChange("回退上一配置", {
      action: "rollback", namespace: binding.source.namespace, name: binding.source.name, sourceUID: binding.source.uid,
    })));
    configs.append(actions);
  }
  const chain = group("运行关系", target);
  const entries = [...agent.workloads, ...agent.instances];
  if (!entries.length) chain.append(text("p", "当前没有已关联的运行对象。", "empty"));
  const sessions = new Map();
  for (const instance of entries) {
    const session = instance.attributes?.session;
    if (session) sessions.set(session, [...(sessions.get(session) ?? []), instance]);
    else chain.append(append(text("div", "", "row"), text("span", instance.kind), objectLink(instance)));
  }
  if (sessions.size) {
    const section = group("会话与任务", target);
    for (const [id, instances] of sessions) {
      const list = text("ol", "", "trail");
      for (const instance of instances) {
        list.append(append(text("li"), objectLink(instance), text("small", " " + (instance.phase || instance.kind))));
      }
      section.append(append(text("details"), text("summary", id + " · " + instances.length + " 个关联对象"), list));
    }
  }
}

function capabilityType(kind) {
  return {model: "模型", tool: "工具", skill: "Skill", mcp: "MCP"}[kind] ?? kind;
}

function showCapability(asset, target) {
  append(target, text("h2", asset.name), text("small", capabilityType(asset.kind) + " · " + asset.version));
  target.append(row("配置来源", label(asset.source)));
  if (asset.lifecycle === "retired") target.append(row("版本状态", "已下架"));
  if (asset.description) target.append(row("说明", asset.description));
  for (const [key, caption] of [["model", "主模型"], ["fallback", "备用模型"], ["serviceRef", "Service 引用"],
    ["credentialRef", "凭证引用"], ["entry", "入口"], ["digest", "包摘要"], ["transport", "传输方式"]]) {
    if (asset[key]) target.append(row(caption, asset[key]));
  }
  if (asset.tools?.length) target.append(row("已声明工具", asset.tools.join("、")));
  if (asset.allowedNamespaces?.length) target.append(row("共享范围", asset.allowedNamespaces.join("、")));
  if (asset.requires?.length) {
    const dependencies = group("声明依赖", target);
    for (const ref of asset.requires) dependencies.append(row(capabilityType(ref.kind), [ref.namespace, ref.name, ref.version || ref.channel].filter(Boolean).join("/")));
  }
  const use = group("Agent 使用方", target);
  for (const ref of asset.references) {
    const status = ref.observed ? "仍有副本使用此版本" : ref.direct ? (ref.channel ? "跟随 " + ref.channel : "固定版本") : "间接依赖";
    const loaded = ref.loaded ? " · 已加载 " + ref.loaded : " · 加载状态未知";
    use.append(row(ref.namespace + "/" + ref.agent, status + loaded));
    if (!ref.direct) use.append(text("small", ref.path.join(" → ")));
  }
  if (!asset.references.length) use.append(text("p", "在当前可读范围未发现引用。", "empty"));
  const actions = group("版本操作", target);
  const controls = text("div", "", "toolbar");
  const spec = { ...asset };
  for (const key of ["namespace", "source", "resourceVersion", "references", "lifecycle"]) delete spec[key];
  controls.append(
    button("发布独立版本", () => openChange("发布独立版本", {
      action: "publish", namespace: asset.namespace, asset: { ...spec, version: "" },
    })),
    button("预览提升稳定版", () => openChange("提升稳定版", {
      action: "promote", namespace: asset.namespace, name: asset.name, kind: asset.kind, version: asset.version,
    })),
    button("检查能否下架", () => openChange("检查版本下架条件", {
      action: "retire", namespace: asset.namespace, name: asset.name, kind: asset.kind, version: asset.version,
    })),
  );
  const applicable = data.catalog.bindings.filter(binding => binding.items.some(item =>
    item.asset.kind === asset.kind && item.asset.name === asset.name &&
    (item.asset.namespace || binding.source.namespace) === asset.namespace));
  if (applicable.length) {
    const select = text("select");
    select.setAttribute("aria-label", "试用此版本的 Agent");
    const testable = [];
    for (const binding of applicable) {
      for (const item of binding.items) {
        if (item.asset.kind !== asset.kind || item.asset.name !== asset.name ||
            (item.asset.namespace || binding.source.namespace) !== asset.namespace) continue;
        const option = text("option", binding.source.namespace + "/" + binding.agent + " · " + item.alias);
        option.value = String(testable.length);
        select.append(option);
        testable.push({binding, alias: item.alias, expected: item.asset});
      }
    }
    controls.append(select, button("预览对单个 Agent 的试用", () => {
      const pilot = testable[Number(select.value)];
      openChange("设置 Agent 试用版本", {
        action: "pilot", namespace: pilot.binding.source.namespace, name: pilot.binding.source.name,
        sourceUID: pilot.binding.source.uid, alias: pilot.alias, expected: pilot.expected, version: asset.version,
      });
    }));
  }
  actions.append(controls);
}

function openChange(title, draft) {
  if (changePending) return;
  plannedChange = null;
  q("#change-title").textContent = title;
  q("#change-context").textContent = data.readOnly ? "当前模式允许查看差异。" : "预览通过后可提交 Kubernetes API。";
  q("#change-input").value = JSON.stringify(draft, null, 2);
  q("#change-submit").disabled = true;
  q("#change-result").replaceChildren();
  q("#change-dialog").showModal();
}

async function sendChange(path, payload) {
  const response = await fetch("/api/changes/" + path, {
    method: "POST", headers: {"Content-Type": "application/json"}, body: JSON.stringify(payload),
  });
  if (!response.ok) throw new Error(await response.text());
  return response.json();
}

q("#change-input").addEventListener("input", () => {
  plannedChange = null;
  q("#change-submit").disabled = true;
});
q("#change-form").addEventListener("submit", async event => {
  event.preventDefault();
  if (changePending) return;
  const result = q("#change-result");
  changePending = true;
  plannedChange = null;
  q("#change-submit").disabled = true;
  result.replaceChildren(text("p", "正在读取 Kubernetes 配置并重新计算影响"));
  try {
    const input = q("#change-input").value;
    const draft = JSON.parse(input);
    const proposal = await sendChange("preview", draft);
    if (q("#change-input").value !== input) {
      result.replaceChildren(text("p", "草稿已更新，请重新预览。"));
      return;
    }
    plannedChange = { ...draft, token: proposal.token };
    result.replaceChildren(row("对象", label(proposal.target)), row("已知受影响 Agent", String(proposal.impact.length)),
      row("预检", proposal.preflight === "server-dry-run" ? "Kubernetes 准入通过" : "只读逻辑预览"));
    if (proposal.limitedCoverage) result.append(text("p", "影响范围限于当前可读的配置，其他命名空间需独立核对。", "notice"));
    for (const impact of proposal.impact) {
      const detail = append(text("details"), text("summary", impact.namespace + "/" + impact.agent),
        text("pre", (impact.before ?? []).join("\n") + "\n→\n" + (impact.after ?? []).join("\n"), "evidence"));
      result.append(detail);
    }
    result.append(append(text("details"), text("summary", "配置变更前后"),
      text("pre", (proposal.before || "新建对象") + "\n→\n" + proposal.after, "evidence")));
    q("#change-submit").disabled = data.readOnly;
  } catch (error) {
    result.replaceChildren(text("p", error.message, "notice"));
  } finally {
    changePending = false;
  }
});
q("#change-submit").addEventListener("click", async () => {
  if (!plannedChange || changePending) return;
  const result = q("#change-result");
  changePending = true;
  q("#change-submit").disabled = true;
  try {
    const receipt = await sendChange("apply", plannedChange);
    plannedChange = null;
    const message = receipt.state === "submitted-with-admission-changes"
      ? "Kubernetes 已接收，准入改写了部分字段。请核对实际对象。"
      : "Kubernetes 已接收 " + label(receipt.target) + "。加载状态以运行时报告为准。";
    result.replaceChildren(text("p", message, "notice"));
    await refresh();
  } catch (error) {
    plannedChange = null;
    result.replaceChildren(text("p", error.message, "notice"));
  } finally {
    changePending = false;
  }
});

function records() {
  const objects = Object.values(data.resources).flat();
  switch (router.view) {
    case "agents":
      return data.agents.map(agent => record(agent.namespace + "/" + agent.id, agent.name,
        [agent.namespace, agent.versions.join("、"), agent.instances.length + " 个运行对象"].filter(Boolean).join(" · "),
        agent.namespace, agent.instances.map(obj => obj.attributes?.session).filter(Boolean).join(" "), target => showAgent(agent, target)));
    case "catalog":
      return data.catalog.assets.filter(asset => !q("#catalog-kind").value || q("#catalog-kind").value === asset.kind)
        .map(asset => record(asset.source.uid || label(asset.source), asset.name,
        [capabilityType(asset.kind), asset.namespace, asset.version, asset.references.length + " 条已发现引用"].join(" · "),
        asset.namespace, asset.description, target => showCapability(asset, target)));
    case "issues": {
      const groups = new Map();
      for (const event of data.events.filter(item => item.type === "Warning")) {
        const id = [event.object.uid || label(event.object), event.reason].join("/");
        groups.set(id, [...(groups.get(id) ?? []), event]);
      }
      const records = Array.from(groups, ([id, events]) => {
        const first = events[0];
        const active = byRef(first.object);
        return record(id, first.reason, label(first.object), first.namespace, first.message, target => {
          append(target, text("h2", first.reason), text("small", label(first.object)));
          if (active) target.append(row("关联 Agent", active.attributes?.agent || "未声明"), objectLink(active));
          showEvents(events, target);
        });
      });
      for (const obj of objects.filter(item => item.phase === "Failed" && item.kind !== "Pod")) {
        const failed = obj.conditions?.find(condition => condition.reason?.endsWith("Failed")) ??
          obj.conditions?.find(condition => condition.status === "False");
        records.push(record(obj.uid || label(obj), failed?.reason || obj.phase, label(obj), obj.namespace,
          failed?.message, target => showObject(obj, target)));
      }
      return records;
    }
    case "instances":
      return objects.filter(obj => obj.kind === "Sandbox" || (obj.kind === "Pod" && obj.attributes?.runtimeClass)).map(recordForObject);
    case "pools":
      return objects.filter(obj => ["SandboxTemplate", "SandboxSet", "SandboxWarmPool", "SandboxClaim", "RuntimeClass"].includes(obj.kind)).map(recordForObject);
    case "recovery":
      return objects.filter(obj => ["PodSnapshot", "PodRestore", "PersistentVolumeClaim"].includes(obj.kind)).map(recordForObject);
    case "capacity":
      return (data.resources.nodes ?? []).map(node => record(node.uid || label(node), label(node),
        [node.attributes.pool, node.attributes.architecture, node.attributes.kubeletVersion].filter(Boolean).join(" · "),
        "", "", target => showNode(node, target)));
    case "performance":
      return performanceRecords();
    case "network":
      return objects.filter(obj => ["Service", "EndpointSlice", "NetworkPolicy", "Ingress", "ServiceAccount"].includes(obj.kind)).map(recordForObject);
    case "acceptance":
      return objects.filter(obj => obj.attributes?.acceptanceProbe === "true").map(recordForObject);
    case "resources":
      return data.scopes.map(scope => {
        const resource = scope.resource;
        const key = resource.group ? resource.name + "." + resource.group : resource.name;
        const entries = (data.resources[key] ?? []).filter(obj => !scope.namespace || obj.namespace === scope.namespace);
        return record(key + "/" + (scope.namespace || ""), resource.kind, [key, scope.namespace, scope.state].filter(Boolean).join(" · "),
          scope.namespace, resource.group, target => {
            append(target, text("h2", resource.kind), row("API", key + " / " + resource.version),
              row("访问状态", scope.state), row("持续观察", scope.watching ? "已连接" : "未连接"));
            const section = group("已读取对象", target);
            for (const obj of entries) section.append(append(text("div", "", "row"), objectLink(obj), text("small", obj.phase)));
          });
      });
    case "history":
      return [...data.changes].reverse().map((item, i) => record(item.time + "/" + i, item.name || item.resource,
        [item.action === "gap" ? "观察中断" : item.action, item.time].join(" · "), item.namespace, item.resource, target => {
          append(target, text("h2", item.name || item.resource), row("观察时间", item.time), row("对象类型", item.resource),
            row("事件", item.action), row("此前", item.before || "—"), row("此后", item.after || "—"));
        }));
    default:
      return [];
  }
}

function draw() {
  const result = q("#results");
  const detail = q("#detail");
  q("#title").textContent = views[router.view][0];
  q("#intro").textContent = views[router.view][1];
  q("#create-probe").hidden = router.view !== "acceptance" || !data;
  q("#catalog-kind").hidden = router.view !== "catalog";
  if (!data) return;
  const entries = scoped(records());
  const active = entries.find(item => item.key === router.selection) ?? entries[0];
  router.selection = active?.key || "";
  result.replaceChildren();
  detail.replaceChildren();
  for (const entry of entries) {
    const item = button("", () => {
      router.selection = entry.key;
      router.object = null;
      draw();
    });
    item.className = "record";
    item.setAttribute("aria-pressed", String(entry.key === router.selection && !router.object));
    item.append(text("strong", entry.title), text("small", entry.sub));
    result.append(item);
  }
  if (router.object) {
    const selected = byRef(router.object);
    detail.append(button("返回列表详情", () => { router.object = null; draw(); }));
    if (selected) showObject(selected, detail);
    else detail.append(text("p", "此对象已释放或暂时无法读取。", "empty"));
  } else if (active) active.show(detail);
  else {
    result.append(text("p", "当前范围没有匹配的对象。", "empty"));
    detail.append(text("p", "选择对象后可查看详情。", "empty"));
  }
}

function setHealth() {
  const connection = q("#connection");
  const warning = q("#main-status");
  const connected = data?.apiAvailable && !refreshError;
  connection.textContent = connected ? "Kubernetes API 已连接" : "Kubernetes API 未就绪";
  connection.classList.toggle("warning", !connected);
  q("#context").textContent = data?.context ?? "";
  q("#identity").textContent = data ? (data.mode === "in-cluster" ? "集群内 Web 服务" : "笔记本") + " · " + (data.readOnly ? "只读" : "可写") : "";
  const denied = data?.scopes.filter(item => ["forbidden", "unauthorized"].includes(item.state)).length ?? 0;
  warning.textContent = refreshError || (denied ? denied + " 个资源范围权限不足。请在「资源与权限」中查看。" :
    data?.discovery === "partial" ? "部分 Kubernetes API 未完成发现。" :
    data?.discovery === "unreachable" ? "无法发现 Kubernetes API，检查凭证和网络。": "");
  warning.hidden = !warning.textContent;
}

async function refresh() {
  if (refreshing) return;
  refreshing = true;
  try {
    const response = await fetch("/api/state");
    if (!response.ok) throw new Error();
    const payload = await response.text();
    refreshError = "";
    if (payload !== previousResponse) {
      data = JSON.parse(payload);
      previousResponse = payload;
      const select = q("#namespace");
      const selected = select.value;
      const namespaces = new Set([...(data.namespaceOnly ?? []), ...Object.values(data.resources).flat().flatMap(obj => obj.namespace || [])]);
      const any = text("option", "所有已读取命名空间");
      any.value = "";
      select.replaceChildren(any, ...Array.from(namespaces).sort().map(name => text("option", name)));
      select.value = namespaces.has(selected) ? selected : "";
      draw();
    }
  } catch {
    refreshError = "Dashboard 连接中断。页面保留上次读取的数据。";
  } finally {
    refreshing = false;
    setHealth();
  }
}

for (const item of document.querySelectorAll("nav [data-view]")) {
  item.addEventListener("click", () => {
    router.view = item.dataset.view;
    router.selection = "";
    router.object = null;
    q("#search").value = "";
    document.querySelector("nav [aria-current]")?.removeAttribute("aria-current");
    item.setAttribute("aria-current", "page");
    draw();
    q("#title").focus();
  });
}
q("#search").addEventListener("input", () => { router.object = null; draw(); });
q("#namespace").addEventListener("change", () => { router.object = null; draw(); });
q("#catalog-kind").addEventListener("change", () => { router.object = null; draw(); });
q("#refresh").addEventListener("click", refresh);
q("#create-probe").addEventListener("click", () => openChange("新建 Cube 验收实例", {
  action: "probe", namespace: q("#namespace").value || data.namespaceOnly?.[0] || "",
  name: "agc-probe-" + Date.now().toString(36),
}));
setInterval(() => { if (!document.hidden && !q("#change-dialog").open) refresh(); }, 6000);
refresh();
