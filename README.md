# AGC Dashboard

AGC Dashboard 以 Agent 为入口，读取 Kubernetes 可见的版本、会话、运行环境和共享能力。应用也可以在集群内作为 Web 服务运行。项目范围和验证结果见[项目与验收记录](docs/verification.md)。

## 笔记本

```bash
go build -o dist/agc-dashboard ./cmd/agc-dashboard
./dist/agc-dashboard --kubeconfig /path/to/kubeconfig --context agc-test
```

浏览器打开 `http://127.0.0.1:7842`。默认只读。使用 `--namespace team-a,team-b` 限定命名空间，使用 `--history-dir /path/to/data` 保存已观察的变化。

选定的 kubeconfig context 需要直连 HTTPS API Server，使用可直接读取的 token 或证书。使用外部登录流程的环境可在应用外准备独立的短期 kubeconfig。二进制内置所有前端资源，运行期间只向选定的 API Server 发出应用请求。

## 集群内

为目标节点架构构建 Linux 二进制并打包镜像。

```bash
mkdir -p dist
CGO_ENABLED=0 GOOS=linux GOARCH=arm64 go build -trimpath -o dist/agc-dashboard-linux ./cmd/agc-dashboard
docker build --platform linux/arm64 -t agc-dashboard:local .
```

将镜像加载到测试节点，或使用集群可访问的镜像仓库地址替换 `deploy/install.yaml` 中的镜像。选择目标命名空间后，创建一个含 `password` 键的 `agc-dashboard-web-auth` Secret，再应用清单。应用清单创建命名空间内的 ServiceAccount、Role、RoleBinding、Deployment 和 ClusterIP Service。

```bash
kubectl -n "$DASHBOARD_NAMESPACE" create secret generic agc-dashboard-web-auth --from-file=password=/path/to/password-file
kubectl -n "$DASHBOARD_NAMESPACE" apply -f deploy/install.yaml
kubectl -n "$DASHBOARD_NAMESPACE" port-forward service/agc-dashboard 7842:7842
```

用用户名 `dashboard` 和上一步的密码登录。团队入口应使用 TLS。共享身份默认只读，清单只授予本命名空间的资源读取权限。其他命名空间、节点、RuntimeClass、集群范围的 PV 或可选 Pod 日志需要对应 RBAC 授权。要保留观察历史，可以添加 PVC，并将挂载位置传给 `--history-dir`。

## 关联 Agent 和能力

- 在 Deployment、Job、Sandbox 或 Pod 上用 `dashboard.agc.cloud.tencent.com/agent` 指定稳定 Agent ID。属于同一控制器的子对象可以通过 owner UID 继承该关联。可另加 `dashboard.agc.cloud.tencent.com/session`、`dashboard.agc.cloud.tencent.com/run` 与 `app.kubernetes.io/version`。
- [示例能力目录](deploy/example-catalog.yaml) 提供模型、工具、Skill、MCP 及 Agent 绑定的 ConfigMap 格式。只有标记为 `dashboard.agc.cloud.tencent.com/managed=true` 的 ConfigMap 才进入目录。条目只存声明或引用，凭证由运行时按其引用读取。
- 每个能力版本用独立对象保存。Agent 绑定可固定 `version`，或在运行时支持的场景跟随 `channel`。跨命名空间时由能力条目的 `allowedNamespaces` 明确授权，Dashboard 仍按 Kubernetes RBAC 对数据做可见性检查。
- 运行时可上报 `runtime-status` 记录。记录需包括 Agent ID、绑定 UID、期望加载时的配置序号、真实 Pod 名和 UID，以及各 alias 加载的版本。Dashboard 会匹配当前可见的 Pod 和绑定。其他运行时状态显示为未知。

## 变更和证据

需要提交变更时，使用 `--read-only=false` 并为选定的 Kubernetes 身份授予对应的 ConfigMap 权限。Dashboard 重新读取实际源对象，预览受影响的 Agent，执行服务端 dry-run，核对提交时的资源版本。版本配置、绑定和稳定版通道由实际接入的 Agent 运行时消费。Dashboard 读取反馈来报告是否生效。

试用前会捕获上一版本，当时跟随通道的能力解析到固定版本后用于回退。下架以生命周期标记保留版本对象。引用、回退引用和可验证的存活副本都参与检查。命名空间覆盖或副本身份不足时，下架预检会说明原因。

列表中的事件来自 Kubernetes API。观察历史从进程连接后开始记录，历史恢复仍按当前可读范围显示。API 分组不存在、RBAC 受限或运行时缺少上报时，界面提供对应状态。

## 验收

在专用测试命名空间准备 `deploy/example-catalog.yaml` 后，可运行 [Cube 恢复验收脚本](scripts/verify_cube.py)，核对源 Pod、快照和新 Pod 的 UID，以及 Dashboard 记录的状态。指定 `--workspace-class` 时同时核对 PVC 和文件。通过 `--dashboard-password-file` 使用集群内服务。

[验收运行时](scripts/acceptance-agent/main.go) 消费样例 Agent 的绑定和版本对象，并上报进程成功加载的版本。 [验收清单](deploy/acceptance-runtime.yaml) 仅用于测试命名空间，其角色只允许更新指定回执。

```bash
go test ./...
go vet ./...
```
