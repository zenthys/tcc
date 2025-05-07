# tcc

`tcc` 是一个纯 Go 实现的 TCC（Try-Confirm-Cancel）事务协调框架，适用于需要在多个业务组件之间编排最终一致性事务的场景。

项目当前模块路径：

```bash
go get github.com/zenthys/tcc
```

## 特性

- 支持标准 TCC 两阶段流程：`Try`、`Confirm`、`Cancel`
- 支持多个组件并发执行 `Try`
- 支持组件注册和重复组件校验
- 支持自定义事务日志存储 `TXStore`
- 支持后台轮询补偿未完成事务
- 支持自定义事务超时时间和补偿轮询间隔

## 快速开始

```go
package main

import (
	"context"
	"fmt"
	"time"

	"github.com/zenthys/tcc"
)

func main() {
	// 使用你自己的 TXStore 实现和业务组件实现。
	txStore := newYourTXStore()
	componentA := newYourComponent("component-a")
	componentB := newYourComponent("component-b")

	txManager := tcc.NewTXManager(
		txStore,
		tcc.WithTimeout(5*time.Second),
		tcc.WithMonitorTick(10*time.Second),
	)
	defer txManager.Stop()

	if err := txManager.Register(componentA); err != nil {
		panic(err)
	}
	if err := txManager.Register(componentB); err != nil {
		panic(err)
	}

	txID, success, err := txManager.Transaction(
		context.Background(),
		&tcc.RequestEntity{
			ComponentID: componentA.ID(),
			Request: map[string]interface{}{
				"biz_id": "biz_a",
			},
		},
		&tcc.RequestEntity{
			ComponentID: componentB.ID(),
			Request: map[string]interface{}{
				"biz_id": "biz_b",
			},
		},
	)
	if err != nil {
		panic(err)
	}

	fmt.Printf("txID=%s success=%v\n", txID, success)
}
```

完整的 MySQL + Redis 示例可以参考 `example` 目录。

## 核心接口

### TCCComponent

业务组件需要实现 `TCCComponent`。每个组件通过 `ID()` 返回全局唯一的组件 ID，并分别实现一阶段 `Try`、二阶段 `Confirm` 和 `Cancel`。

```go
type TCCComponent interface {
	ID() string
	Try(ctx context.Context, req *tcc.TCCReq) (*tcc.TCCResp, error)
	Confirm(ctx context.Context, txID string) (*tcc.TCCResp, error)
	Cancel(ctx context.Context, txID string) (*tcc.TCCResp, error)
}
```

一个最小组件示例：

```go
type Component struct {
	id string
}

func (c *Component) ID() string {
	return c.id
}

func (c *Component) Try(ctx context.Context, req *tcc.TCCReq) (*tcc.TCCResp, error) {
	// 冻结资源、写入 try 状态，并保证幂等
	return &tcc.TCCResp{
		ComponentID: c.id,
		TXID:        req.TXID,
		ACK:         true,
	}, nil
}

func (c *Component) Confirm(ctx context.Context, txID string) (*tcc.TCCResp, error) {
	// 提交被冻结的资源，并保证幂等
	return &tcc.TCCResp{
		ComponentID: c.id,
		TXID:        txID,
		ACK:         true,
	}, nil
}

func (c *Component) Cancel(ctx context.Context, txID string) (*tcc.TCCResp, error) {
	// 回滚被冻结的资源，并保证幂等
	return &tcc.TCCResp{
		ComponentID: c.id,
		TXID:        txID,
		ACK:         true,
	}, nil
}
```

### TXStore

`TXStore` 用于持久化事务进度，并为后台补偿任务提供分布式锁。生产环境中建议使用可靠存储实现，例如 MySQL、PostgreSQL、Redis 或其他具备持久化能力的存储系统。

```go
type TXStore interface {
	CreateTX(ctx context.Context, components ...tcc.TCCComponent) (txID string, err error)
	TXUpdate(ctx context.Context, txID string, componentID string, accept bool) error
	TXSubmit(ctx context.Context, txID string, success bool) error
	GetHangingTXs(ctx context.Context) ([]*tcc.Transaction, error)
	GetTX(ctx context.Context, txID string) (*tcc.Transaction, error)
	Lock(ctx context.Context, expireDuration time.Duration) error
	Unlock(ctx context.Context) error
}
```

`example/txstore.go` 提供了一个基于 MySQL 事务记录和 Redis 分布式锁的参考实现。

## 执行流程

1. 调用 `NewTXManager` 创建事务管理器。
2. 调用 `Register` 注册所有参与 TCC 的组件。
3. 调用 `Transaction` 发起事务。
4. 框架创建事务记录，生成全局事务 ID。
5. 框架并发执行所有组件的 `Try`。
6. 如果所有 `Try` 成功，执行 `Confirm` 并提交事务成功状态。
7. 如果任一 `Try` 失败或超时，执行 `Cancel` 并提交事务失败状态。
8. 后台补偿任务会定期扫描 hanging 事务，继续推进 `Confirm` 或 `Cancel`。

## 配置项

```go
txManager := tcc.NewTXManager(
	txStore,
	tcc.WithTimeout(5*time.Second),
	tcc.WithMonitorTick(10*time.Second),
)
```

- `WithTimeout`：事务执行超时时间，默认 `5s`
- `WithMonitorTick`：后台补偿任务轮询间隔，默认 `10s`

## 事务状态

事务整体状态：

- `TXHanging`：事务执行中
- `TXSuccessful`：事务执行成功
- `TXFailure`：事务执行失败

组件 Try 状态：

- `TryHanging`：组件 Try 尚未完成
- `TrySucceesful`：组件 Try 成功
- `TryFailure`：组件 Try 失败

## 使用建议

- `TCCComponent` 的 `Try`、`Confirm`、`Cancel` 都应支持幂等。
- `Try` 阶段应只冻结或预留资源，不应直接提交最终业务结果。
- `Confirm` 和 `Cancel` 应能够被重复调用。
- `TXStore.Lock` 应使用分布式锁，避免多实例部署时重复补偿同一批事务。
- 事务记录应持久化，避免进程重启后丢失未完成事务。

## 测试

```bash
go test ./...
```
