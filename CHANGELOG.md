# Changelog

## Unreleased

- ci: workflow 改用 `go-version-file` 读取 go.mod 的 Go 版本，不再写死 1.23/1.25

## v0.1.2
_发布日期：2026-12-30_

- build: 依赖对齐到 go-storage v0.2.0 / go-storage-lock v0.3.8

## v0.0.3
_发布日期：2026-10-24_

- build: require published go-events v0.0.5

## v0.0.2
_发布日期：2026-10-12_

- 该版本仅重新打标签，无新增提交

## v0.0.1
_发布日期：2026-10-12_

- build: 依赖改为已发布版本，移除本地 replace

## v0.1.1
_发布日期：2026-12-30_

### 修复

- 错误分类改类型化判定，补 nil 守卫

### 变更

- 依赖 go-storage v0.1.1 / go-storage-lock v0.3.2（抽象层契约收口）

### 测试

- 临时探针 zz_* 转正为正式回归测试
- 外部服务不可用时跳过集成测试；能力断言与实现对齐

### 文档

- 补 README（能力声明、构造函数与建锁前提）

