package s3_storage

import (
	"errors"
	"fmt"
	"net/http"
	"testing"

	"github.com/minio/minio-go/v7"
	"github.com/stretchr/testify/assert"
)

// TestIsPreconditionErrorTypeFirst 守着 T3 修掉的错误分类缺陷。
//
// 修复前 isPreconditionError 用 strings.Contains(err.Error(), "Condition") 兜底，
// 任何"带 Condition 字样"的错误都会被翻译成 ErrVersionMiss —— 上层把它当成
// "CAS 没抢到，重试"，于是一次真实的存储故障会被无限重试、永远掩盖掉。
// 修复后优先识别 minio 的类型化错误（HTTP 412 / ErrorCode）。
func TestIsPreconditionErrorTypeFirst(t *testing.T) {
	// 类型化的 412 条件失败 → 命中
	assert.True(t, isPreconditionError(minio.ErrorResponse{
		StatusCode: http.StatusPreconditionFailed,
		Code:       "PreconditionFailed",
	}))
	assert.True(t, isPreconditionError(minio.ErrorResponse{
		StatusCode: http.StatusOK, // 有些代理会丢状态码，只看 ErrorCode
		Code:       "PreconditionFailed",
	}))

	// 普通存储故障（即便错误文案里带 "Condition"）不再被当成 CAS 冲突
	assert.False(t, isPreconditionError(minio.ErrorResponse{
		StatusCode: http.StatusServiceUnavailable,
		Code:       "SlowDown",
	}))
	assert.False(t, isPreconditionError(errors.New("connection reset: ConditionalWrite failed")))
	assert.False(t, isPreconditionError(errors.New("disk on fire")))
}

// TestIsNotFoundErrorTypeFirst 守着"存储故障不等于记录不存在"。
// 修复前靠字符串匹配 "404"，代理层/网关返回的任意 404 页面都会被当成
// "这个对象不存在"，上层据此认为锁是空的并去抢占，直接破坏互斥性。
func TestIsNotFoundErrorTypeFirst(t *testing.T) {
	assert.True(t, isNotFoundError(minio.ErrorResponse{
		StatusCode: http.StatusNotFound,
		Code:       "NoSuchKey",
	}))
	assert.True(t, isNotFoundError(minio.ErrorResponse{Code: "NoSuchKey"}))
	assert.True(t, isNotFoundError(minio.ErrorResponse{Code: "NoSuchBucket"}))

	// 网关 502 包装的"404"字样不得命中
	assert.False(t, isNotFoundError(minio.ErrorResponse{
		StatusCode: http.StatusBadGateway,
		Code:       "BadGateway",
	}))
	assert.False(t, isNotFoundError(fmt.Errorf("upstream returned 404 page while reading body")))
	assert.False(t, isNotFoundError(errors.New("connection refused")))
}

// TestErrorClassifierNilSafe 守住 nil 前置守卫：
// minio.ErrorResponse 的 Error() 是值接收者，errors.As(nil, &resp) 对 nil 接口返回
// true，且赋给 resp 的是零值 ErrorResponse —— 没有守卫时会把"没有错误"判成
// 412/404，进而把 nil 翻译成 ErrVersionMiss / ErrLockNotFound。
// 调用方通常先判 err != nil，所以这不是线上 bug；但分类函数本身必须自洽，
// 否则任何"包装后再判"的新调用点都会中招。
func TestErrorClassifierNilSafe(t *testing.T) {
	if isPreconditionError(nil) {
		t.Fatal("isPreconditionError(nil) = true")
	}
	if isNotFoundError(nil) {
		t.Fatal("isNotFoundError(nil) = true")
	}
}
