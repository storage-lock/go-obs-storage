package obs_storage

import (
	"errors"
	"fmt"
	"net/http"
	"testing"

	"github.com/minio/minio-go/v7"
)

// OBS 走 S3 兼容客户端，错误分类必须"类型优先、字符串兜底只留精确短语"。
// 这条测试守两件事：
//  1. 类型化错误（minio.ErrorResponse）判对；
//  2. 宽泛字符串（裸 "404"、带 Condition 字样的连接错误）不再被当成 CAS 冲突/记录不存在。
//
// 修复前 isPreconditionError 用 strings.Contains(errStr, "Condition")，任何带
// "Condition" 字样的错误都会被翻译成 ErrVersionMiss，上层据此无限重试，真实故障被掩盖；
// isNotFoundError 匹配裸 "404"，网关 404 页面会被当成"锁不存在"，上层据此去抢占。
func TestIsPreconditionErrorTypeFirst(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want bool
	}{
		{"nil", nil, false},
		{"typed 412", minio.ErrorResponse{StatusCode: http.StatusPreconditionFailed}, true},
		{"typed 409", minio.ErrorResponse{StatusCode: http.StatusConflict}, true},
		{"typed code PreconditionFailed", minio.ErrorResponse{Code: "PreconditionFailed"}, true},
		{"typed 503", minio.ErrorResponse{StatusCode: http.StatusServiceUnavailable}, false},
		{"typed 502 BadGateway", minio.ErrorResponse{StatusCode: http.StatusBadGateway, Code: "BadGateway"}, false},
		{"wrapped typed 412", fmt.Errorf("put object: %w", minio.ErrorResponse{StatusCode: http.StatusPreconditionFailed}), true},
		{"plain 412", errors.New("status 412"), true},
		{"plain PreconditionFailed", errors.New("PreconditionFailed"), true},
		{"plain pre-condition", errors.New("pre-condition failed"), true},
		// 这几条必须为 false：宽泛匹配会把真实故障吃成 CAS 冲突。
		{"connection error mentioning ConditionalWrite", errors.New("connection reset: ConditionalWrite failed"), false},
		{"condition failed lowercase", errors.New("condition failed"), false},
		{"other", errors.New("i/o timeout"), false},
	}
	for _, c := range cases {
		if got := isPreconditionError(c.err); got != c.want {
			t.Errorf("%s: isPreconditionError = %v, want %v", c.name, got, c.want)
		}
	}
}

func TestIsNotFoundErrorTypeFirst(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want bool
	}{
		{"nil", nil, false},
		{"typed 404", minio.ErrorResponse{StatusCode: http.StatusNotFound}, true},
		{"typed NoSuchKey", minio.ErrorResponse{Code: "NoSuchKey"}, true},
		{"typed NoSuchBucket", minio.ErrorResponse{Code: "NoSuchBucket"}, true},
		{"typed 502", minio.ErrorResponse{StatusCode: http.StatusBadGateway, Code: "BadGateway"}, false},
		{"wrapped typed 404", fmt.Errorf("stat object: %w", minio.ErrorResponse{StatusCode: http.StatusNotFound}), true},
		{"plain NoSuchKey", errors.New("NoSuchKey"), true},
		{"plain does not exist", errors.New("The specified key does not exist"), true},
		// 裸 "404" 不再命中：网关/代理的 404 页面不是"记录不存在"。
		{"bare 404", errors.New("404"), false},
		{"upstream 404 page", errors.New("upstream returned 404 page"), false},
		{"other", errors.New("i/o timeout"), false},
	}
	for _, c := range cases {
		if got := isNotFoundError(c.err); got != c.want {
			t.Errorf("%s: isNotFoundError = %v, want %v", c.name, got, c.want)
		}
	}
}
