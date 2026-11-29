package client

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"sync"
)

// TokenSource supplies the capability token for a call. It is asked before every
// call and must be safe for concurrent use.
type TokenSource interface {
	Token(ctx context.Context) (string, error)
}

// StaticToken returns a source that always yields token.
func StaticToken(token string) TokenSource { return staticToken(token) }

type staticToken string

func (t staticToken) Token(context.Context) (string, error) {
	if t == "" {
		return "", errors.New("token is empty")
	}
	return string(t), nil
}

// EnvToken returns a source that reads the environment variable name on every
// call.
func EnvToken(name string) TokenSource { return envToken(name) }

type envToken string

func (e envToken) Token(context.Context) (string, error) {
	v := strings.TrimSpace(os.Getenv(string(e)))
	if v == "" {
		return "", fmt.Errorf("environment variable %s is empty or unset", string(e))
	}
	return v, nil
}

// FileToken returns a source that reads the token from the file at path and
// reads it again when the file changes, as a projected Kubernetes secret does
// on rotation. If the file cannot be read, calls fail; a token read earlier is
// not reused.
func FileToken(path string) TokenSource { return &fileToken{path: path} }

type fileToken struct {
	path string

	mu    sync.Mutex
	token string
	info  os.FileInfo
}

func (f *fileToken) Token(context.Context) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	// Stat follows symlinks, so a rotation that repoints a link is seen.
	info, err := os.Stat(f.path)
	if err != nil {
		return "", fmt.Errorf("token file: %w", err)
	}
	if f.info != nil && os.SameFile(f.info, info) &&
		f.info.ModTime().Equal(info.ModTime()) && f.info.Size() == info.Size() {
		return f.token, nil
	}

	file, err := os.Open(f.path)
	if err != nil {
		return "", fmt.Errorf("token file: %w", err)
	}
	defer func() { _ = file.Close() }()
	// Describe the file that is actually read: if it is replaced between here
	// and the next call, the comparison above fails and it is read again.
	opened, err := file.Stat()
	if err != nil {
		return "", fmt.Errorf("token file: %w", err)
	}
	raw, err := io.ReadAll(file)
	if err != nil {
		return "", fmt.Errorf("token file: %w", err)
	}
	token := strings.TrimSpace(string(raw))
	if token == "" {
		return "", fmt.Errorf("token file %s is empty", f.path)
	}
	f.token, f.info = token, opened
	return token, nil
}
