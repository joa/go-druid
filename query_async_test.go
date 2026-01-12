package druid

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"testing"
	"time"

	"github.com/grafadruid/go-druid/builder/query"
	"github.com/stretchr/testify/assert"
)

type MockRoundTripper struct {
	RoundTripFunc func(req *http.Request) (*http.Response, error)
}

func (m *MockRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	return m.RoundTripFunc(req)
}

func TestSubmitSQLStatement(t *testing.T) {
	assert := assert.New(t)

	mockResp := `{"queryId":"123", "state":"RUNNING"}`
	client := &http.Client{
		Transport: &MockRoundTripper{
			RoundTripFunc: func(req *http.Request) (*http.Response, error) {
				assert.Equal("POST", req.Method)
				assert.Equal("/druid/v2/sql/statements", req.URL.Path)
				return &http.Response{
					StatusCode: 200,
					Body:       io.NopCloser(bytes.NewBufferString(mockResp)),
				}, nil
			},
		},
	}

	d, err := NewClient("http://localhost:8888", WithHTTPClient(client))
	assert.Nil(err)

	q := query.NewSQL()
	q.SetQuery("SELECT * FROM datasource")

	var result map[string]interface{}
	resp, err := d.Query().SubmitStatement(q, &result)
	assert.Nil(err)
	assert.NotNil(resp)
	assert.Equal("123", result["queryId"])
}

func TestGetSQLStatement(t *testing.T) {
	assert := assert.New(t)

	mockResp := `{"queryId":"123", "state":"SUCCESS"}`
	client := &http.Client{
		Transport: &MockRoundTripper{
			RoundTripFunc: func(req *http.Request) (*http.Response, error) {
				assert.Equal("GET", req.Method)
				assert.Equal("/druid/v2/sql/statements/123", req.URL.Path)
				return &http.Response{
					StatusCode: 200,
					Body:       io.NopCloser(bytes.NewBufferString(mockResp)),
				}, nil
			},
		},
	}

	d, err := NewClient("http://localhost:8888", WithHTTPClient(client))
	assert.Nil(err)

	var result map[string]interface{}
	resp, err := d.Query().GetStatement("sql", "123", &result)
	assert.Nil(err)
	assert.NotNil(resp)
	assert.Equal("SUCCESS", result["state"])
}

func TestExecuteAsync(t *testing.T) {
	assert := assert.New(t)

	callCount := 0

	client := &http.Client{
		Transport: &MockRoundTripper{
			RoundTripFunc: func(req *http.Request) (*http.Response, error) {
				callCount++
				if callCount == 1 {
					assert.Equal("POST", req.Method)
					assert.Equal("/druid/v2/sql/statements", req.URL.Path)
					return &http.Response{
						StatusCode: 200,
						Body:       io.NopCloser(bytes.NewBufferString(`{"queryId":"123", "state":"RUNNING"}`)),
					}, nil
				}
				if callCount == 2 {
					assert.Equal("GET", req.Method)
					assert.Equal("/druid/v2/sql/statements/123", req.URL.Path)
					return &http.Response{
						StatusCode: 200,
						Body:       io.NopCloser(bytes.NewBufferString(`{"queryId":"123", "state":"RUNNING"}`)),
					}, nil
				}
				if callCount == 3 {
					assert.Equal("GET", req.Method)
					assert.Equal("/druid/v2/sql/statements/123", req.URL.Path)
					return &http.Response{
						StatusCode: 200,
						Body:       io.NopCloser(bytes.NewBufferString(`{"queryId":"123", "state":"SUCCESS"}`)),
					}, nil
				}
				if callCount >= 4 {
					assert.Equal("GET", req.Method)
					assert.Equal("/druid/v2/sql/statements/123/results", req.URL.Path)
					return &http.Response{
						StatusCode: 200,
						Body:       io.NopCloser(bytes.NewBufferString(`[{"id": 1}, {"id": 2}, {"id": 3}]`)),
					}, nil
				}
				return nil, errors.New("unexpected call")
			},
		},
	}

	d, err := NewClient("http://localhost:8888", WithHTTPClient(client))
	assert.Nil(err)

	q := query.NewSQL()
	q.SetQuery("SELECT * FROM datasource")

	ctx := context.Background()
	var result []map[string]interface{}
	resp, err := d.Query().ExecuteAsync(ctx, q, &result)

	assert.Nil(err)
	assert.NotNil(resp)
	assert.Equal(3, len(result))
	assert.Equal(3, int(result[2]["id"].(float64)))
	assert.GreaterOrEqual(callCount, 4)
}

func TestExecuteAsyncCancel(t *testing.T) {
	assert := assert.New(t)

	client := &http.Client{
		Transport: &MockRoundTripper{
			RoundTripFunc: func(req *http.Request) (*http.Response, error) {
				if req.Method == "POST" {
					return &http.Response{
						StatusCode: 200,
						Body:       io.NopCloser(bytes.NewBufferString(`{"queryId":"123", "state":"RUNNING"}`)),
					}, nil
				}
				return &http.Response{
					StatusCode: 200,
					Body:       io.NopCloser(bytes.NewBufferString(`{"queryId":"123", "state":"RUNNING"}`)),
				}, nil
			},
		},
	}

	d, err := NewClient("http://localhost:8888", WithHTTPClient(client))
	assert.Nil(err)

	q := query.NewSQL()
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()

	var result map[string]interface{}
	_, err = d.Query().ExecuteAsync(ctx, q, &result)

	assert.NotNil(err)
	assert.Equal(context.DeadlineExceeded, err)
}
