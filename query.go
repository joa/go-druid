package druid

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/grafadruid/go-druid/builder"
	"github.com/grafadruid/go-druid/builder/query"
)

const (
	NativeQueryEndpoint = "druid/v2"
	SQLQueryEndpoint    = "druid/v2/sql"
)

type QueryService struct {
	client *Client
}

func (q *QueryService) Execute(qry builder.Query, result any, headers ...http.Header) (*Response, error) {
	var path string
	switch qry.Type() {
	case "sql":
		path = SQLQueryEndpoint
	default:
		path = NativeQueryEndpoint
	}
	r, err := q.client.NewRequest("POST", path, qry)
	if err != nil {
		return nil, err
	}
	if len(headers) >= 1 {
		for k, v := range headers[0] {
			for _, vv := range v {
				r.Header.Set(k, vv)
			}
		}
	}
	resp, err := q.client.Do(r, result)
	if err != nil {
		return nil, err
	}
	return resp, nil
}

func (q *QueryService) ExecuteAsync(ctx context.Context, qry builder.Query, result any, headers ...http.Header) (*Response, error) {
	var submitRes map[string]interface{}
	resp, err := q.SubmitStatement(qry, &submitRes, headers...)
	if err != nil {
		return resp, err
	}

	queryID, ok := submitRes["queryId"].(string)
	if !ok {
		return resp, errors.New("could not parse queryId")
	}

	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-ticker.C:
			var statusMap map[string]interface{}
			resp, err = q.GetStatement(qry.Type(), queryID, &statusMap, headers...)
			if err != nil {
				return resp, err
			}

			switch state, _ := statusMap["state"].(string); state {
			case "SUCCESS":
				return q.GetStatementResults(qry.Type(), queryID, result, headers...)
			case "FAILED":
				return resp, errors.New("query failed")
			case "CANCELLED":
				return resp, errors.New("query cancelled")
			}
		}
	}
}

func (q *QueryService) SubmitStatement(qry builder.Query, result any, headers ...http.Header) (*Response, error) {
	var path string
	switch qry.Type() {
	case "sql":
		path = SQLQueryEndpoint
	default:
		path = NativeQueryEndpoint
	}
	r, err := q.client.NewRequest("POST", fmt.Sprintf("%s/statements", path), qry)
	if err != nil {
		return nil, err
	}
	if len(headers) >= 1 {
		for k, v := range headers[0] {
			for _, vv := range v {
				r.Header.Set(k, vv)
			}
		}
	}
	resp, err := q.client.Do(r, result)
	if err != nil {
		return nil, err
	}
	return resp, nil
}

func (q *QueryService) GetStatement(typ builder.ComponentType, queryID string, result any, headers ...http.Header) (*Response, error) {
	return q.getStatement("", typ, queryID, result, headers...)
}

func (q *QueryService) GetStatementResults(typ builder.ComponentType, queryID string, result any, headers ...http.Header) (*Response, error) {
	return q.getStatement("/results", typ, queryID, result, headers...)
}

// func (q *QueryService) Cancel(query builder.Query) () {}

// func (q *QueryService) Candidates(query builder.Query, result any) (*Response, error) {}
func (q *QueryService) Load(data []byte) (builder.Query, error) {
	return query.Load(data)
}

func (q *QueryService) getStatement(pathSuffix string, typ builder.ComponentType, queryID string, result any, headers ...http.Header) (*Response, error) {
	var path string
	switch typ {
	case "sql":
		path = SQLQueryEndpoint
	default:
		path = NativeQueryEndpoint
	}
	path = fmt.Sprintf("%s/statements/%s%s", path, queryID, pathSuffix)
	r, err := q.client.NewRequest("GET", path, nil)
	if err != nil {
		return nil, err
	}
	if len(headers) >= 1 {
		for k, v := range headers[0] {
			for _, vv := range v {
				r.Header.Set(k, vv)
			}
		}
	}
	resp, err := q.client.Do(r, result)
	if err != nil {
		return nil, err
	}
	return resp, nil
}
