//go:build mage
// +build mage

package main

import (
	"context"
	"log"
	"time"

	"github.com/davecgh/go-spew/spew"
	"github.com/grafadruid/go-druid"
	"github.com/grafadruid/go-druid/builder/query"
)

func main() {
	d, err := druid.NewClient("http://localhost:8888")
	if err != nil {
		log.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 1*time.Minute)
	defer cancel()
	var results []map[string]any
	var param []query.SQLParameter
	param = append(param, query.NewSQLParameter("VARCHAR", "Salo Toraut"))
	param = append(param, query.NewSQLParameter("VARCHAR", "NB"))
	param = append(param, query.NewSQLParameter("VARCHAR", "false")) // BOOLEAN type fails the convent in api.
	param = append(param, query.NewSQLParameter("INTEGER", 31))
	query := query.NewSQL().SetQuery(
		`SELECT * FROM "wikipedia" WHERE page=? AND flags=? AND isUnpatrolled=? AND delta=?`).
		SetParameters(param).
		SetContext(map[string]any{
			"executionMode": "ASYNC",
			"sqlTimeZone":   "America/Los_Angeles",
		})
	_, err = d.Query().ExecuteAsync(ctx, query, &results)
	if err != nil {
		log.Fatal(err)
	}
	spew.Dump(results)
}
