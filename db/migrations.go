package db

import (
	"embed"
	"io/fs"
	"path"
)

//go:embed */migrations/*.sql
var files embed.FS

func Migrations(service string) fs.FS {
	sub, err := fs.Sub(files, path.Join(service, "migrations"))
	if err != nil {
		panic(err)
	}
	return sub
}
