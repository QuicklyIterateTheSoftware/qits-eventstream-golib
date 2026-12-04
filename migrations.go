package eventstream

import (
	"embed"
	"io/fs"
)

//go:embed migrations/V*.sql
var migrations embed.FS

// Migrations is the schema of the eventstream database: outbox_event,
// consumed_event and consumer_watermark, as V<NNNN>__<description>.sql
// files. The schema is this library's own; a Go service starts with a fresh
// database and never takes over one the Java library migrated. Apply them
// with qits-integrations-golib's migrator:
//
//	db.Migrate(ctx, pool, eventstream.Migrations, db.MigrateOptions{})
//
// They belong in the eventstream database (QITS_RESOURCE_EVENTSTREAM_*),
// with its own flyway_schema_history, never in the service's own database.
// Never edit an applied file: add the next V file (V0002__…, four digits).
var Migrations fs.FS

func init() {
	sub, err := fs.Sub(migrations, "migrations")
	if err != nil {
		panic(err)
	}
	Migrations = sub
}
