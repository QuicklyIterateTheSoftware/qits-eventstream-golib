package eventstream

import (
	"embed"
	"io/fs"
)

//go:embed migrations/V*.sql
var migrations embed.FS

// Migrations is the schema of the eventstream database: outbox_event,
// consumed_event and consumer_watermark. The files are the Java library's
// db/eventstream/migration V1 to V6, byte for byte, so Flyway's history
// (version, description, CRC32 checksum) is the same whichever language ran
// them. Apply them with qits-integrations-golib's migrator:
//
//	db.Migrate(ctx, pool, eventstream.Migrations, db.MigrateOptions{})
//
// They belong in the eventstream database (QITS_RESOURCE_EVENTSTREAM_*),
// with its own flyway_schema_history, never in the service's own database.
// Never edit one: add the next V file, here and in the Java library.
var Migrations fs.FS

func init() {
	sub, err := fs.Sub(migrations, "migrations")
	if err != nil {
		panic(err)
	}
	Migrations = sub
}
