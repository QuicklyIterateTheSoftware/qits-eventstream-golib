// Package eventstream is the platform's event bus client for Go services: the
// Go counterpart of qits-eventstream-javalib.
//
//   - Publish announces an event with PUT /events/api/events/{id}. An attempt
//     that does not land within 5 s goes to the outbox, and a sweeper delivers
//     it later. Announcements are never dropped for an outage.
//   - Listener consumes events durably: a watermark per listener is paged
//     forward through qits-events' log at start and on a schedule, and each
//     event is claimed and handled in one transaction.
//   - Ready is a readiness check that fails until the listeners have caught up.
//   - Migrations is the schema, the same Flyway V files as the Java library.
//
// The package depends on pgx and small interfaces only (TokenSource, DB, an
// *http.Client, context hooks), which qits-integrations-golib fills; see
// README.md. The module path is qits.<QITS_DOMAIN>/qits-eventstream-golib: the
// go.mod module line is the only place the domain is written, and addresses
// are built from QITS_DOMAIN at run time.
package eventstream
