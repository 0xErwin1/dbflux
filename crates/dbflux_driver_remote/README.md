# dbflux_driver_remote

A `Connection` and `DbDriver` that run on a linked machine (a headless
`dbflux-server` reached over SSH) through the operator protocol. The desktop
sends the statement, the machine runs it from its own network and returns the
rows; nothing runs on this computer.

## Features

- Lazy schema browsing with the granular calls: databases, the tables of one
  database and one table's details, each fetched when the tree asks for it.
- Statements through the machine's session, with the profile's own read-only
  and environment rules enforced by the machine.
- Paged results: the first page comes with the statement and the rest through
  `fetch_page`, up to the row limit the editor asks for or the machine's hard
  cap, which is reported as a truncated result.
- Typed confirmation: a statement the machine challenges is held with its
  challenge until the operator types the phrase, then resent with the token.
- Cancel and close of the session.
- Driver metadata and SQL quoting taken from the locally registered driver of
  the remote profile.

## Limitations

- Relational drivers only: the schema calls of the protocol are relational.
- There is no ping on the protocol, so liveness is a database listing.
- `view_details`, bulk schema loads, key-value, dashboards, instance
  catalogs, root sections and bulk imports are not served over a link.
- A statement timeout and database-enforced read-only execution requested by
  the caller are refused, as for external drivers: the machine applies the
  profile's own rules instead.
