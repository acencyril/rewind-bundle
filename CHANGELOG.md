# Changelog

Versions are git tags (`v0.1.0`), published on Packagist.

## Unreleased

- Run the tests on PHP 8.5 too, without the null array key deprecation when ordering the recorded rows.

- The undo page uses the `rewind` translation domain, with English and French and an English fallback without the translator.

- `rewind:list --format=json` prints what the agents did, or one action row by row, as JSON, with hidden values still hidden.

## 0.2.0-beta1 — 2026-12-29

- Plain SQL and DQL are recorded and undone too, on any table of the connection, with or without an entity: `UPDATE`, `DELETE`, `INSERT`, joins, upserts, `INSERT … SELECT`, `WITH`.
- `rewind.sql_rows` (5000): how many rows may be read to follow such a query. Past that it is mentioned, not recorded. `0` brings back the behaviour of 0.1.
- A stored procedure, or the driver taken from Doctrine during a tool call, is mentioned.
- Outside a transaction, such a query now runs in one, so that the change and its undo are saved together.
- A write that starts with a comment, or MySQL's `DELETE a FROM a JOIN b`, is no longer missed.

## 0.1.0 — 2026-12-27

First version.

- Records what each tool call of a Symfony AI agent or an MCP server changes through Doctrine, in the same transaction as the change.
- Undoes one call, or a whole run from the last call to the first. Refused, with the reason, if someone has worked on the same data since.
- `#[UndoWith]` for what is outside the database, `#[CannotUndo]` for what cannot be taken back.
- The undo page, the commands `rewind:list`, `rewind:undo` and `rewind:purge`, and two optional tools that let the agent undo when the user asks.
