# Migrations

One-off SQL applied by hand to existing databases.
[README.md](README.md) has the rules for writing one; follow them.

- File name: `YYYY-MM-DD_<slug>.sql`, with the date the file is created.
- Each migration ends with `INSERT INTO public.schema_migrations (name) VALUES ('<file name without .sql>')`. `tests/common/test_migrations.py` checks this.
- A migration that edits versioned key columns or rows must rebuild the metadata tables (see README).
- Applied migrations are done. Each database records them in `public.schema_migrations`. Do not suggest changes to migrations that are already on `dev`.
