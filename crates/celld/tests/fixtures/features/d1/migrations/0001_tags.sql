-- Applied by `celld d1 migrations apply`, which the test runs.
CREATE TABLE tags (name TEXT NOT NULL);
INSERT INTO tags (name) VALUES ('migrated');
