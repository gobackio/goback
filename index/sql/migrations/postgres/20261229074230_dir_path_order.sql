-- Drop index "files_open" from table: "files"
DROP INDEX CONCURRENTLY IF EXISTS "files_open";
-- Drop index "trees_open" from table: "trees"
DROP INDEX CONCURRENTLY IF EXISTS "trees_open";
-- Compare paths byte by byte
ALTER TABLE "files" ALTER COLUMN "path" TYPE character varying COLLATE "C";
ALTER TABLE "trees" ALTER COLUMN "path" TYPE character varying COLLATE "C";
-- Create index "files_open" to table: "files"
CREATE INDEX CONCURRENTLY "files_open" ON "files" ("set_id", "dir", "path") WHERE (valid_until IS NULL);
-- Create index "trees_open" to table: "trees"
CREATE INDEX CONCURRENTLY "trees_open" ON "trees" ("set_id", "dir", "path") WHERE (valid_until IS NULL);
