-- Create index "files_dir_validity" to table: "files"
CREATE INDEX CONCURRENTLY "files_dir_validity" ON "files" ("set_id", "dir", "valid_until", "valid_from");
-- Create index "trees_dir_validity" to table: "trees"
CREATE INDEX CONCURRENTLY "trees_dir_validity" ON "trees" ("set_id", "dir", "valid_until", "valid_from");
-- Create index "files_lost" to table: "files"
CREATE INDEX CONCURRENTLY "files_lost" ON "files" ("set_id", "path", "valid_from") WHERE lost;
-- Create index "files_ref_lost" to table: "files"
CREATE INDEX CONCURRENTLY "files_ref_lost" ON "files" ("ref", "lost") WHERE (ref IS NOT NULL);
-- Drop index "files_by_dir" from table: "files"
DROP INDEX CONCURRENTLY IF EXISTS "files_by_dir";
-- Drop index "trees_by_dir" from table: "trees"
DROP INDEX CONCURRENTLY IF EXISTS "trees_by_dir";
-- Drop index "files_by_ref" from table: "files"
DROP INDEX CONCURRENTLY IF EXISTS "files_by_ref";
