-- Drop index "files_open" from table: "files"
DROP INDEX `files_open`;
-- Create index "files_open" to table: "files"
CREATE INDEX `files_open` ON `files` (`set_id`, `dir`, `path`) WHERE valid_until IS NULL;
-- Drop index "trees_open" from table: "trees"
DROP INDEX `trees_open`;
-- Create index "trees_open" to table: "trees"
CREATE INDEX `trees_open` ON `trees` (`set_id`, `dir`, `path`) WHERE valid_until IS NULL;
