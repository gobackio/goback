-- Drop index "trees_by_dir" from table: "trees"
DROP INDEX `trees_by_dir`;
-- Create index "trees_dir_validity" to table: "trees"
CREATE INDEX `trees_dir_validity` ON `trees` (`set_id`, `dir`, `valid_until`, `valid_from`);
-- Drop index "files_by_ref" from table: "files"
DROP INDEX `files_by_ref`;
-- Drop index "files_by_dir" from table: "files"
DROP INDEX `files_by_dir`;
-- Create index "files_lost" to table: "files"
CREATE INDEX `files_lost` ON `files` (`set_id`, `path`, `valid_from`) WHERE lost;
-- Create index "files_ref_lost" to table: "files"
CREATE INDEX `files_ref_lost` ON `files` (`ref`, `lost`) WHERE ref IS NOT NULL;
-- Create index "files_dir_validity" to table: "files"
CREATE INDEX `files_dir_validity` ON `files` (`set_id`, `dir`, `valid_until`, `valid_from`);
