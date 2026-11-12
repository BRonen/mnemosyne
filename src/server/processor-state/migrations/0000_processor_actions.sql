CREATE TABLE `processor_actions` (
	`id` text PRIMARY KEY NOT NULL,
	`value` text NOT NULL
);
--> statement-breakpoint
CREATE TABLE `processor_machine` (
	`id` integer PRIMARY KEY NOT NULL,
	`value` text NOT NULL
);
