package main

// Schema and change-log triggers as PocketBase and pbsync create them
// (dumped from a server-created database).

const schemaSQL = `CREATE TABLE ` + "`" + `users` + "`" + ` (` + "`" + `avatar` + "`" + ` TEXT DEFAULT '' NOT NULL, ` + "`" + `created` + "`" + ` TEXT DEFAULT '' NOT NULL, ` + "`" + `email` + "`" + ` TEXT DEFAULT '' NOT NULL, ` + "`" + `emailVisibility` + "`" + ` BOOLEAN DEFAULT FALSE NOT NULL, ` + "`" + `id` + "`" + ` TEXT PRIMARY KEY DEFAULT ('r'||lower(hex(randomblob(7)))) NOT NULL, ` + "`" + `name` + "`" + ` TEXT DEFAULT '' NOT NULL, ` + "`" + `password` + "`" + ` TEXT DEFAULT '' NOT NULL, ` + "`" + `tokenKey` + "`" + ` TEXT DEFAULT '' NOT NULL, ` + "`" + `updated` + "`" + ` TEXT DEFAULT '' NOT NULL, ` + "`" + `verified` + "`" + ` BOOLEAN DEFAULT FALSE NOT NULL);
CREATE TABLE ` + "`" + `workspaces` + "`" + ` (` + "`" + `id` + "`" + ` TEXT PRIMARY KEY DEFAULT ('r'||lower(hex(randomblob(7)))) NOT NULL, ` + "`" + `name` + "`" + ` TEXT DEFAULT '' NOT NULL);
CREATE TABLE ` + "`" + `conversations` + "`" + ` (` + "`" + `created` + "`" + ` TEXT DEFAULT '' NOT NULL, ` + "`" + `customer` + "`" + ` TEXT DEFAULT '' NOT NULL, ` + "`" + `id` + "`" + ` TEXT PRIMARY KEY DEFAULT ('r'||lower(hex(randomblob(7)))) NOT NULL, ` + "`" + `status` + "`" + ` TEXT DEFAULT '' NOT NULL, ` + "`" + `subject` + "`" + ` TEXT DEFAULT '' NOT NULL, ` + "`" + `updated` + "`" + ` TEXT DEFAULT '' NOT NULL, ` + "`" + `workspace` + "`" + ` TEXT DEFAULT '' NOT NULL);
CREATE TABLE ` + "`" + `messages` + "`" + ` (` + "`" + `author` + "`" + ` TEXT DEFAULT '' NOT NULL, ` + "`" + `conversation` + "`" + ` TEXT DEFAULT '' NOT NULL, ` + "`" + `created` + "`" + ` TEXT DEFAULT '' NOT NULL, ` + "`" + `id` + "`" + ` TEXT PRIMARY KEY DEFAULT ('r'||lower(hex(randomblob(7)))) NOT NULL, ` + "`" + `internal` + "`" + ` BOOLEAN DEFAULT FALSE NOT NULL, ` + "`" + `text` + "`" + ` TEXT DEFAULT '' NOT NULL);
CREATE TABLE ` + "`" + `roles` + "`" + ` (` + "`" + `id` + "`" + ` TEXT PRIMARY KEY DEFAULT ('r'||lower(hex(randomblob(7)))) NOT NULL, ` + "`" + `role` + "`" + ` TEXT DEFAULT '' NOT NULL, ` + "`" + `scope` + "`" + ` TEXT DEFAULT '' NOT NULL, ` + "`" + `user` + "`" + ` TEXT DEFAULT '' NOT NULL);
CREATE TABLE _changes (
	seq INTEGER PRIMARY KEY AUTOINCREMENT,
	tbl TEXT NOT NULL,
	rid TEXT NOT NULL,
	old TEXT,
	new TEXT
);
CREATE TABLE _calls (
	id TEXT PRIMARY KEY,
	user TEXT NOT NULL,
	result TEXT NOT NULL,
	seq INTEGER NOT NULL,
	created INTEGER NOT NULL
);
CREATE UNIQUE INDEX ` + "`" + `idx_tokenKey__pb_users_auth_` + "`" + ` ON ` + "`" + `users` + "`" + ` (` + "`" + `tokenKey` + "`" + `);
CREATE UNIQUE INDEX ` + "`" + `idx_email__pb_users_auth_` + "`" + ` ON ` + "`" + `users` + "`" + ` (` + "`" + `email` + "`" + `) WHERE ` + "`" + `email` + "`" + ` != '';
CREATE INDEX ` + "`" + `idx_conversations_workspace_status` + "`" + ` ON ` + "`" + `conversations` + "`" + ` (
  ` + "`" + `workspace` + "`" + `,
  ` + "`" + `status` + "`" + `
);
CREATE INDEX ` + "`" + `idx_messages_conversation_created` + "`" + ` ON ` + "`" + `messages` + "`" + ` (
  ` + "`" + `conversation` + "`" + `,
  ` + "`" + `created` + "`" + `,
  ` + "`" + `id` + "`" + `
);
CREATE INDEX ` + "`" + `idx_roles_user_scope` + "`" + ` ON ` + "`" + `roles` + "`" + ` (
  ` + "`" + `user` + "`" + `,
  ` + "`" + `scope` + "`" + `
);
CREATE INDEX _calls_created ON _calls (created)`

const triggersSQL = `CREATE TRIGGER "_pbsync_users_ins" AFTER INSERT ON "users" BEGIN INSERT INTO _changes (tbl, rid, old, new) VALUES ('users', NEW.id, NULL, json_object('id', NEW."id", 'avatar', NEW."avatar", 'created', NEW."created", 'email', NEW."email", 'emailVisibility', json(CASE WHEN NEW."emailVisibility" THEN 'true' ELSE 'false' END), 'name', NEW."name", 'updated', NEW."updated", 'verified', json(CASE WHEN NEW."verified" THEN 'true' ELSE 'false' END))); END;
CREATE TRIGGER "_pbsync_users_upd" AFTER UPDATE ON "users" BEGIN INSERT INTO _changes (tbl, rid, old, new) VALUES ('users', NEW.id, json_object('id', OLD."id", 'avatar', OLD."avatar", 'created', OLD."created", 'email', OLD."email", 'emailVisibility', json(CASE WHEN OLD."emailVisibility" THEN 'true' ELSE 'false' END), 'name', OLD."name", 'updated', OLD."updated", 'verified', json(CASE WHEN OLD."verified" THEN 'true' ELSE 'false' END)), json_object('id', NEW."id", 'avatar', NEW."avatar", 'created', NEW."created", 'email', NEW."email", 'emailVisibility', json(CASE WHEN NEW."emailVisibility" THEN 'true' ELSE 'false' END), 'name', NEW."name", 'updated', NEW."updated", 'verified', json(CASE WHEN NEW."verified" THEN 'true' ELSE 'false' END))); END;
CREATE TRIGGER "_pbsync_users_del" AFTER DELETE ON "users" BEGIN INSERT INTO _changes (tbl, rid, old, new) VALUES ('users', OLD.id, json_object('id', OLD."id", 'avatar', OLD."avatar", 'created', OLD."created", 'email', OLD."email", 'emailVisibility', json(CASE WHEN OLD."emailVisibility" THEN 'true' ELSE 'false' END), 'name', OLD."name", 'updated', OLD."updated", 'verified', json(CASE WHEN OLD."verified" THEN 'true' ELSE 'false' END)), NULL); END;
CREATE TRIGGER "_pbsync_workspaces_ins" AFTER INSERT ON "workspaces" BEGIN INSERT INTO _changes (tbl, rid, old, new) VALUES ('workspaces', NEW.id, NULL, json_object('id', NEW."id", 'name', NEW."name")); END;
CREATE TRIGGER "_pbsync_workspaces_upd" AFTER UPDATE ON "workspaces" BEGIN INSERT INTO _changes (tbl, rid, old, new) VALUES ('workspaces', NEW.id, json_object('id', OLD."id", 'name', OLD."name"), json_object('id', NEW."id", 'name', NEW."name")); END;
CREATE TRIGGER "_pbsync_workspaces_del" AFTER DELETE ON "workspaces" BEGIN INSERT INTO _changes (tbl, rid, old, new) VALUES ('workspaces', OLD.id, json_object('id', OLD."id", 'name', OLD."name"), NULL); END;
CREATE TRIGGER "_pbsync_conversations_ins" AFTER INSERT ON "conversations" BEGIN INSERT INTO _changes (tbl, rid, old, new) VALUES ('conversations', NEW.id, NULL, json_object('id', NEW."id", 'created', NEW."created", 'customer', NEW."customer", 'status', NEW."status", 'subject', NEW."subject", 'updated', NEW."updated", 'workspace', NEW."workspace")); END;
CREATE TRIGGER "_pbsync_conversations_upd" AFTER UPDATE ON "conversations" BEGIN INSERT INTO _changes (tbl, rid, old, new) VALUES ('conversations', NEW.id, json_object('id', OLD."id", 'created', OLD."created", 'customer', OLD."customer", 'status', OLD."status", 'subject', OLD."subject", 'updated', OLD."updated", 'workspace', OLD."workspace"), json_object('id', NEW."id", 'created', NEW."created", 'customer', NEW."customer", 'status', NEW."status", 'subject', NEW."subject", 'updated', NEW."updated", 'workspace', NEW."workspace")); END;
CREATE TRIGGER "_pbsync_conversations_del" AFTER DELETE ON "conversations" BEGIN INSERT INTO _changes (tbl, rid, old, new) VALUES ('conversations', OLD.id, json_object('id', OLD."id", 'created', OLD."created", 'customer', OLD."customer", 'status', OLD."status", 'subject', OLD."subject", 'updated', OLD."updated", 'workspace', OLD."workspace"), NULL); END;
CREATE TRIGGER "_pbsync_messages_ins" AFTER INSERT ON "messages" BEGIN INSERT INTO _changes (tbl, rid, old, new) VALUES ('messages', NEW.id, NULL, json_object('id', NEW."id", 'author', NEW."author", 'conversation', NEW."conversation", 'created', NEW."created", 'internal', json(CASE WHEN NEW."internal" THEN 'true' ELSE 'false' END), 'text', NEW."text")); END;
CREATE TRIGGER "_pbsync_messages_upd" AFTER UPDATE ON "messages" BEGIN INSERT INTO _changes (tbl, rid, old, new) VALUES ('messages', NEW.id, json_object('id', OLD."id", 'author', OLD."author", 'conversation', OLD."conversation", 'created', OLD."created", 'internal', json(CASE WHEN OLD."internal" THEN 'true' ELSE 'false' END), 'text', OLD."text"), json_object('id', NEW."id", 'author', NEW."author", 'conversation', NEW."conversation", 'created', NEW."created", 'internal', json(CASE WHEN NEW."internal" THEN 'true' ELSE 'false' END), 'text', NEW."text")); END;
CREATE TRIGGER "_pbsync_messages_del" AFTER DELETE ON "messages" BEGIN INSERT INTO _changes (tbl, rid, old, new) VALUES ('messages', OLD.id, json_object('id', OLD."id", 'author', OLD."author", 'conversation', OLD."conversation", 'created', OLD."created", 'internal', json(CASE WHEN OLD."internal" THEN 'true' ELSE 'false' END), 'text', OLD."text"), NULL); END;
CREATE TRIGGER "_pbsync_roles_ins" AFTER INSERT ON "roles" BEGIN INSERT INTO _changes (tbl, rid, old, new) VALUES ('roles', NEW.id, NULL, json_object('id', NEW."id", 'role', NEW."role", 'scope', NEW."scope", 'user', NEW."user")); END;
CREATE TRIGGER "_pbsync_roles_upd" AFTER UPDATE ON "roles" BEGIN INSERT INTO _changes (tbl, rid, old, new) VALUES ('roles', NEW.id, json_object('id', OLD."id", 'role', OLD."role", 'scope', OLD."scope", 'user', OLD."user"), json_object('id', NEW."id", 'role', NEW."role", 'scope', NEW."scope", 'user', NEW."user")); END;
CREATE TRIGGER "_pbsync_roles_del" AFTER DELETE ON "roles" BEGIN INSERT INTO _changes (tbl, rid, old, new) VALUES ('roles', OLD.id, json_object('id', OLD."id", 'role', OLD."role", 'scope', OLD."scope", 'user', OLD."user"), NULL); END`

const dropTriggersSQL = `DROP TRIGGER IF EXISTS "_pbsync_users_ins"; DROP TRIGGER IF EXISTS "_pbsync_users_upd"; DROP TRIGGER IF EXISTS "_pbsync_users_del"; DROP TRIGGER IF EXISTS "_pbsync_workspaces_ins"; DROP TRIGGER IF EXISTS "_pbsync_workspaces_upd"; DROP TRIGGER IF EXISTS "_pbsync_workspaces_del"; DROP TRIGGER IF EXISTS "_pbsync_conversations_ins"; DROP TRIGGER IF EXISTS "_pbsync_conversations_upd"; DROP TRIGGER IF EXISTS "_pbsync_conversations_del"; DROP TRIGGER IF EXISTS "_pbsync_messages_ins"; DROP TRIGGER IF EXISTS "_pbsync_messages_upd"; DROP TRIGGER IF EXISTS "_pbsync_messages_del"; DROP TRIGGER IF EXISTS "_pbsync_roles_ins"; DROP TRIGGER IF EXISTS "_pbsync_roles_upd"; DROP TRIGGER IF EXISTS "_pbsync_roles_del"`
