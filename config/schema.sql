CREATE TABLE IF NOT EXISTS docs (
 document_id text, version integer, chunk_id integer, title text, body text, start_char integer,
 scope text, tenant_id text, current boolean, kind text, embedding vector(64),
 PRIMARY KEY(document_id,version,chunk_id)
);
CREATE TABLE IF NOT EXISTS memory (
 owner text, key text, version integer NOT NULL, value text, deleted boolean NOT NULL,
 PRIMARY KEY(owner,key)
);
ALTER TABLE memory ADD COLUMN IF NOT EXISTS modified timestamptz NOT NULL DEFAULT now();
CREATE TABLE IF NOT EXISTS memory_index (
 owner text, key text, version integer, embedding vector(64), PRIMARY KEY(owner,key)
);
CREATE TABLE IF NOT EXISTS dialogs (id uuid PRIMARY KEY, owner text NOT NULL);
CREATE TABLE IF NOT EXISTS requests (
 id uuid PRIMARY KEY, dialog uuid REFERENCES dialogs, owner text, idem text, question text,
 config text, state text, answer text, trace jsonb, created timestamptz DEFAULT now(),
 UNIQUE(owner,idem)
);
CREATE UNIQUE INDEX IF NOT EXISTS running_dialog ON requests(dialog) WHERE state='running';
CREATE TABLE IF NOT EXISTS proposals (
 id uuid PRIMARY KEY, dialog uuid REFERENCES dialogs, owner text, draft jsonb, state text, ticket jsonb
);
CREATE TABLE IF NOT EXISTS confirmations (owner text, idem text, proposal uuid REFERENCES proposals,
 PRIMARY KEY(owner,idem));
CREATE TABLE IF NOT EXISTS accounts (tenant text PRIMARY KEY, body jsonb);
CREATE TABLE IF NOT EXISTS statuses (service text, region text, body jsonb, PRIMARY KEY(service,region));
CREATE TABLE IF NOT EXISTS tickets (
 id text PRIMARY KEY, owner text, tenant text, idem text, draft jsonb, body jsonb, UNIQUE(owner,idem)
);
CREATE TABLE IF NOT EXISTS action_log (
 id uuid PRIMARY KEY, proposal uuid REFERENCES proposals, owner text, config text,
 trace jsonb, created timestamptz DEFAULT now()
);
