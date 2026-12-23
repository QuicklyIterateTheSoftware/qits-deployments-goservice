-- qits-4985: where a published port leads, so that a person sees what they approve. It is not part of
-- what makes it this endpoint. Null for a path, and until the application is deployed again.
ALTER TABLE pd_endpoint ADD COLUMN container_port integer;
